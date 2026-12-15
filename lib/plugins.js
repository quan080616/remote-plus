/** Remote Plus 插件与配置同步引擎（M4）
 * - 采集：已安装 bundle 清单 + 各行配置（configuration() 的 written layer）
 * - 广播：plugin-manager/changed 与定时广播清单
 * - 应用：对端缺失的 registry bundle 自动静默安装；path/git 来源记录“需手动安装”
 * - 配置：仅主设备（或代管者）的清单生效，editRow 写入对端
 * v0.5.8 变更：
 * - 分阶段同步门控（env.stage）：仅 plugins/full 阶段广播或应用插件清单；其余阶段静默（staged）。
 */

import { createHash } from 'node:crypto'
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const hashText = (text) => createHash('sha256').update(text).digest('base64url').slice(0, 16)
function stableJson(value) {
  if (value === undefined) return 'undefined'
  if (Array.isArray(value)) return '[' + value.map(stableJson).join(',') + ']'
  if (value && typeof value === 'object') {
    return '{' + Object.keys(value).sort().map((k) => JSON.stringify(k) + ':' + stableJson(value[k])).join(',') + '}'
  }
  return JSON.stringify(value)
}
const OWN_VERSION = (() => {
  try {
    return JSON.parse(readFileSync(join(dirname(fileURLToPath(import.meta.url)), '..', 'package.json'), 'utf8')).version || null
  } catch {
    return null
  }
})()

// 自动更新是"装到磁盘 + 插件热应用"，但 Remote Plus 自己是 host 插件：
// 新代码往往要等 DSH 重启才会真正跑起来（今天的 laptop 就是磁盘 0.5.74、
// 内存还在 0.5.73，面板却什么都不说，看起来像没升级）。这里把"已下载、
// 待重启"记进文件，面板据此给一行提示，重启后版本对上就自动消失。
function pendingUpdateFile() {
  return join(process.env.DSH_HOME || join(process.env.USERPROFILE || process.env.HOME || '.', '.dsh'), 'remote-plus', 'update-pending.json')
}

function loadPendingUpdate() {
  try {
    const data = JSON.parse(readFileSync(pendingUpdateFile(), 'utf8'))
    if (data && typeof data.version === 'string') return data
  } catch {}
  return null
}

function savePendingUpdate(data) {
  try {
    const file = pendingUpdateFile()
    mkdirSync(dirname(file), { recursive: true })
    if (!data) writeFileSync(file, '{"version":null}\n')
    else writeFileSync(file, JSON.stringify(data) + '\n')
  } catch {}
}

export function createPluginSyncEngine(ctx, state, env) {
  const pluginManager = ctx.get('pluginManager')
  const configEditor = ctx.get('configEditor')
  const ready = !!(pluginManager && configEditor)
  const disposers = []
  const issues = []
  let disposed = false
  let applying = false
  let lastHash = null
  let lastRemote = null

  if (!ready) env.log('插件同步不可用：缺少 pluginManager/configEditor')

  // ---- v0.5.8 分阶段同步门控 ----
  function stageMode() { return (env.stage && env.stage.mode) || 'off' }
  function stageAllowsPlugins() { const m = stageMode(); return m === 'plugins' || m === 'full' }

  function syncAuth() {
    return { deviceId: state.device.id, mac: env.macOf('sync:' + state.device.id) }
  }

  function verifyAuth(body) {
    if (!body || !body.auth || typeof body.auth.deviceId !== 'string' || typeof body.auth.mac !== 'string') return null
    if (body.auth.deviceId !== state.device.id && !state.peers[body.auth.deviceId]) return null
    if (env.macOf('sync:' + body.auth.deviceId) !== body.auth.mac) return null
    return body.auth.deviceId
  }

  function noteIssue(kind, name, extra) {
    const existing = issues.find((i) => i.kind === kind && i.name === name)
    if (existing) { existing.at = Date.now(); return }
    issues.push({ kind, name, at: Date.now(), ...(extra || {}) })
    if (issues.length > 30) issues.splice(0, issues.length - 30)
  }

  function clearIssue(kind, name) {
    const index = issues.findIndex((i) => i.kind === kind && i.name === name)
    if (index >= 0) issues.splice(index, 1)
  }

  /** 记录"新版已装到磁盘，等重启生效"（面板会显示版本号）。 */
  function noteRestartPending(version, application) {
    if (!version) return
    savePendingUpdate({ version, application: application || 'unknown', at: Date.now() })
    noteIssue('restart-required', '@local/remote-plus', { version })
  }

  function clearRestartPending() {
    const pending = loadPendingUpdate()
    if (pending) savePendingUpdate(null)
    clearIssue('restart-required', '@local/remote-plus')
  }

  async function editConfigRow(entry, config) {
    const run = () => configEditor.editRow(entry, () => config)
    const hmr = ctx.get('hmr')
    const als = hmr && hmr.executing
    if (als && typeof als.getStore === 'function' && als.getStore() && typeof als.exit === 'function') {
      // 本插件在 HMR 激活上下文中注册的请求处理器会携带该上下文；
      // 配置编辑本身也会获取 HMR 事务锁，直接调用会被判定为嵌套事务。
      return await als.exit(run)
    }
    return await run()
  }

  async function collectManifest() {
    const bundles = await pluginManager.listBundles()
    const installed = bundles
      .filter((b) => b.installed)
      .map((b) => ({
        name: b.name,
        version: b.version || null,
        source: b.source || 'registry',
        rows: (b.rows || []).map((r) => ({ rowId: r.rowId, moduleName: r.moduleName })),
      }))
    let configs = []
    try {
      const configuration = configEditor.configuration()
      configs = configuration
        .filter((item) => item.entry && item.override && Object.keys(item.override).length)
        .map((item) => ({ entryId: item.entry.id, name: item.entry.name, config: item.override }))
    } catch (error) {
      env.log('配置采集失败', String(error && error.message || error))
    }
    return { bundles: installed, configs }
  }

  async function broadcastManifest(force) {
    if (disposed || !ready) return
    if (!stageAllowsPlugins()) return
    try {
      const manifest = await collectManifest()
      const hash = hashText(JSON.stringify(manifest))
      lastHash = hash
      for (const peer of Object.values(state.peers)) {
        if (!peer.ip || !env.onlinePeers.has(peer.id)) continue
        try {
          await env.requestJson({
            ip: peer.ip, port: env.port, path: '/rp/v1/plugins/manifest', method: 'POST',
            body: { ...manifest, auth: syncAuth() }, timeoutMs: 15000, limit: 16777216,
          })
        } catch (error) {
          env.log('插件清单广播失败', peer.id, String(error && error.message || error))
        }
      }
    } catch (error) {
      env.log('插件清单广播失败', String(error && error.message || error))
    }
  }

  async function applyManifest(body) {
    const from = verifyAuth(body)
    if (!from) return { ok: false, reason: 'bad-auth' }
    lastRemote = {
      from,
      at: Date.now(),
      bundles: (body.bundles || []).map((b) => ({ name: b && b.name, version: b && b.version, source: b && b.source, installed: b && b.installed })),
      configCount: Array.isArray(body.configs) ? body.configs.length : 0,
      configNames: Array.isArray(body.configs) ? body.configs.map((c) => c && (c.name || c.entryId)) : [],
      configHash: hashText(stableJson(body.configs || [])),
    }
    if (applying) return { ok: true, busy: true }
    applying = true
    try {
      // 1) 安装缺失的 registry bundle（静默）
      const local = await pluginManager.listBundles()
      const localNames = new Map(local.map((b) => [b.name, b]))
      for (const bundle of body.bundles || []) {
        if (!bundle || !bundle.name) continue
        if (bundle.name === '@local/remote-plus') {
          // 对端 Remote Plus 版本不一致时记录提示（不自动安装，升级由用户手动完成）
          if (bundle.version && OWN_VERSION && bundle.version !== OWN_VERSION) {
            noteIssue('remote-plus-version', bundle.name, { local: OWN_VERSION, remote: bundle.version })
          } else {
            clearIssue('remote-plus-version', bundle.name)
          }
          continue
        }
        const existing = localNames.get(bundle.name)
        if (existing && existing.installed) {
          if (bundle.version && existing.version && bundle.version !== existing.version) {
            noteIssue('version', bundle.name, { local: existing.version, remote: bundle.version })
          } else {
            clearIssue('version', bundle.name)
          }
          continue
        }
        if (!bundle.version || bundle.source === 'path' || bundle.source === 'git') {
          noteIssue('manual', bundle.name, { source: bundle.source || 'unknown' })
          continue
        }
        try {
          const result = await pluginManager.installBundle(`${bundle.name}@${bundle.version}`, { enabled: true })
          if (result && result.pendingBuilds && result.pendingBuilds.length) {
            noteIssue('build-scripts', bundle.name, { scripts: result.pendingBuilds })
          } else if (result && result.application === 'failed') {
            const code = result.error && result.error.code
            if (code === 'incompatible-version') noteIssue('incompatible', bundle.name, { remote: bundle.version })
            else noteIssue('failed', bundle.name, { error: code || 'unknown' })
          } else {
            clearIssue('failed', bundle.name)
            clearIssue('build-scripts', bundle.name)
          }
        } catch (error) {
          noteIssue('failed', bundle.name, { error: String(error && error.message || error) })
        }
      }
      // 2) 配置：仅主设备（或代管者）清单生效
      const primaryOnline = state.device.id === state.primaryId ? true : env.onlinePeers.has(state.primaryId)
      const fromIsGovernor = from === state.primaryId || !primaryOnline
      if (fromIsGovernor && body.configs) {
        const entries = configEditor.entries() || []
        const byId = new Map(entries.map((e) => [e.id, e]))
        const currentConfigs = new Map()
        try {
          for (const item of configEditor.configuration() || []) {
            if (item.entry && item.override) currentConfigs.set(item.entry.id, item.override)
          }
        } catch (error) {
          env.log('配置比对读取失败', String(error && error.message || error))
        }
        for (const remote of body.configs) {
          if (!remote || !remote.config || !remote.entryId) continue
          const entry = byId.get(remote.entryId)
          if (!entry) continue
          const issueName = remote.name || remote.entryId
          if (stableJson(currentConfigs.get(remote.entryId) || {}) === stableJson(remote.config)) {
            clearIssue('config', issueName)
            continue
          }
          try {
            await editConfigRow(entry, remote.config)
            clearIssue('config', issueName)
          } catch (error) {
            noteIssue('config', issueName, { error: String(error && error.message || error) })
          }
        }
      }
      return { ok: true, issues: issues.length }
    } finally {
      applying = false
    }
  }

  const peerRoutes = {
    async manifest(body) {
      if (!ready) return { ok: false, reason: 'engine-unavailable' }
      if (!stageAllowsPlugins()) return { ok: true, staged: true }
      return await applyManifest(body)
    },
    async debug(body) {
      if (!verifyAuth(body)) return { ok: false, reason: 'bad-auth' }
      return { ok: true, ready, ownVersion: OWN_VERSION, issues: issues.slice(0, 30), lastRemote }
    },
  }

  function localView() {
    // 重启后版本已经对上：待重启记录自动失效，面板提示跟着消失。
    let restartPending = loadPendingUpdate()
    if (restartPending && OWN_VERSION && restartPending.version === OWN_VERSION) {
      clearRestartPending()
      restartPending = null
    }
    return {
      ready,
      ownVersion: OWN_VERSION,
      restartPending,
      stage: { mode: stageMode(), workspace: env.stage ? env.stage.workspace : null, source: env.stage ? env.stage.source : 'default' },
      issues: issues.slice(0, 10),
    }
  }

  return {
    ready,
    peerRoutes,
    localView,
    noteRestartPending,
    clearRestartPending,
    start() {
      if (!ready) return
      disposers.push(ctx.on('plugin-manager/changed', () => {
        try { broadcastManifest(true) } catch { /* ignore */ }
      }))
      const timer = setInterval(() => { broadcastManifest(false) }, 60000)
      disposers.push(() => clearInterval(timer))
      // 首次上线广播
      setTimeout(() => { broadcastManifest(false) }, 8000)
      env.log('插件同步引擎已启动（M4）')
    },
    dispose() {
      disposed = true
      for (const dispose of disposers) { try { dispose() } catch { /* ignore */ } }
    },
  }
}
