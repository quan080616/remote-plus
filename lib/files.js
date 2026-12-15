/** Remote Plus 文件镜像引擎（M3）
 * 工作区目录全量镜像：清单 + 分块传输 + 变更推送 + 删除墓碑。
 * - 键：工作区路径规范化（Windows 盘符大写、正斜杠），默认各设备同路径；映射表 state.fileMap 支持不同路径。
 * - 变更：文件监听（fs.watch recursive）+ 15s 兜底扫描；小文件内联推送，大文件按块拉取。
 * - 排除：.git 目录（版本库不同步）。
 * v0.5.8 变更：
 * - 分阶段同步门控（env.stage）：off 不动数据；workspaces 只注册工作区目录；files:<工作区> 只镜像该工作区；
 *   full 恢复全量。所有出站推送（watcher/scan/pushChanged）与入站写入、清单、读取服务都受门控。
 */

import { createHash } from 'node:crypto'
import { copyFileSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync, statSync, utimesSync, watch, writeFileSync } from 'node:fs'
import { readdir, open, stat } from 'node:fs/promises'
import { basename, dirname, join, relative, resolve, sep, isAbsolute } from 'node:path'
import { homedir } from 'node:os'
import { localizeRemotePath, pathKey } from './paths.js'

const INLINE_LIMIT = 256 * 1024 // 小文件内联字节上限
const CHUNK_SIZE = 4 * 1024 * 1024 // 分块传输大小
const HASH_LIMIT = 64 * 1024 * 1024 // 超过该大小不计算哈希（按大小+mtime 比较）
const MANIFEST_LIMIT = 20000

const sha256hex = (buffer) => createHash('sha256').update(buffer).digest('hex')

function normalizeKey(path) {
  const p = String(path).replace(/\\/g, '/')
  const m = p.match(/^([A-Za-z]):\/(.*)$/)
  return m ? `${m[1].toUpperCase()}:/${m[2]}` : p.replace(/\/+$/, '')
}

/** 传输临时文件（.rp-dl 分块下载中 / .rp-tmp 原子写入中）绝不进入清单或同步。 */
function isTempRel(rel) {
  const r = String(rel || '')
  return r.includes('.rp-dl') || r.includes('.rp-tmp')
}

function isSelfTestPath(value) {
  return /(^|[\\/])file-selftest([\\/]|$)/i.test(String(value || ''))
}

export function createFileSyncEngine(ctx, state, env) {
  const workspaceRegistry = ctx.get('workspaceRegistry')
  const ready = !!workspaceRegistry
  const watchers = new Map() // key -> fs.FSWatcher
  const lastScan = new Map() // key -> Map(rel -> {size,mtimeMs})
  const lastPeerManifest = new Map() // peerId -> Map(key -> Map(rel -> {size,mtimeMs,hash}))
  const inflightPulls = new Set() // key + '\0' + rel：避免两个 peer 同时拉同一文件
  let tmpSeq = 0
  let disposed = false
  const disposers = []
  const stats = { files: 0, bytes: 0, errors: 0 }
  // 调试环形日志（与 sync.js 同款），经 peerRoutes['debug-log'] 输出。
  const debugLines = []
  function debugLog(...parts) {
    let line = new Date().toISOString() + ' ' + parts.map((p) => (typeof p === 'string' ? p : JSON.stringify(p))).join(' ')
    if (line.length > 1500) line = line.slice(0, 1500)
    debugLines.push(line)
    if (debugLines.length > 600) debugLines.shift()
    env.log('FILE-DEBUG ' + line)
  }

  if (!ready) env.log('文件镜像不可用：缺少 workspaceRegistry')

  // ---- v0.5.8 分阶段同步门控 ----
  function stageMode() { return (env.stage && env.stage.mode) || 'off' }
  function stageAllowsWorkspaces() { const m = stageMode(); return m === 'workspaces' || m === 'files' || m === 'full' }
  function stageAllowsFileSync() { const m = stageMode(); return m === 'files' || m === 'full' }
  function stageAllowsFiles(key) {
    const m = stageMode()
    if (m === 'full') return true
    if (m !== 'files') return false
    if (!env.stage.workspace) return false
    return normalizeKey(env.stage.workspace) === normalizeKey(key)
  }

  function localPathFor(key) {
    if (state.fileMap) {
      const wanted = normalizeKey(key)
      for (const [rawKey, mapped] of Object.entries(state.fileMap)) {
        if (normalizeKey(rawKey) === wanted) return mapped
      }
    }
    if (!key || !isAbsolute(key)) return null
    return key
  }

  function localKeys() {
    if (!ready) return []
    const out = []
    for (const ws of workspaceRegistry.list() || []) {
      if (isSelfTestPath(ws.path)) continue
      if (ws.path && isAbsolute(ws.path)) out.push({ key: normalizeKey(ws.path), path: ws.path, title: ws.title })
    }
    if (state.fileMap) {
      for (const [rawKey, path] of Object.entries(state.fileMap)) {
        if (isSelfTestPath(rawKey) || isSelfTestPath(path)) continue
        const key = normalizeKey(rawKey)
        if (!out.some((k) => normalizeKey(k.key) === key)) out.push({ key, path })
      }
    }
    return out
  }

  /** 更新（或补录）本地快照，供 watcher/scanTick 做回声抑制。 */
  function updateLastScan(key, rel, meta) {
    let map = lastScan.get(key)
    if (!map) { map = new Map(); lastScan.set(key, map) }
    map.set(rel, { size: meta.size, mtimeMs: meta.mtimeMs, hash: meta.hash || undefined })
  }

  function removeLastScan(key, rel) {
    const map = lastScan.get(key)
    if (map) map.delete(rel)
  }

  async function walkFiles(root) {
    const out = []
    const stack = ['']
    while (stack.length) {
      const relDir = stack.pop()
      const abs = join(root, relDir)
      let entries
      try { entries = await readdir(abs, { withFileTypes: true }) } catch { continue }
      for (const entry of entries) {
        if (entry.name === '.git') continue
        const rel = relDir ? `${relDir}/${entry.name}` : entry.name
        if (isTempRel(rel)) continue
        const full = join(root, rel)
        if (entry.isDirectory()) {
          out.push({ rel, dir: true })
          stack.push(rel)
        } else if (entry.isFile()) {
          try {
            const st = await stat(full)
            out.push({ rel, size: st.size, mtimeMs: Math.floor(st.mtimeMs) })
          } catch { /* 忽略被删除的文件 */ }
        }
      }
    }
    return out
  }

  /** 清理历史遗留的传输临时文件（超过 30 秒未修改的 .rp-dl/.rp-tmp），避免旧版本垃圾被当作用户文件来回镜像。 */
  async function cleanupTempFiles(root) {
    let removed = 0
    const stack = ['']
    while (stack.length) {
      const relDir = stack.pop()
      const abs = join(root, relDir)
      let entries
      try { entries = await readdir(abs, { withFileTypes: true }) } catch { continue }
      for (const entry of entries) {
        if (entry.name === '.git') continue
        const rel = relDir ? `${relDir}/${entry.name}` : entry.name
        const full = join(root, rel)
        if (entry.isDirectory()) { if (!isTempRel(rel)) stack.push(rel); continue }
        if (!entry.isFile() || !isTempRel(rel)) continue
        try {
          const st = await stat(full)
          if (Date.now() - Math.floor(st.mtimeMs) > 30000) { rmSync(full, { force: true }); removed += 1 }
        } catch { /* ignore */ }
      }
    }
    return removed
  }

  async function manifestFor(key) {
    const root = localPathFor(key)
    if (!root || !existsSync(root)) return { key, ok: false, reason: 'no-local-path' }
    const files = await walkFiles(root)
    const truncated = files.length > MANIFEST_LIMIT
    const list = files.slice(0, MANIFEST_LIMIT)
    for (const file of list) {
      if (file.dir) continue
      if (file.size <= HASH_LIMIT) {
        try {
          file.hash = sha256hex(await readFileBuffer(join(root, file.rel)))
        } catch { file.hash = null }
      } else {
        file.hash = null
      }
    }
    return { key, ok: true, truncated, files: list }
  }

  async function readFileBuffer(path) {
    const handle = await open(path, 'r')
    try {
      const buffer = Buffer.alloc(await (await handle.stat()).size)
      let offset = 0
      while (offset < buffer.length) {
        const { bytesRead } = await handle.read(buffer, offset, buffer.length - offset, offset)
        if (!bytesRead) break
        offset += bytesRead
      }
      return buffer.subarray(0, offset)
    } finally {
      await handle.close()
    }
  }

  async function readChunk(key, rel, offset, length) {
    const rootRaw = localPathFor(key)
    if (!rootRaw) return { ok: false, reason: 'no-local-path' }
    // 关键修复：key 是正斜杠规范化形式，join() 会转成本机分隔符，
    // 前缀检查必须对 root 也做 resolve 归一，否则引擎间拉取 100% 误判 escape
    const root = resolve(String(rootRaw))
    const full = resolve(root, rel)
    if (!full.startsWith(root + sep) && full !== root) return { ok: false, reason: 'escape' }
    const handle = await open(full, 'r')
    try {
      const st = await handle.stat()
      const start = Math.max(0, Number(offset) || 0)
      const want = Math.max(0, Math.min(Number(length) || 0, CHUNK_SIZE))
      const toRead = Math.max(0, Math.min(want, st.size - start))
      const buffer = Buffer.alloc(toRead)
      let total = 0
      // FileHandle.read 允许短读（一次返回的字节数小于请求），必须循环读满，
      // 否则大文件会在中途被客户端误判为已到 EOF，落盘成截断文件。
      while (total < toRead) {
        const { bytesRead } = await handle.read(buffer, total, toRead - total, start + total)
        if (!bytesRead) break
        total += bytesRead
      }
      return { ok: true, data: buffer.subarray(0, total).toString('base64'), eof: start + total >= st.size }
    } finally {
      await handle.close()
    }
  }

  async function writeFileAtomic(root, rel, dataBuffer, mtimeMs) {
    const rootNorm = resolve(String(root))
    const full = resolve(rootNorm, rel)
    if (!full.startsWith(rootNorm + sep) && full !== rootNorm) return { ok: false, reason: 'escape' }
    mkdirSync(dirname(full), { recursive: true })
    // 唯一临时名：两个 peer 同时推送同一文件时，固定名 .rp-tmp 会互相覆盖。
    const tmp = full + '.rp-tmp.' + process.pid + '.' + (++tmpSeq)
    writeFileSync(tmp, dataBuffer)
    renameSync(tmp, full)
    if (mtimeMs) {
      try { utimesSync(full, new Date(), new Date(mtimeMs)) } catch { /* ignore */ }
    }
    return { ok: true }
  }

  /**
   * 远端文件覆盖本地文件前的安全裁决。
   * 背景：不同机器对同一文件的 mtime 可能完全相同（USB 复制会保留 mtime），
   * 此时旧的“最后写入者胜”会让 0 字节/截断副本覆盖掉恢复好的健康文件。
   * 返回 action: 'accept' | 'skip' | 'same'。
   */
  function decideRemoteWrite(root, rel, meta) {
    const full = join(root, rel)
    let st = null
    try { st = statSync(full) } catch { return { action: 'accept' } }
    if (!st.isFile()) return { action: 'accept' }
    const remoteSize = meta && Number.isFinite(Number(meta.size)) ? Number(meta.size) : null
    const remoteMtime = Number(meta && meta.mtimeMs) || 0
    const localSize = st.size
    const localMtime = Math.floor(st.mtimeMs)
    // 空文件绝不能覆盖有内容的本地文件。
    if (localSize > 0 && remoteSize === 0) return { action: 'skip', reason: 'empty-remote' }
    // 本地为空时，任何非空远端都是修复，不受 mtime 新旧限制。
    if (localSize === 0 && remoteSize !== null && remoteSize > 0) return { action: 'accept' }
    if (remoteMtime && localMtime > remoteMtime + 2) return { action: 'skip', reason: 'local-newer' }
    if (remoteMtime && remoteMtime > localMtime + 2) return { action: 'accept' }
    // mtime 相同或在 Windows 时间精度误差内：确定性冲突裁决。
    // 1) 内容大小不同：大文件优先（防止截断副本获胜）。
    if (remoteSize === null) return { action: 'skip', reason: 'ambiguous-no-size' }
    if (localSize !== remoteSize) {
      return localSize > remoteSize
        ? { action: 'skip', reason: 'local-larger' }
        : { action: 'accept' }
    }
    // 2) 大小相同：有哈希时按哈希字典序小者胜，保证双端收敛到同一份内容。
    const remoteHash = meta && typeof meta.hash === 'string' && meta.hash ? meta.hash : null
    if (!remoteHash) return { action: 'skip', reason: 'ambiguous-same-size' }
    let localHash = null
    try { localHash = sha256hex(readFileSync(full)) } catch { return { action: 'skip', reason: 'local-hash-failed' } }
    if (localHash === remoteHash) return { action: 'same' }
    return remoteHash < localHash
      ? { action: 'accept' }
      : { action: 'skip', reason: 'hash-tiebreak' }
  }

  /** 删除前备份到 $DSH_HOME\remote-plus\file-trash\，保证任何删除都可恢复。 */
  function backupFileBeforeDelete(key, rel) {
    try {
      const root = localPathFor(key)
      if (!root) return
      const full = join(root, rel)
      if (!existsSync(full)) return
      const st = statSync(full)
      if (st.isDirectory()) return
      if (st.size > 256 * 1024 * 1024) return // 超大文件不备份，避免占满磁盘
      const home = process.env.DSH_HOME || join(homedir(), '.dsh')
      const keyTag = createHash('sha256').update(key).digest('hex').slice(0, 8)
      const dest = join(home, 'remote-plus', 'file-trash', `${Date.now()}-${keyTag}-${String(rel).replace(/[/\\:]/g, '_')}`)
      mkdirSync(dirname(dest), { recursive: true })
      copyFileSync(full, dest)
    } catch { /* 备份失败不阻断删除 */ }
  }

  async function deleteFileAt(key, rel) {
    const root = localPathFor(key)
    if (!root) return { ok: false, reason: 'no-local-path' }
    const full = join(root, rel)
    backupFileBeforeDelete(key, rel)
    try { rmSync(full, { force: true }) } catch { /* ignore */ }
    return { ok: true }
  }

  /** 应用远端文件事件：inline（小文件）或 meta（大文件，按块拉取）。 */
  async function applyRemoteFile(key, rel, kind, meta, inlineData, fromIp) {
    if (isTempRel(rel)) return { ok: true, ignored: true, reason: 'temp-file' }
    // 安全策略：永不根据远端事件删除本地文件。远端工作区暂空、换用户目录
    // 或清单异常都可能被误判为“删除”；宁可保留本地文件，也不冒数据丢失风险。
    if (kind === 'delete') {
      debugLog('f-ignore-delete', key, rel)
      return { ok: true, ignored: true, reason: 'delete-sync-disabled' }
    }
    const root = localPathFor(key)
    if (!root) return { ok: false, reason: 'no-local-path' }
    if (!existsSync(root)) {
      // 远端工作区在本机不存在：创建目录并幂等注册，保证“工作区互通”
      try { mkdirSync(root, { recursive: true }) } catch (error) {
        return { ok: false, reason: 'mkdir-failed: ' + String(error && error.message || error) }
      }
      if (!isSelfTestPath(root)) {
        try { await workspaceRegistry.create(root) } catch { /* ignore */ }
      }
      startWatcher(key)
    }
    if (inlineData !== undefined && inlineData !== null) {
      const dataBuffer = Buffer.from(inlineData, 'base64')
      if (meta && typeof meta.hash === 'string' && meta.hash && sha256hex(dataBuffer) !== meta.hash) {
        return { ok: false, reason: 'hash-mismatch' }
      }
      const verdict = decideRemoteWrite(root, rel, meta)
      if (verdict.action !== 'accept') {
        debugLog('f-skip-remote', key, rel, 'reason=' + (verdict.reason || verdict.action))
        return { ok: true, skipped: true, reason: verdict.reason || verdict.action }
      }
    }
    try {
      if (inlineData !== undefined && inlineData !== null) {
        const result = await writeFileAtomic(root, rel, Buffer.from(inlineData, 'base64'), meta && meta.mtimeMs)
        if (result.ok) {
          updateLastScan(key, rel, {
            size: meta ? meta.size : null,
            mtimeMs: meta && meta.mtimeMs ? meta.mtimeMs : 0,
            hash: meta && meta.hash,
          })
        }
        return result
      }
      // 大文件：从来源设备按块拉取
      if (!fromIp) return { ok: false, reason: 'no-source' }
      const full = join(root, rel)
      let same = false
      try {
        const st = statSync(full)
        if (meta && st.size === meta.size) {
          if (typeof meta.hash === 'string' && meta.hash) {
            let localHash = null
            try { localHash = sha256hex(readFileSync(full)) } catch { localHash = null }
            same = localHash === meta.hash
          } else {
            // 无哈希（>HASH_LIMIT）：mtime 容忍 2ms，避免 Windows 时间精度造成反复拉取。
            same = Math.abs(Math.floor(st.mtimeMs) - (Number(meta.mtimeMs) || 0)) <= 2
          }
        }
      } catch { same = false }
      if (same) return { ok: true, skipped: true }
      const preVerdict = decideRemoteWrite(root, rel, meta)
      if (preVerdict.action !== 'accept') {
        debugLog('f-skip-remote', key, rel, 'reason=' + (preVerdict.reason || preVerdict.action))
        return { ok: true, skipped: true, reason: preVerdict.reason || preVerdict.action }
      }
      const tmp = join(root, rel + '.rp-dl.' + process.pid + '.' + (++tmpSeq))
      mkdirSync(dirname(tmp), { recursive: true })
      const cleanup = () => { try { rmSync(tmp, { force: true }) } catch { /* ignore */ } }
      let offset = 0
      let received = 0
      const expected = meta && Number.isFinite(meta.size) ? meta.size : null
      try {
        const handle = await open(tmp, 'w')
        try {
          for (;;) {
            const result = await env.requestJson({
              ip: fromIp, port: env.port, path: '/rp/v1/files/read', method: 'POST',
              body: { auth: syncAuth(), workspaceKey: key, rel, offset, length: CHUNK_SIZE, home: homedir() },
              timeoutMs: 60000, limit: 16 * 1024 * 1024,
            })
            const chunk = result && result.json
            if (!chunk || chunk.ok === false || chunk.data === undefined) { cleanup(); return { ok: false, reason: 'pull-failed' } }
            const buffer = Buffer.from(chunk.data, 'base64')
            if (buffer.length) await handle.write(buffer)
            offset += buffer.length
            received += buffer.length
            if (expected !== null && received > expected) { cleanup(); return { ok: false, reason: 'size-exceeded' } }
            if (chunk.eof || !buffer.length) break
          }
        } finally {
          await handle.close()
        }
      } catch (error) {
        cleanup()
        return { ok: false, reason: String(error && error.message || error) }
      }
      if (expected !== null && received !== expected) {
        cleanup()
        return { ok: false, reason: `size-mismatch:${received}/${expected}` }
      }
      if (meta && typeof meta.hash === 'string' && meta.hash) {
        let actual = null
        try { actual = sha256hex(readFileSync(tmp)) } catch { actual = null }
        if (actual !== meta.hash) { cleanup(); return { ok: false, reason: 'hash-mismatch' } }
      }
      // 下载期间本地可能发生变化，落盘前再裁决一次。
      const finalVerdict = decideRemoteWrite(root, rel, meta)
      if (finalVerdict.action !== 'accept') {
        cleanup()
        return { ok: true, skipped: true, reason: finalVerdict.reason || finalVerdict.action }
      }
      renameSync(tmp, full)
      if (meta && meta.mtimeMs) {
        try { utimesSync(full, new Date(), new Date(meta.mtimeMs)) } catch { /* ignore */ }
      }
      let localMtimeMs = meta && meta.mtimeMs ? meta.mtimeMs : 0
      try { localMtimeMs = Math.floor(statSync(full).mtimeMs) } catch { /* ignore */ }
      updateLastScan(key, rel, {
        size: meta ? meta.size : null,
        mtimeMs: localMtimeMs,
        hash: meta && meta.hash,
      })
      return { ok: true }
    } catch (error) {
      return { ok: false, reason: String(error && error.message || error) }
    }
  }

  function syncAuth() {
    return { deviceId: state.device.id, mac: env.macOf('sync:' + state.device.id) }
  }

  function verifyAuth(body) {
    if (!body || !body.auth || typeof body.auth.deviceId !== 'string' || typeof body.auth.mac !== 'string') return null
    if (body.auth.deviceId !== state.device.id && !state.peers[body.auth.deviceId]) return null
    if (env.macOf('sync:' + body.auth.deviceId) !== body.auth.mac) return null
    return body.auth.deviceId
  }

  const peerRoutes = {
    async 'debug-log'() {
      return { ok: true, lines: debugLines.slice(-500) }
    },
    async manifest(body) {
      if (!verifyAuth(body)) return { ok: false, reason: 'bad-auth' }
      const key = normalizeKey(localizeRemotePath(body.workspaceKey, typeof body.home === 'string' ? body.home : null))
      if (!stageAllowsFiles(key)) return { ok: true, staged: true, files: [] }
      return await manifestFor(key)
    },
    async workspaces(body) {
      if (!verifyAuth(body)) return { ok: false, reason: 'bad-auth' }
      const list = []
      for (const { key, path, title } of localKeys()) {
        list.push({ key, path, title, exists: !!path && existsSync(path) })
      }
      return { ok: true, workspaces: list, home: homedir() }
    },
    async read(body) {
      if (!verifyAuth(body)) return { ok: false, reason: 'bad-auth' }
      const key = normalizeKey(localizeRemotePath(body.workspaceKey, typeof body.home === 'string' ? body.home : null))
      if (!stageAllowsFiles(key)) return { ok: false, reason: 'staged' }
      if (isTempRel(body.rel)) return { ok: false, reason: 'temp-file' }
      return await readChunk(key, body.rel, body.offset || 0, body.length || CHUNK_SIZE)
    },
    async push(body) {
      if (!verifyAuth(body)) return { ok: false, reason: 'bad-auth' }
      const key = normalizeKey(localizeRemotePath(body.workspaceKey, typeof body.home === 'string' ? body.home : null))
      if (!stageAllowsFiles(key)) return { ok: true, staged: true }
      if (isTempRel(body.rel)) return { ok: true, ignored: true, reason: 'temp-file' }
      return await applyRemoteFile(key, body.rel, body.kind, body.meta, body.data, body.__fromIp)
    },
  }

  function broadcast(path, body) {
    const targets = Object.values(state.peers).filter((p) => p.ip && env.onlinePeers.has(p.id))
    return Promise.all(targets.map(async (p) => {
      const result = await env.requestJson({
        ip: p.ip, port: env.port, path, method: 'POST',
        body: { ...body, auth: syncAuth() }, timeoutMs: 30000,
      })
      return !!(result && result.json && result.json.ok !== false)
    }))
  }

  async function pushChanged(key, rel, kind) {
    if (isTempRel(rel)) return
    if (!stageAllowsFiles(key)) return
    const root = localPathFor(key)
    if (!root) return
    const full = join(root, rel)
    try {
      if (kind === 'delete') {
        // 本地删除不传播，避免把另一台机器的文件也删掉。
        removeLastScan(key, rel)
        return
      }
      const st = statSync(full)
      if (!st.isFile()) return
      const meta = { size: st.size, mtimeMs: Math.floor(st.mtimeMs) }
      if (st.size <= INLINE_LIMIT) {
        const data = readFileSync(full)
        meta.hash = sha256hex(data)
        await broadcast('/rp/v1/files/push', { workspaceKey: key, rel, kind: 'write', meta, data: data.toString('base64'), home: homedir() })
      } else {
        if (st.size <= HASH_LIMIT) meta.hash = sha256hex(await readFileBuffer(full))
        await broadcast('/rp/v1/files/push', { workspaceKey: key, rel, kind: 'write', meta, home: homedir() })
      }
      updateLastScan(key, rel, { size: meta.size, mtimeMs: meta.mtimeMs, hash: meta.hash })
      stats.files += 1
    } catch { /* 文件已消失 */ }
  }

  async function scanTick() {
    if (disposed || !ready) return
    if (!stageAllowsFileSync()) return
    debugLog('f-scan')
    for (const { key } of localKeys()) {
      const root = localPathFor(key)
      if (!root || !existsSync(root)) continue
      try { await cleanupTempFiles(root) } catch { /* ignore */ }
      const manifest = await manifestFor(key)
      if (!manifest.ok) continue
      const previous = lastScan.get(key) || new Map()
      const current = new Map()
      for (const file of manifest.files) {
        if (file.dir) continue
        current.set(file.rel, { size: file.size, mtimeMs: file.mtimeMs, hash: file.hash || undefined })
        const prev = previous.get(file.rel)
        let changed = !prev || prev.size !== file.size || prev.mtimeMs !== file.mtimeMs
        // size/mtime 相同但内容哈希不同（同 size 同 mtime 的内容分歧）也要推送
        if (!changed && prev.hash !== undefined && file.hash && prev.hash !== file.hash) changed = true
        if (changed) {
          await pushChanged(key, file.rel, 'write')
        }
      }
      for (const rel of previous.keys()) {
        if (!current.has(rel) && !isTempRel(rel)) await pushChanged(key, rel, 'delete')
      }
      lastScan.set(key, current)
    }
  }

  function startWatcher(key) {
    key = normalizeKey(key)
    if (watchers.has(key)) return
    const root = localPathFor(key)
    if (!root || !existsSync(root)) return
    try {
      const watcher = watch(root, { recursive: true }, (_event, filename) => {
        if (disposed || !filename) return
        const rel = String(filename).split(sep).join('/')
        if (rel.includes('.rp-tmp') || rel.includes('.rp-dl')) return
        const timers = watcher.__timers || (watcher.__timers = new Map())
        clearTimeout(timers.get(rel))
        timers.set(rel, setTimeout(() => {
          timers.delete(rel)
          const full = join(root, rel)
          const previous = (lastScan.get(key) || new Map()).get(rel)
          if (!existsSync(full)) {
            // 删除：仅当本地快照里有它才广播（防瞬时创建-删除噪声）
            if (previous) pushChanged(key, rel, 'delete').catch(() => {})
            return
          }
          let st
          try { st = statSync(full) } catch { return }
          if (!st.isFile()) return
          const size = st.size
          const mtimeMs = Math.floor(st.mtimeMs)
          if (previous && previous.size === size && previous.mtimeMs === mtimeMs) {
            // size+mtime 未变：有哈希时再核对内容，无哈希（大文件）视为未变
            if (previous.hash === undefined) return
            let hash = null
            try { if (size <= HASH_LIMIT) hash = sha256hex(readFileSync(full)) } catch { return }
            if (!hash || hash === previous.hash) return
          }
          pushChanged(key, rel, 'write').catch(() => {})
        }, 800))
      })
      watchers.set(key, watcher)
    } catch {
      // 不支持递归监听时由 scanTick 兜底
    }
  }

  async function bootstrap() {
    if (!ready) return
    for (const { key } of localKeys()) {
      startWatcher(key)
      try {
        const root = localPathFor(key)
        if (root && existsSync(root)) await cleanupTempFiles(root)
      } catch { /* ignore */ }
      const manifest = await manifestFor(key)
      if (!manifest.ok) continue
      const map = new Map()
      for (const file of manifest.files) {
        if (!file.dir) map.set(file.rel, { size: file.size, mtimeMs: file.mtimeMs, hash: file.hash || undefined })
      }
      lastScan.set(key, map)
    }
    debugLog('f-bootstrap-done', 'keys=' + localKeys().map((k) => k.key).join(' | '))
    env.log('文件镜像已启动：', [...localKeys()].map((k) => k.key).join(', ') || '(无工作区)')
  }

  /** 工作区分类互通：把对端的工作区在本机创建目录并幂等注册，使两侧工作区列表并集收敛。 */
  async function registerRemoteWorkspaces(peer) {
    if (!ready) return
    const result = await env.requestJson({
      ip: peer.ip, port: env.port, path: '/rp/v1/files/workspaces', method: 'POST',
      body: { auth: syncAuth() }, timeoutMs: 15000, limit: 2 * 1024 * 1024,
    })
    const list = result && result.json && result.json.workspaces
    if (!Array.isArray(list)) return
    const remoteHome = result.json && typeof result.json.home === 'string' ? result.json.home : null
    for (const ws of list) {
      if (!ws) continue
      const rawPath = typeof ws.path === 'string' && ws.path ? ws.path : ws.key
      if (typeof rawPath !== 'string' || !rawPath) continue
      const localPath = localizeRemotePath(rawPath, remoteHome)
      if (!isAbsolute(localPath)) continue
      if (isSelfTestPath(localPath) || isSelfTestPath(rawPath)) continue
      const key = normalizeKey(localPath)
      const title = typeof ws.title === 'string' && ws.title ? ws.title : undefined
      const existing = localKeys().some((k) => pathKey(k.key) === pathKey(key))
      if (existing) {
        // 已有工作区：标题仍为默认目录名（旧版只传路径创建）时，跟对端标题对齐；用户自定义标题不覆盖。
        if (title) {
          try {
            const current = (workspaceRegistry.list() || []).find((w) => pathKey(w.path) === pathKey(key))
            const base = basename(key.replace(/[\\/]+$/, ''))
            if (current && current.title === base && current.title !== title) await current.setTitle(title)
          } catch { /* 标题对齐失败忽略 */ }
        }
        startWatcher(key)
        continue
      }
      try {
        mkdirSync(localPath, { recursive: true })
        await workspaceRegistry.create(localPath, title)
        startWatcher(key)
        env.log('注册对端工作区：', localPath)
      } catch { /* 目录创建/注册失败忽略 */ }
    }
  }

  /** 从对端拉差异（上线/定时）。 */
  async function syncWithPeer(peer) {
    if (!ready) return
    const mode = stageMode()
    if (mode !== 'workspaces' && mode !== 'files' && mode !== 'full') return
    debugLog('f-tick', 'peer=' + peer.id, 'mode=' + mode, 'online=' + env.onlinePeers.has(peer.id))
    // 工作区分类互通：先注册对端有而本机没有的工作区（创建目录 + 幂等注册），
    // 这样两侧的工作区列表会并集收敛，之后文件镜像覆盖全部工作区。
    await registerRemoteWorkspaces(peer)
    if (!stageAllowsFileSync()) return
    debugLog('f-keys', localKeys().map((k) => k.key).join(' | '))
    for (const { key } of localKeys()) {
      if (mode === 'files' && !stageAllowsFiles(key)) continue
      debugLog('f-key-begin', key)
      const result = await env.requestJson({
        ip: peer.ip, port: env.port, path: '/rp/v1/files/manifest', method: 'POST',
        body: { auth: syncAuth(), workspaceKey: key, home: homedir() }, timeoutMs: 30000, limit: 134217728,
      })
      const manifest = result && result.json
      debugLog('f-manifest', key, 'ok=' + !!(manifest && manifest.ok), 'files=' + (manifest && manifest.files ? manifest.files.length : -1), 'truncated=' + !!(manifest && manifest.truncated))
      if (!manifest || !manifest.ok || !manifest.files) continue
      // 分阶段门控期间，对端会对 manifest 返回 { ok:true, staged:true, files:[] }。
      // 这不是“对端真的删空了工作区”，绝不能拿它参与删除传播（否则两轮后会清空本地）。
      if (manifest.staged === true) continue
      const root = localPathFor(key)
      if (!root || !existsSync(root)) continue
      let pullCount = 0
      const previous = lastScan.get(key) || new Map()
      let peerPrevious = lastPeerManifest.get(peer.id)
      peerPrevious = peerPrevious && peerPrevious.get(key)
      const next = new Map()
      for (const file of manifest.files) {
        if (file.dir) continue
        if (isTempRel(file.rel)) continue
        next.set(file.rel, { size: file.size, mtimeMs: file.mtimeMs, hash: file.hash || undefined })
        const prev = previous.get(file.rel)
        // 有哈希时以“size+hash”判同；mtime 在跨 Windows 机器复制/utimes 时可能差 1ms，
        // 若把 mtime 精确相等当作判同条件，会无限重复拉取同一个未变化的文件。
        let same = false
        if (prev && prev.size === file.size) {
          if (prev.hash !== undefined && file.hash) same = prev.hash === file.hash
          else if (prev.hash !== undefined || file.hash) same = false
          else same = Math.abs((prev.mtimeMs || 0) - (file.mtimeMs || 0)) <= 2
        }
        if (same) continue
        // 安全冲突裁决（本地较新保留 / 空文件不覆盖非空 / mtime 相同按大小、哈希裁决）。
        const verdict = decideRemoteWrite(root, file.rel, file)
        if (verdict.action !== 'accept') {
          debugLog('f-skip-pull', key, file.rel, 'reason=' + (verdict.reason || verdict.action))
          continue
        }
        debugLog('f-pull', key, file.rel, 'size=' + file.size)
        const transferKey = key + '\0' + file.rel
        if (inflightPulls.has(transferKey)) continue
        inflightPulls.add(transferKey)
        try {
          const probe = await env.requestJson({
            ip: peer.ip, port: env.port, path: '/rp/v1/files/read', method: 'POST',
            body: { auth: syncAuth(), workspaceKey: key, rel: file.rel, offset: 0, length: INLINE_LIMIT + 1, home: homedir() }, timeoutMs: 30000,
          })
          if (!probe || !probe.json) continue
          if (probe.json.ok && probe.json.eof) {
            await applyRemoteFile(key, file.rel, 'write', file, probe.json.data)
          } else if (probe.json.ok) {
            await applyRemoteFile(key, file.rel, 'write', file, null, peer.ip)
          }
          stats.files += 1
          pullCount += 1
        } finally {
          inflightPulls.delete(transferKey)
        }
      }
      // 删除传播已禁用：清单缺失只代表对端暂时没有该文件，可能来自空工作区、
      // 换用户名或目录未就绪，绝不据此删除本地文件。
      let byPeer = lastPeerManifest.get(peer.id)
      if (!byPeer) { byPeer = new Map(); lastPeerManifest.set(peer.id, byPeer) }
      byPeer.set(key, next)
      // 注意：绝不把 lastScan 覆盖成对端清单 —— 那是“本机实际状态”的快照，
      // 覆盖会导致 scanTick 把本机存在而远端没有的文件误判为已删除并广播 delete。
      debugLog('f-key-end', key, 'pulled=' + pullCount)
    }
  }

  // ---- 自检：源目录 → 清单 → 目标目录重放 ----
  async function selfTest() {
    const home = process.env.DSH_HOME || join(homedir(), '.dsh')
    const base = join(home, 'remote-plus', 'file-selftest')
    const src = join(base, 'src')
    const dst = join(base, 'dst')
    try { rmSync(base, { recursive: true, force: true }) } catch { /* ignore */ }
    mkdirSync(join(src, 'sub'), { recursive: true })
    mkdirSync(dst, { recursive: true })
    const payload = Buffer.from('Remote Plus 文件自检 ' + Date.now())
    writeFileSync(join(src, 'sub', 'hello.txt'), payload)
    const key = normalizeKey(src)
    const manifest = await manifestFor(key)
    const file = manifest.files.find((f) => f.rel === 'sub/hello.txt')
    if (!file) return { ok: false, reason: 'manifest-miss' }
    const inline = file.size <= INLINE_LIMIT ? (await readFileBuffer(join(src, file.rel))).toString('base64') : null
    state.fileMap ||= {}
    state.fileMap[key] = dst
    const applyResult = await applyRemoteFile(key, file.rel, 'write', file, inline)
    let verified = false
    if (applyResult.ok) {
      const target = readFileSync(join(dst, file.rel))
      verified = target.equals(payload)
    }
    try { rmSync(base, { recursive: true, force: true }) } catch { /* ignore */ }
    return { ok: !!(applyResult.ok && verified), reason: applyResult.ok ? (verified ? null : 'mismatch') : applyResult.reason }
  }

  function localView() {
    const keys = localKeys().map((k) => ({ key: k.key, path: k.path, matched: !!localPathFor(k.key) && existsSync(localPathFor(k.key)) }))
    return {
      ready,
      stage: { mode: stageMode(), workspace: env.stage ? env.stage.workspace : null, source: env.stage ? env.stage.source : 'default' },
      workspaces: keys,
      syncedFiles: stats.files,
      syncedBytes: stats.bytes,
      errors: stats.errors,
    }
  }

  return {
    ready,
    peerRoutes,
    syncWithPeer,
    localView,
    selfTest,
    async start() {
      if (!ready) return
      await bootstrap()
      if (state.fileMap) for (const key of Object.keys(state.fileMap)) startWatcher(key)
      const scanTimer = setInterval(() => { scanTick().catch(() => {}) }, 15000)
      const pullTimer = setInterval(() => {
        for (const peer of Object.values(state.peers)) {
          if (peer.ip && env.onlinePeers.has(peer.id)) syncWithPeer(peer).catch(() => {})
        }
      }, 20000)
      disposers.push(() => { clearInterval(scanTimer); clearInterval(pullTimer) })
    },
    dispose() {
      disposed = true
      for (const watcher of watchers.values()) { try { watcher.close() } catch { /* ignore */ } }
      watchers.clear()
      for (const dispose of disposers) { try { dispose() } catch { /* ignore */ } }
    },
  }
}
