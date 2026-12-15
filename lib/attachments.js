/** Remote Plus 附件对象同步引擎。
 *  对话里的图片/附件在会话事件中以 sha256:xxxx 引用，实体存放在
 *  $DSH_HOME/attachments/v1/objects/<前2位>/<完整sha256>。
 *  本引擎在配对设备间镜像这个对象目录（内容寻址，天然幂等、不会互相覆盖）：
 *  - 两端各自定时拉取对方清单，缺少的对象按块从对端读取；
 *  - 不开新端口，复用 /rp/v1/attachments/* 路由；
 *  - 只在 sessions/files/full 阶段生效，off/workspaces/plugins 阶段完全不传数据。
 */

import { mkdirSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { readdir, open, stat } from 'node:fs/promises'
import { dirname, join, resolve, sep } from 'node:path'
import { homedir } from 'node:os'

const INLINE_LIMIT = 256 * 1024
const CHUNK_SIZE = 4 * 1024 * 1024
const MANIFEST_LIMIT = 50000
const SYNC_INTERVAL_MS = 20000

export function createAttachmentSyncEngine(ctx, state, env) {
  const root = join(process.env.DSH_HOME || join(homedir(), '.dsh'), 'attachments', 'v1', 'objects')
  const base = resolve(root)
  let disposed = false
  let timer = null
  let ticking = false
  const stats = { files: 0, bytes: 0, errors: 0 }
  const debugLines = []

  function debugLog(...parts) {
    let line = new Date().toISOString() + ' ' + parts.map((p) => (typeof p === 'string' ? p : JSON.stringify(p))).join(' ')
    if (line.length > 1500) line = line.slice(0, 1500)
    debugLines.push(line)
    if (debugLines.length > 300) debugLines.shift()
    try { env.log('ATT-DEBUG ' + line) } catch { /* ignore */ }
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

  /** 只允许内容寻址对象路径：<2位hex>/<64位hex，且文件名以目录名开头> */
  function resolveRel(rel) {
    if (typeof rel !== 'string') return null
    const m = /^([0-9a-f]{2})\/([0-9a-f]{64})$/.exec(rel)
    if (!m || !m[2].startsWith(m[1])) return null
    const full = resolve(base, rel)
    if (!full.startsWith(base + sep)) return null
    return full
  }

  function stageAllowsAttachments() {
    const mode = (env.stage && env.stage.mode) || 'off'
    return mode === 'sessions' || mode === 'files' || mode === 'full'
  }

  async function walk() {
    const out = []
    const stack = ['']
    while (stack.length) {
      const relDir = stack.pop()
      let entries
      try { entries = await readdir(join(base, relDir), { withFileTypes: true }) } catch { continue }
      for (const entry of entries) {
        const rel = relDir ? `${relDir}/${entry.name}` : entry.name
        if (entry.isDirectory()) {
          stack.push(rel)
        } else if (entry.isFile()) {
          const full = resolveRel(rel)
          if (!full) continue
          try {
            const st = await stat(full)
            out.push({ rel, size: st.size, mtimeMs: Math.floor(st.mtimeMs), hash: entry.name })
          } catch { /* file vanished */ }
        }
      }
    }
    return out
  }

  async function manifestFor() {
    const files = await walk()
    // 新对象优先：最近对话里刚引用的图片/附件先传，老对象随后补全。
    files.sort((a, b) => b.mtimeMs - a.mtimeMs)
    return {
      ok: true,
      files: files.slice(0, MANIFEST_LIMIT),
      total: files.length,
      truncated: files.length > MANIFEST_LIMIT,
    }
  }

  async function readChunk(rel, offset, length) {
    const full = resolveRel(rel)
    if (!full) return { ok: false, reason: 'bad-rel' }
    try {
      const st = await stat(full)
      if (!st.isFile()) return { ok: false, reason: 'not-file' }
      const off = Math.max(0, Number(offset) || 0)
      const len = Math.min(CHUNK_SIZE, Math.max(1, Number(length) || CHUNK_SIZE))
      const handle = await open(full, 'r')
      try {
        const buffer = Buffer.allocUnsafe(len)
        const { bytesRead } = await handle.read(buffer, 0, len, off)
        return {
          ok: true,
          data: buffer.subarray(0, bytesRead).toString('base64'),
          offset: off,
          size: st.size,
          eof: off + bytesRead >= st.size,
        }
      } finally {
        await handle.close()
      }
    } catch (error) {
      return { ok: false, reason: String(error && error.message || error) }
    }
  }

  function requestRead(peer, rel, offset, length) {
    return env.requestJson({
      ip: peer.ip, port: env.port, path: '/rp/v1/attachments/read', method: 'POST',
      body: { auth: syncAuth(), rel, offset, length }, timeoutMs: 60000, limit: 64 * 1024 * 1024,
    }).then((result) => (result && result.json) || null)
  }

  async function pullFile(peer, file) {
    const full = resolveRel(file.rel)
    if (!full) return false
    const tmp = full + '.rp-att-tmp'
    try {
      const probe = await requestRead(peer, file.rel, 0, INLINE_LIMIT + 1)
      if (!probe || !probe.ok || !probe.data) throw new Error((probe && probe.reason) || 'read-failed')
      mkdirSync(dirname(full), { recursive: true })
      if (probe.eof) {
        const data = Buffer.from(probe.data, 'base64')
        if (data.length !== file.size) throw new Error('size-mismatch')
        writeFileSync(tmp, data)
        renameSync(tmp, full)
        return true
      }
      const handle = await open(tmp, 'w')
      try {
        let offset = 0
        while (offset < file.size) {
          const want = Math.min(CHUNK_SIZE, file.size - offset)
          const chunk = await requestRead(peer, file.rel, offset, want)
          if (!chunk || !chunk.ok || !chunk.data) throw new Error((chunk && chunk.reason) || 'read-failed')
          const buffer = Buffer.from(chunk.data, 'base64')
          if (!buffer.length) throw new Error('empty-chunk')
          await handle.write(buffer)
          offset += buffer.length
          if (chunk.eof && offset < file.size) throw new Error('early-eof')
        }
      } finally {
        await handle.close()
      }
      if (statSync(tmp).size !== file.size) throw new Error('size-mismatch')
      renameSync(tmp, full)
      return true
    } catch (error) {
      stats.errors += 1
      debugLog('a-error', peer.id, file.rel, String(error && error.message || error))
      try { rmSync(tmp, { force: true }) } catch { /* ignore */ }
      return false
    }
  }

  function needsPull(local, file) {
    if (!local) return true
    // 内容寻址对象：同 rel 即同内容；只有本地残缺/大小不符时才重新拉取。
    return local.size !== file.size
  }

  async function syncWithPeer(peer) {
    if (disposed) return
    if (!stageAllowsAttachments()) return
    debugLog('a-tick', 'peer=' + peer.id, 'mode=' + ((env.stage && env.stage.mode) || 'off'))
    try { mkdirSync(base, { recursive: true }) } catch { /* ignore */ }
    const result = await env.requestJson({
      ip: peer.ip, port: env.port, path: '/rp/v1/attachments/manifest', method: 'POST',
      body: { auth: syncAuth() }, timeoutMs: 30000, limit: 16 * 1024 * 1024,
    })
    const manifest = result && result.json
    if (!manifest || !manifest.ok || !Array.isArray(manifest.files)) return
    const local = new Map((await manifestFor()).files.map((f) => [f.rel, f]))
    let pulled = 0
    let bytes = 0
    debugLog('a-manifest', 'peer=' + peer.id, 'peerFiles=' + manifest.files.length, 'localFiles=' + local.size)
    for (const file of manifest.files) {
      if (!resolveRel(file.rel)) continue
      if (!needsPull(local.get(file.rel), file)) continue
      debugLog('a-pull', 'peer=' + peer.id, file.rel, 'size=' + file.size)
      const ok = await pullFile(peer, file)
      if (ok) {
        pulled += 1
        bytes += file.size
        stats.files += 1
        stats.bytes += file.size
      }
    }
    if (pulled) debugLog('a-done', 'peer=' + peer.id, 'pulled=' + pulled, 'bytes=' + bytes)
  }

  async function tick() {
    if (disposed || ticking) return
    ticking = true
    try {
      for (const peer of Object.values(state.peers || {})) {
        if (peer && peer.ip && env.onlinePeers.has(peer.id)) {
          try { await syncWithPeer(peer) } catch (error) {
            stats.errors += 1
            debugLog('a-tick-error', peer.id, String(error && error.message || error))
          }
        }
      }
    } finally {
      ticking = false
    }
  }

  const peerRoutes = {
    async manifest(body) {
      if (!verifyAuth(body)) return { ok: false, reason: 'bad-auth' }
      if (!stageAllowsAttachments()) return { ok: true, staged: true, files: [] }
      return await manifestFor()
    },
    async read(body) {
      if (!verifyAuth(body)) return { ok: false, reason: 'bad-auth' }
      if (!stageAllowsAttachments()) return { ok: false, reason: 'staged' }
      return await readChunk(body.rel, body.offset || 0, body.length || CHUNK_SIZE)
    },
    async 'debug-log'(body) {
      if (!verifyAuth(body)) return { ok: false, reason: 'bad-auth' }
      return { ok: true, lines: debugLines.slice(-300), stats }
    },
  }

  return {
    ready: true,
    peerRoutes,
    get root() { return base },
    start() {
      if (timer || disposed) return
      try { mkdirSync(base, { recursive: true }) } catch { /* ignore */ }
      timer = setInterval(() => { tick().catch(() => {}) }, SYNC_INTERVAL_MS)
      setTimeout(() => { tick().catch(() => {}) }, 3000)
      debugLog('a-start', 'root=' + base)
    },
    dispose() {
      disposed = true
      if (timer) { clearInterval(timer); timer = null }
    },
    syncWithPeer,
    tick,
    stats,
    get debugLines() { return debugLines },
  }
}
