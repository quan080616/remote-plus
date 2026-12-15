/** Remote Plus — Host half。
 * M1：Tailscale 网络、设备身份、配对审批、设备面板后端。
 * 架构说明：M2 起在此长连接通道上推送会话/消息/思考轨迹事件流（毫秒级实时）。
 */

import { createHash, createHmac, generateKeyPairSync, randomBytes, randomUUID } from 'node:crypto'
import { createServer, request as httpRequest } from 'node:http'
import { execFile } from 'node:child_process'
import { homedir, hostname, networkInterfaces } from 'node:os'
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { createSyncEngine } from './lib/sync.js'
import { createFileSyncEngine } from './lib/files.js'
import { createPluginSyncEngine } from './lib/plugins.js'
import { createLockEngine } from './lib/lock.js'
import { localizeRemotePath } from './lib/paths.js'
import { createAttachmentSyncEngine } from './lib/attachments.js'
import { detectTailscale, installTailscale } from './lib/tailscale.js'
import qrImage from './lib/vendor/qr.js'
import { bundleTarball, tarballVersion } from './lib/tarball.js'

const PROTOCOL_VERSION = 1
const PLUGIN_VERSION = (() => {
  try {
    const raw = readFileSync(new URL('./package.json', import.meta.url), 'utf8')
    return JSON.parse(raw).version || '0.0.0'
  } catch { return '0.0.0' }
})()
const BASE_PORT = Number(process.env.RP_PORT) || 25137
const PUBLIC_PORT = Number(process.env.RP_PUBLIC_PORT) || 25138
const HELLO_PATH = '/rp/v1/hello'

const b64u = (input) => Buffer.isBuffer(input) ? input.toString('base64url') : Buffer.from(input).toString('base64url')
const sha256 = (text) => createHash('sha256').update(text).digest('hex')
const mac = (key, message) => createHmac('sha256', key).update(message).digest('base64url')
const networkIdOf = (key) => sha256('rpnet:' + key).slice(0, 16)
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

function isTailscaleIp(ip) {
  const parts = String(ip).split('.').map(Number)
  return parts.length === 4 && parts[0] === 100 && parts[1] >= 64 && parts[1] <= 127
}

function localTailscaleIpv4s() {
  const out = []
  for (const addrs of Object.values(networkInterfaces())) {
    for (const addr of addrs || []) {
      if (addr.family === 'IPv4' && !addr.internal && isTailscaleIp(addr.address)) out.push(addr.address)
    }
  }
  return out
}

function tailscaleStatus() {
  const exes = process.platform === 'win32'
    ? ['tailscale', 'C:\\Program Files\\Tailscale\\tailscale.exe']
    : ['tailscale']
  return new Promise((resolve) => {
    const attempt = (index) => {
      if (index >= exes.length) return resolve(null)
      execFile(exes[index], ['status', '--json'], { timeout: 5000, windowsHide: true }, (error, stdout) => {
        if (error) return attempt(index + 1)
        try { resolve(JSON.parse(stdout)) } catch { attempt(index + 1) }
      })
    }
    attempt(0)
  })
}

function tailscaleFunnelStatus() {
  const exes = process.platform === 'win32'
    ? ['tailscale', 'C:\\Program Files\\Tailscale\\tailscale.exe']
    : ['tailscale']
  return new Promise((resolve) => {
    const attempt = (index) => {
      if (index >= exes.length) return resolve('')
      execFile(exes[index], ['funnel', 'status'], { timeout: 5000, windowsHide: true }, (error, stdout) => {
        if (error) return attempt(index + 1)
        resolve(String(stdout || ''))
      })
    }
    attempt(0)
  })
}

function statePath() {
  const home = process.env.DSH_HOME || join(homedir(), '.dsh')
  return join(home, 'remote-plus', 'state.json')
}

function loadState() {
  try { return JSON.parse(readFileSync(statePath(), 'utf8')) } catch { return {} }
}

function saveState(state) {
  const file = statePath()
  mkdirSync(dirname(file), { recursive: true })
  const tmp = file + '.tmp'
  writeFileSync(tmp, JSON.stringify(state, null, 2))
  renameSync(tmp, file)
}

function ensureIdentity(state) {
  if (!state.device) {
    const { publicKey } = generateKeyPairSync('ed25519')
    const pub = publicKey.export({ type: 'spki', format: 'der' })
    state.device = { id: sha256(pub).slice(0, 16), name: hostname(), pub: b64u(pub), created: Date.now() }
  }
  // 首次启动创建网络钥匙（本机即主设备）；被踢后 network 置 null 表示未配对，不再自动重建。
  if (state.network === undefined) {
    const key = b64u(randomBytes(32))
    state.network = { id: networkIdOf(key), key }
  }
  if (state.network && !state.primaryId) state.primaryId = state.device.id
  if (!state.network) state.primaryId = null
  if (state.joinedAt === undefined) state.joinedAt = 0
  state.peers ||= {}
  state.pending ||= {}
  state.denied ||= {}
  state.kicked ||= {}
  return state
}

function mergeRoster(state, roster) {
  let changed = false
  for (const entry of roster || []) {
    if (!entry || !entry.id || entry.id === state.device.id) continue
    if (state.kicked[entry.id]) continue
    const existing = state.peers[entry.id]
    if (!existing) {
      state.peers[entry.id] = { id: entry.id, name: entry.name || entry.id, ip: entry.ip || '', joinedAt: entry.joinedAt || 0, pub: '' }
      changed = true
    } else if (existing.ip !== entry.ip || existing.name !== entry.name) {
      if (entry.ip) existing.ip = entry.ip
      if (entry.name) existing.name = entry.name
      changed = true
    }
  }
  if (changed) saveState(state)
}

function replaceRoster(state, roster) {
  const next = {}
  // The primary does not list itself in its own roster; keep its peer record.
  if (state.primaryId && state.peers[state.primaryId]) {
    next[state.primaryId] = state.peers[state.primaryId]
  }
  for (const entry of roster || []) {
    if (!entry || !entry.id || entry.id === state.device.id) continue
    if (state.kicked[entry.id]) continue
    const existing = state.peers[entry.id]
    next[entry.id] = {
      id: entry.id,
      name: entry.name || (existing && existing.name) || entry.id,
      ip: entry.ip || (existing && existing.ip) || '',
      joinedAt: entry.joinedAt || (existing && existing.joinedAt) || 0,
      pub: (existing && existing.pub) || '',
    }
  }
  if (JSON.stringify(next) !== JSON.stringify(state.peers)) {
    state.peers = next
    saveState(state)
  }
}

function requestJson({ ip, port, path, method = 'GET', body, timeoutMs = 3000, limit = 67108864 }) {
  return new Promise((resolve) => {
    const payload = body === undefined ? null : Buffer.from(JSON.stringify(body))
    const req = httpRequest({
      host: ip, port, path, method,
      headers: payload ? { 'content-type': 'application/json', 'content-length': payload.length } : {},
    }, (res) => {
      const chunks = []
      let size = 0
      res.on('data', (chunk) => chunks.push(chunk))
      res.on('data', (chunk) => { size += chunk.length; if (size > limit) { req.destroy(); resolve({ status: res.statusCode, json: null, tooLarge: true }) } })
      res.on('end', () => {
        if (size > limit) return
        try { resolve({ status: res.statusCode, json: JSON.parse(Buffer.concat(chunks).toString('utf8')) }) }
        catch { resolve({ status: res.statusCode, json: null }) }
      })
    })
    req.on('error', () => resolve(null))
    req.setTimeout(timeoutMs, () => { req.destroy(); resolve(null) })
    if (payload) req.write(payload)
    req.end()
  })
}

async function readJsonBody(req, limit = 65536) {
  const chunks = []
  let size = 0
  for await (const chunk of req) {
    size += chunk.length
    if (size > limit) throw new Error('body-too-large')
    chunks.push(chunk)
  }
  if (!chunks.length) return {}
  const text = Buffer.concat(chunks).toString('utf8')
  if (!text) return {}
  return JSON.parse(text)
}

function sendJson(res, status, body) {
  if (res.headersSent) return
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'access-control-allow-origin': '*',
  })
  res.end(JSON.stringify(body))
}

function rosterOf(state) {
  return Object.values(state.peers).map((p) => ({ id: p.id, name: p.name, ip: p.ip, joinedAt: p.joinedAt || 0 }))
}

function selfRecord(state, env) {
  return { id: state.device.id, name: state.device.name, ip: env.tailscaleIp || '', joinedAt: state.joinedAt || 0 }
}

function helloPayload(state, env) {
  return {
    v: PROTOCOL_VERSION,
    id: state.device.id,
    name: state.device.name,
    networkId: state.network ? state.network.id : null,
    primaryId: state.primaryId,
    roster: rosterOf(state),
    stage: env && env.stage ? { mode: env.stage.mode, workspace: env.stage.workspace } : null,
    home: homedir(),
    // 版本号用于运维判断“对面那台到底装的是哪个版本”，避免升级后仍跑旧逻辑。
    version: PLUGIN_VERSION,
  }
}

async function handleJoin(state, env, body, res) {
  if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
  if (!body || typeof body.code !== 'string' || !body.id || !body.name) {
    return sendJson(res, 400, { ok: false, reason: 'bad-request' })
  }
  if (body.code !== state.network.key) return sendJson(res, 403, { ok: false, reason: 'bad-code' })
  // A previously kicked device may ask to join again; the owner still has to approve it.
  if (state.kicked[body.id]) delete state.kicked[body.id]
  if (state.peers[body.id]) {
    return sendJson(res, 200, { ok: true, already: true, primaryId: state.primaryId, roster: rosterOf(state) })
  }
  const canApprove = state.device.id === state.primaryId || !env.onlinePeers.has(state.primaryId)
  if (!canApprove) return sendJson(res, 200, { ok: false, reason: 'not-primary', primaryId: state.primaryId })
  state.pending[body.id] = {
    id: body.id, name: String(body.name), ip: String(body.ip || ''),
    pub: String(body.pub || ''), ts: Date.now(),
  }
  saveState(state)
  return sendJson(res, 200, { ok: true, pending: true })
}

async function handlePeerRequest(state, env, req, res) {
  const url = new URL(req.url, 'http://peer')
  const method = req.method || 'GET'
  try {
    if (method === 'GET' && url.pathname === HELLO_PATH) return sendJson(res, 200, helloPayload(state, env))
    // GET/HEAD 都支持：pnpm 只会发 GET，但别的客户端（curl -I、浏览器嗅探）会发 HEAD。
    if ((method === 'GET' || method === 'HEAD') && url.pathname === '/rp/v1/bundle.tgz') {
      let buffer
      try {
        buffer = bundleTarball()
      } catch (error) {
        // 自己的包正在被卸载替换时现场打不出来：明确回 503，别让 pnpm 只看到 "Bad Request"
        return sendJson(res, 503, {
          ok: false,
          reason: 'bundle-unavailable',
          detail: String((error && error.message) || error),
        })
      }
      res.writeHead(200, {
        'content-type': 'application/gzip',
        'content-length': buffer.length,
        'cache-control': 'no-cache',
        'content-disposition': 'attachment; filename="remote-plus.tgz"',
      })
      return method === 'HEAD' ? res.end() : res.end(buffer)
    }
    if (method === 'GET' && url.pathname === '/rp/v1/pair-status') {
      const id = url.searchParams.get('id')
      if (!id) return sendJson(res, 400, { ok: false, reason: 'missing-id' })
      if (state.peers[id]) {
        return sendJson(res, 200, { status: 'granted', primaryId: state.primaryId, responder: selfRecord(state, env), roster: rosterOf(state) })
      }
      if (state.pending[id]) return sendJson(res, 200, { status: 'pending' })
      if (state.denied[id]) return sendJson(res, 200, { status: 'denied' })
      return sendJson(res, 200, { status: 'unknown' })
    }
    if (method === 'POST' && url.pathname === '/rp/v1/join') {
      return handleJoin(state, env, await readJsonBody(req), res)
    }
    if (method === 'POST' && url.pathname === '/rp/v1/join-self') {
      // 自助配对入口：本机未配对时，凭配对码在插件进程内执行与 UI 完全相同的 joinNetwork 流程。
      // 用途：让本机上的自动化/助手可以直接发起配对（用户在对端点"同意"即可），无需手动操作本机界面。
      if (state.network) return sendJson(res, 403, { ok: false, reason: 'already-paired' })
      const body = await readJsonBody(req)
      if (!body || typeof body.code !== 'string' || !/^[A-Za-z0-9_-]{40,64}$/.test(body.code)) {
        return sendJson(res, 400, { ok: false, reason: 'bad-code-format' })
      }
      const result = await joinNetwork(state, env, body.code)
      return sendJson(res, result.ok ? 200 : 403, result)
    }
    if (method === 'POST' && url.pathname === '/rp/v1/kick') {
      if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
      const body = await readJsonBody(req)
      if (!body || !body.peerId || !body.mac) return sendJson(res, 400, { ok: false, reason: 'bad-request' })
      if (body.peerId !== state.device.id) return sendJson(res, 403, { ok: false, reason: 'not-target' })
      if (mac(state.network.key, 'kick:' + body.peerId) !== body.mac) return sendJson(res, 403, { ok: false, reason: 'bad-mac' })
      state.network = null
      state.primaryId = null
      state.joinedAt = null
      state.peers = {}
      state.pending = {}
      state.denied = {}
      saveState(state)
      return sendJson(res, 200, { ok: true })
    }
    if (method === 'POST' && url.pathname === '/rp/v1/transfer') {
      if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
      const body = await readJsonBody(req)
      if (!body || !body.targetId || !body.mac) return sendJson(res, 400, { ok: false, reason: 'bad-request' })
      if (body.targetId !== state.device.id) return sendJson(res, 403, { ok: false, reason: 'not-target' })
      if (mac(state.network.key, 'transfer:' + body.targetId) !== body.mac) return sendJson(res, 403, { ok: false, reason: 'bad-mac' })
      state.primaryId = state.device.id
      saveState(state)
      return sendJson(res, 200, { ok: true })
    }
    if (method === 'POST' && url.pathname === '/rp/v1/device/rename') {
      if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
      const body = await readJsonBody(req)
      if (!body || !body.targetId || !body.name || !body.mac) return sendJson(res, 400, { ok: false, reason: 'bad-request' })
      if (body.targetId !== state.device.id) return sendJson(res, 403, { ok: false, reason: 'not-target' })
      const name = String(body.name).trim().slice(0, 64)
      if (!name) return sendJson(res, 400, { ok: false, reason: 'empty-name' })
      if (mac(state.network.key, 'rename:' + body.targetId + ':' + name) !== body.mac) return sendJson(res, 403, { ok: false, reason: 'bad-mac' })
      state.device.name = name
      saveState(state)
      return sendJson(res, 200, { ok: true, name })
    }
    if (method === 'POST' && url.pathname === '/rp/v1/sync/seed-file') {
      if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
      const engine = env.engine
      if (!engine || !engine.ready || typeof engine.serveSeedFile !== 'function') return sendJson(res, 503, { ok: false, reason: 'engine-unavailable' })
      const body = await readJsonBody(req)
      return await engine.serveSeedFile(body, res)
    }
    if (method === 'POST' && url.pathname.startsWith('/rp/v1/sync/')) {
      if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
      const engine = env.engine
      if (!engine || !engine.ready) return sendJson(res, 503, { ok: false, reason: 'engine-unavailable' })
      const name = url.pathname.slice('/rp/v1/sync/'.length)
      const handler = engine.peerRoutes[name]
      if (!handler) return sendJson(res, 404, { ok: false, reason: 'not-found' })
      const body = await readJsonBody(req, 256 * 1024 * 1024)
      const result = await handler(body)
      return sendJson(res, result.ok === false ? 403 : 200, result)
    }
    if (method === 'POST' && url.pathname.startsWith('/rp/v1/files/')) {
      if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
      const engine = env.fileEngine
      if (!engine || !engine.ready) return sendJson(res, 503, { ok: false, reason: 'engine-unavailable' })
      const name = url.pathname.slice('/rp/v1/files/'.length)
      const handler = engine.peerRoutes[name]
      if (!handler) return sendJson(res, 404, { ok: false, reason: 'not-found' })
      const body = await readJsonBody(req, 256 * 1024 * 1024)
      body.__fromIp = req.socket && req.socket.remoteAddress
      const result = await handler(body)
      return sendJson(res, result.ok === false ? 403 : 200, result)
    }
    if (method === 'POST' && url.pathname.startsWith('/rp/v1/attachments/')) {
      if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
      const engine = env.attachmentEngine
      if (!engine || !engine.ready) return sendJson(res, 503, { ok: false, reason: 'engine-unavailable' })
      const name = url.pathname.slice('/rp/v1/attachments/'.length)
      const handler = engine.peerRoutes[name]
      if (!handler) return sendJson(res, 404, { ok: false, reason: 'not-found' })
      const body = await readJsonBody(req, 256 * 1024 * 1024)
      const result = await handler(body)
      return sendJson(res, result.ok === false ? 403 : 200, result)
    }
    if (method === 'POST' && url.pathname.startsWith('/rp/v1/plugins/')) {
      if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
      const engine = env.pluginEngine
      if (!engine || !engine.ready) return sendJson(res, 503, { ok: false, reason: 'engine-unavailable' })
      const name = url.pathname.slice('/rp/v1/plugins/'.length)
      const handler = engine.peerRoutes[name]
      if (!handler) return sendJson(res, 404, { ok: false, reason: 'not-found' })
      const body = await readJsonBody(req, 256 * 1024 * 1024)
      const result = await handler(body)
      return sendJson(res, result.ok === false ? 403 : 200, result)
    }
    if (method === 'POST' && url.pathname.startsWith('/rp/v1/lock/')) {
      if (!state.network) return sendJson(res, 403, { ok: false, reason: 'not-paired' })
      const engine = env.lockEngine
      if (!engine) return sendJson(res, 503, { ok: false, reason: 'engine-unavailable' })
      const name = url.pathname.slice('/rp/v1/lock/'.length)
      const handler = engine.peerRoutes[name]
      if (!handler) return sendJson(res, 404, { ok: false, reason: 'not-found' })
      const body = await readJsonBody(req, 65536)
      const result = await handler(body)
      return sendJson(res, result.ok === false ? 403 : 200, result)
    }
    sendJson(res, 404, { ok: false, reason: 'not-found' })
  } catch (error) {
    sendJson(res, 400, { ok: false, reason: String((error && error.message) || error) })
  }
}

function bindPeerServer(state, env) {
  const server = createServer((req, res) => { handlePeerRequest(state, env, req, res) })
  const tryPort = (port) => {
    if (port > BASE_PORT + 20) return
    server.once('error', () => { if (env.server !== server) tryPort(port + 1) })
    server.listen(port, env.tailscaleIp, () => {
      env.port = port
      env.server = server
      env.log(`同步服务已监听 http://${env.tailscaleIp}:${port}`)
      // 预打包：把可下载的包先放进内存，之后哪怕插件自己被卸载（面板从本机 URL 安装时
      // pnpm 会先删旧包再拉包），/rp/v1/bundle.tgz 仍然能正常工作。
      try { bundleTarball() } catch { /* ignore */ }
    })
  }
  tryPort(BASE_PORT)
}

function bindPublicServer(env) {
  // 公开下载服务：仅监听 127.0.0.1，只对外提供插件包，供 Tailscale Funnel 反代。
  // 不暴露 peer API/同步路由，也不监听局域网/公网地址。
  const server = createServer((req, res) => {
    try {
      const url = new URL(req.url, 'http://public')
      if ((req.method === 'GET' || req.method === 'HEAD') && url.pathname === '/rp/v1/bundle.tgz') {
        const buffer = bundleTarball()
        res.writeHead(200, {
          'content-type': 'application/gzip',
          'content-length': buffer.length,
          'cache-control': 'no-cache',
          'content-disposition': 'attachment; filename="remote-plus.tgz"',
        })
        return res.end(req.method === 'HEAD' ? undefined : buffer)
      }
      res.writeHead(404, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ ok: false, reason: 'not-found' }))
    } catch (error) {
      res.writeHead(500, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ ok: false, reason: String((error && error.message) || error) }))
    }
  })
  const tryPort = (port) => {
    if (port > PUBLIC_PORT + 10) return
    server.once('error', () => { if (env.publicServer !== server) tryPort(port + 1) })
    server.listen(port, '127.0.0.1', () => {
      env.publicPort = port
      env.publicServer = server
      env.log(`插件包下载服务已监听 http://127.0.0.1:${port}/rp/v1/bundle.tgz（供 Funnel 反代）`)
    })
  }
  tryPort(PUBLIC_PORT)
}

function refreshTailscale(state, env) {
  const ip = localTailscaleIpv4s()[0] || null
  if (ip !== env.tailscaleIp) {
    env.tailscaleIp = ip
    if (env.server) { env.server.close(); env.server = null; env.port = 0 }
    if (ip) bindPeerServer(state, env)
  }
  tailscaleStatus().then((status) => { if (status) env.self = status.Self || null })
  tailscaleFunnelStatus().then((output) => {
    env.funnelReady = !!output && /Funnel on/i.test(output) &&
      (env.publicPort ? output.includes(`proxy http://127.0.0.1:${env.publicPort}`) : false)
  })
}

function versionParts(version) {
  return String(version || '').split(/[.+-]/).map((part) => parseInt(part, 10)).filter((n) => Number.isFinite(n))
}

function isNewerVersion(candidate, current) {
  const left = versionParts(candidate)
  const right = versionParts(current)
  if (!left.length) return false
  for (let i = 0; i < Math.max(left.length, right.length); i++) {
    const a = left[i] || 0
    const b = right[i] || 0
    if (a > b) return true
    if (a < b) return false
  }
  return false
}

/** 从邻居下载插件包到内存（上限 16MB，避免被打爆）。 */
function downloadBundle(ip, port, timeoutMs) {
  return new Promise((resolve) => {
    const req = httpRequest({ host: ip, port, path: '/rp/v1/bundle.tgz', method: 'GET', timeout: timeoutMs }, (res) => {
      if (res.statusCode !== 200) { res.resume(); resolve(null); return }
      const chunks = []
      let size = 0
      res.on('data', (chunk) => {
        size += chunk.length
        if (size > 16 * 1024 * 1024) { req.destroy(); resolve(null); return }
        chunks.push(chunk)
      })
      res.on('end', () => resolve(Buffer.concat(chunks)))
      res.on('error', () => resolve(null))
    })
    req.on('timeout', () => { req.destroy(); resolve(null) })
    req.on('error', () => resolve(null))
    req.end()
  })
}

/** 自动更新：邻居装的是更新的 Remote Plus 时，自己去下一份并安装，
 * 让三台机器不需要人工逐个升级。半小时内最多尝试一次，失败只记日志。 */
async function maybeSelfUpdate(ip, remoteVersion, env) {
  if (!remoteVersion || !isNewerVersion(remoteVersion, PLUGIN_VERSION)) return
  if (!env.pluginManager) return
  if (env.selfUpdateBusy) return
  if (Date.now() - (env.selfUpdateAt || 0) < 1800000) return
  env.selfUpdateBusy = true
  try {
    const buffer = await downloadBundle(ip, env.port, 120000)
    if (!buffer || buffer.length < 2048) { env.selfUpdateAt = Date.now(); return }
    const version = tarballVersion(buffer)
    if (!version || !isNewerVersion(version, PLUGIN_VERSION)) {
      env.log(`Remote Plus 自动更新跳过：${ip} 的包版本 ${version || '(unreadable)'} 不比本机 ${PLUGIN_VERSION} 新`)
      env.selfUpdateAt = Date.now()
      return
    }
    const dir = join(homedir(), '.dsh', 'remote-plus', 'updates')
    mkdirSync(dir, { recursive: true })
    const file = join(dir, `remote-plus-${version}.tgz`)
    writeFileSync(file, buffer)
    const result = await env.pluginManager.installBundle(file, { enabled: true })
    if (result && result.application === 'failed') {
      env.pluginEngine?.clearRestartPending?.()
      env.log(`Remote Plus 自动更新失败：${(result.error && (result.error.code || result.error.message)) || 'unknown'}`)
    } else if (result && result.application === 'applied') {
      env.pluginEngine?.clearRestartPending?.()
      env.log(`Remote Plus 已自动更新到 ${version}（来源 ${ip}），无需手动升级`)
    } else {
      // 装到磁盘但没热应用：本插件是 host 插件，要等 DSH 重启才真正生效
      env.pluginEngine?.noteRestartPending?.(version, result && result.application)
      env.log(`Remote Plus 已下载 ${version}（来源 ${ip}），重启 DSH 后生效`)
    }
  } catch (error) {
    env.log('Remote Plus 自动更新异常：' + String(error && error.message || error).slice(0, 200))
  } finally {
    env.selfUpdateAt = Date.now()
    env.selfUpdateBusy = false
  }
}

async function presenceTick(state, env) {
  const targets = Object.values(state.peers)
    .map((p) => ({ id: p.id, ip: p.ip }))
    .filter((p) => p.ip && isTailscaleIp(p.ip))
  await Promise.all(targets.map(async (t) => {
    const result = await requestJson({ ip: t.ip, port: env.port, path: HELLO_PATH, timeoutMs: 2500 })
      if (result && result.json && result.json.v === PROTOCOL_VERSION) {
        const wasOnline = env.onlinePeers.has(t.id)
        env.onlinePeers.add(t.id)
        env.presence.set(t.id, { ip: t.ip, at: Date.now() })
        if (result.json.roster) {
          if (t.id === state.primaryId) replaceRoster(state, result.json.roster)
          else if (!state.primaryId) mergeRoster(state, result.json.roster)
        }
        // 无本地控制文件时，跟随对端广播的阶段（主控端单点控制）
        if (!env.hasOwnControlFile && result.json.stage && typeof result.json.stage.mode === 'string') {
          const s = result.json.stage
          const remoteHome = typeof result.json.home === 'string' ? result.json.home : null
          env.stage = {
            mode: s.mode,
            workspace: (s.mode === 'sessions' || s.mode === 'files') && typeof s.workspace === 'string'
              ? localizeRemotePath(s.workspace, remoteHome) : null,
            source: 'peer', from: t.id, at: Date.now(),
          }
        }
        if (!wasOnline && typeof env.onPeerOnline === 'function') {
          try { env.onPeerOnline(t.id) } catch { /* ignore */ }
        }
        if (result.json.version) {
          // 邻居版本更新时自动升级，避免每台机器都要人手动装一次。
          maybeSelfUpdate(t.ip, result.json.version, env).catch(() => {})
        }
      } else {
        env.onlinePeers.delete(t.id)
      }
    }))
}

async function discoverTick(state, env) {
  const status = await tailscaleStatus()
  if (!status || !status.Peer) return
  const peers = Object.entries(status.Peer)
    .map(([, value]) => ({
      ip: value && value.TailscaleIPs && value.TailscaleIPs[0],
      online: !!(value && value.Online),
      host: (value && value.HostName) || '',
    }))
    .filter((p) => p.ip && isTailscaleIp(p.ip) && p.ip !== env.tailscaleIp)
  env.tailscalePeers = peers
  const candidates = peers.filter((p) => p.online).slice(0, 40)
  await Promise.all(candidates.map(async (p) => {
    const result = await requestJson({ ip: p.ip, port: env.port, path: HELLO_PATH, timeoutMs: 2000 })
    if (result && result.json && result.json.v === PROTOCOL_VERSION && result.json.roster) {
      if (state.network && result.json.networkId === state.network.id && result.json.id === state.primaryId) {
        replaceRoster(state, result.json.roster)
      }
    }
  }))
}

async function joinNetwork(state, env, code) {
  if (state.network && state.network.key === code) return { ok: false, reason: 'already-in-this-network' }
  if (!env.tailscaleIp) return { ok: false, reason: 'tailscale-not-connected' }
  const expectedId = networkIdOf(code)
  const candidates = env.tailscalePeers.filter((p) => p.online && p.ip).slice(0, 40)
  const results = await Promise.all(candidates.map(async (p) => {
    const hello = await requestJson({ ip: p.ip, port: env.port, path: HELLO_PATH, timeoutMs: 2000 })
    return { ip: p.ip, hello: hello && hello.json }
  }))
  const matched = results.filter((r) => r.hello && r.hello.v === PROTOCOL_VERSION && r.hello.networkId === expectedId)
  if (!matched.length) return { ok: false, reason: 'no-network-found' }
  const primary = matched.find((m) => m.hello.id === m.hello.primaryId) || matched[0]
  const joinResult = await requestJson({
    ip: primary.ip, port: env.port, path: '/rp/v1/join', method: 'POST', timeoutMs: 5000,
    body: { id: state.device.id, name: state.device.name, ip: env.tailscaleIp, pub: state.device.pub, code },
  })
  if (!joinResult || !joinResult.json) return { ok: false, reason: 'join-failed' }
  if (joinResult.json.ok !== true) return { ok: false, reason: joinResult.json.reason || 'join-refused' }
  if (joinResult.json.already) return adoptNetwork(state, expectedId, code, joinResult.json)
  const deadline = Date.now() + 90000
  while (Date.now() < deadline) {
    await sleep(3000)
    const statusResult = await requestJson({
      ip: primary.ip, port: env.port,
      path: '/rp/v1/pair-status?id=' + encodeURIComponent(state.device.id), timeoutMs: 3000,
    })
    if (statusResult && statusResult.json) {
      if (statusResult.json.status === 'granted') return adoptNetwork(state, expectedId, code, statusResult.json)
      if (statusResult.json.status === 'denied') return { ok: false, reason: 'denied-by-primary' }
    }
  }
  return { ok: false, reason: 'approval-timeout' }
}

function adoptNetwork(state, expectedId, code, payload) {
  state.network = { id: expectedId, key: code }
  state.primaryId = payload.primaryId || state.device.id
  state.peers = {}
  for (const entry of payload.roster || []) {
    if (entry && entry.id && entry.id !== state.device.id) {
      state.peers[entry.id] = { id: entry.id, name: entry.name || entry.id, ip: entry.ip || '', joinedAt: entry.joinedAt || 0, pub: '' }
    }
  }
  if (payload.responder && payload.responder.id && payload.responder.id !== state.device.id) {
    state.peers[payload.responder.id] = {
      id: payload.responder.id, name: payload.responder.name,
      ip: payload.responder.ip || '', joinedAt: payload.responder.joinedAt || 0, pub: '',
    }
  }
  state.joinedAt = Date.now()
  state.pending = {}
  state.denied = {}
  saveState(state)
  return { ok: true }
}

function publicView(state, env) {
  const selfIsPrimary = state.network !== null && state.device.id === state.primaryId
  const primaryOnline = state.primaryId ? env.onlinePeers.has(state.primaryId) : false
  const canGovern = state.network !== null && (selfIsPrimary || !primaryOnline)
  const devices = [{
    id: state.device.id, name: state.device.name, isSelf: true, isPrimary: selfIsPrimary,
    online: true, joinedAt: state.joinedAt || 0, label: selfIsPrimary ? '主设备' : '本机',
  }]
  const sorted = Object.values(state.peers).sort((a, b) => (a.joinedAt || 0) - (b.joinedAt || 0))
  sorted.forEach((p, index) => {
    devices.push({
      id: p.id, name: p.name, isSelf: false, isPrimary: state.primaryId === p.id,
      online: env.onlinePeers.has(p.id), joinedAt: p.joinedAt || 0,
      label: state.primaryId === p.id ? '主设备' : `第 ${index + 2} 优先`,
    })
  })
  return {
    paired: state.network !== null,
    canGovern,
    devices,
    pending: Object.values(state.pending).map((p) => ({ id: p.id, name: p.name, ip: p.ip, ts: p.ts })),
    network: state.network ? { id: state.network.id, code: state.network.key, link: `rpnet://${state.network.key}` } : null,
    installLink: env.tailscaleIp && env.port ? `http://${env.tailscaleIp}:${env.port}/rp/v1/bundle.tgz` : null,
    publicInstallLink: (() => {
      if (!env.funnelReady || !env.publicPort || !env.self || !env.self.DNSName) return null
      const dnsName = String(env.self.DNSName).replace(/\.$/, '')
      return dnsName ? `https://${dnsName}/rp/v1/bundle.tgz` : null
    })(),
    tailscale: {
      connected: !!env.tailscaleIp,
      ip: env.tailscaleIp,
      devices: (env.tailscalePeers || []).slice(0, 20),
      installed: env.tailscaleInstalled === null ? null : !!env.tailscaleInstalled,
      install: env.tailscaleInstall || null,
    },
    sync: {
      ...(env.engine ? env.engine.localSyncView() : { status: '同步引擎未启动', ready: false, sessionCount: 0, eventCount: 0, activity: [] }),
      fileSync: env.fileEngine ? env.fileEngine.localView() : { ready: false, workspaces: [], syncedFiles: 0 },
      pluginSync: env.pluginEngine ? env.pluginEngine.localView() : { ready: false, issues: [] },
      lock: env.lockEngine ? env.lockEngine.localView() : { holder: null, holderName: null, myPending: false, myHolding: false },
      stage: env.stage,
    },
    port: env.port,
  }
}

function canGovern(state, env) {
  if (!state.network) return false
  if (state.device.id === state.primaryId) return true
  return !env.onlinePeers.has(state.primaryId)
}

function registerLocalApi(ctx, state, env) {
  const web = ctx.get('webServer')
  if (!web) return () => {}
  // 热重载/重复挂载防护：另一实例仍持有路由时等待并重试，直到取得所有权。
  const owned = []
  const pending = []
  let retryTimer = null
  let disposed = false
  const ownerRoute = (path, handler) => {
    pending.push({
      path,
      handler: (req, res, peer) => {
        if (!(peer && peer.principal && peer.principal.kind === 'owner')) {
          return sendJson(res, 403, { ok: false, reason: 'owner-only' })
        }
        handler(req, res)
      },
    })
  }

  ownerRoute('/rp/api/state', (req, res) => {
    if ((req.method || 'GET') !== 'POST') return sendJson(res, 405, { ok: false, reason: 'post-only' })
    sendJson(res, 200, { ok: true, state: publicView(state, env) })
  })

  ownerRoute('/rp/api/join', async (req, res) => {
    if ((req.method || 'GET') !== 'POST') return sendJson(res, 405, { ok: false, reason: 'post-only' })
    const body = await readJsonBody(req).catch(() => ({}))
    if (typeof body.code !== 'string' || !/^[A-Za-z0-9_-]{40,64}$/.test(body.code)) {
      return sendJson(res, 400, { ok: false, reason: 'bad-code-format' })
    }
    sendJson(res, 200, await joinNetwork(state, env, body.code))
  })

  ownerRoute('/rp/api/approve', async (req, res) => {
    if ((req.method || 'GET') !== 'POST') return sendJson(res, 405, { ok: false, reason: 'post-only' })
    if (!canGovern(state, env)) return sendJson(res, 403, { ok: false, reason: 'no-govern' })
    const body = await readJsonBody(req).catch(() => ({}))
    const entry = state.pending[body.id]
    if (!entry) return sendJson(res, 404, { ok: false, reason: 'no-such-pending' })
    if (body.approve) {
      state.peers[entry.id] = { id: entry.id, name: entry.name, ip: entry.ip, pub: entry.pub, joinedAt: Date.now() }
    } else {
      state.denied[entry.id] = Date.now()
    }
    delete state.pending[entry.id]
    saveState(state)
    sendJson(res, 200, { ok: true })
  })

  ownerRoute('/rp/api/kick', async (req, res) => {
    if ((req.method || 'GET') !== 'POST') return sendJson(res, 405, { ok: false, reason: 'post-only' })
    if (!canGovern(state, env)) return sendJson(res, 403, { ok: false, reason: 'no-govern' })
    const body = await readJsonBody(req).catch(() => ({}))
    const peer = state.peers[body.id]
    if (!peer) return sendJson(res, 404, { ok: false, reason: 'not-found' })
    if (peer.ip && isTailscaleIp(peer.ip)) {
      await requestJson({
        ip: peer.ip, port: env.port, path: '/rp/v1/kick', method: 'POST', timeoutMs: 5000,
        body: { peerId: peer.id, mac: mac(state.network.key, 'kick:' + peer.id) },
      })
    }
    state.kicked[peer.id] = Date.now()
    delete state.peers[peer.id]
    saveState(state)
    sendJson(res, 200, { ok: true })
  })

  ownerRoute('/rp/api/repair-session', (req, res) => {
    if ((req.method || 'GET') !== 'POST') return sendJson(res, 405, { ok: false, reason: 'post-only' })
    if (!env.engine || typeof env.engine.repairStoredLog !== 'function') {
      return sendJson(res, 503, { ok: false, reason: 'engine-unavailable' })
    }
    readJsonBody(req).then((body) => {
      const sessionId = body && typeof body.sessionId === 'string' ? body.sessionId : ''
      if (!sessionId) return sendJson(res, 400, { ok: false, reason: 'bad-request' })
      const result = env.engine.repairStoredLog(sessionId)
      sendJson(res, result && result.ok ? 200 : 409, result || { ok: false, reason: 'failed' })
    }).catch(() => sendJson(res, 400, { ok: false, reason: 'bad-request' }))
  })

  ownerRoute('/rp/api/transfer', async (req, res) => {
    if ((req.method || 'GET') !== 'POST') return sendJson(res, 405, { ok: false, reason: 'post-only' })
    if (!canGovern(state, env)) return sendJson(res, 403, { ok: false, reason: 'no-govern' })
    const body = await readJsonBody(req).catch(() => ({}))
    const peer = state.peers[body.id]
    if (!peer) return sendJson(res, 404, { ok: false, reason: 'not-found' })
    if (peer.ip && isTailscaleIp(peer.ip)) {
      const result = await requestJson({
        ip: peer.ip, port: env.port, path: '/rp/v1/transfer', method: 'POST', timeoutMs: 5000,
        body: { targetId: peer.id, mac: mac(state.network.key, 'transfer:' + peer.id) },
      })
      if (!result || !result.json || result.json.ok !== true) {
        return sendJson(res, 502, { ok: false, reason: 'transfer-failed' })
      }
    }
    state.primaryId = peer.id
    saveState(state)
    sendJson(res, 200, { ok: true })
  })

  ownerRoute('/rp/api/rename', async (req, res) => {
    if ((req.method || 'GET') !== 'POST') return sendJson(res, 405, { ok: false, reason: 'post-only' })
    const body = await readJsonBody(req).catch(() => ({}))
    if (typeof body.name === 'string' && body.name.trim()) {
      state.device.name = body.name.trim().slice(0, 64)
      saveState(state)
    }
    sendJson(res, 200, { ok: true })
  })

  ownerRoute('/rp/api/rename-device', async (req, res) => {
    if ((req.method || 'GET') !== 'POST') return sendJson(res, 405, { ok: false, reason: 'post-only' })
    const body = await readJsonBody(req).catch(() => ({}))
    const name = typeof body.name === 'string' ? body.name.trim().slice(0, 64) : ''
    if (!name) return sendJson(res, 400, { ok: false, reason: 'empty-name' })
    if (body.id === state.device.id || !body.id) {
      state.device.name = name
      saveState(state)
      return sendJson(res, 200, { ok: true, name })
    }
    if (!canGovern(state, env)) return sendJson(res, 403, { ok: false, reason: 'no-govern' })
    const peer = state.peers[body.id]
    if (!peer) return sendJson(res, 404, { ok: false, reason: 'not-found' })
    const targetName = name
    if (peer.ip && isTailscaleIp(peer.ip)) {
      const result = await requestJson({
        ip: peer.ip, port: env.port, path: '/rp/v1/device/rename', method: 'POST', timeoutMs: 5000,
        body: { targetId: peer.id, name: targetName, mac: mac(state.network.key, 'rename:' + peer.id + ':' + targetName) },
      })
      if (!result || !result.json || result.json.ok !== true) {
        return sendJson(res, 502, { ok: false, reason: 'rename-failed' })
      }
    }
    peer.name = targetName
    saveState(state)
    sendJson(res, 200, { ok: true, name: targetName })
  })

  ownerRoute('/rp/api/qr', (req, res) => {
    if ((req.method || 'GET') !== 'POST') return sendJson(res, 405, { ok: false, reason: 'post-only' })
    if (!state.network) return sendJson(res, 400, { ok: false, reason: 'not-paired' })
    try {
      const obj = qrImage.svgObject(state.network.link, { ec_level: 'M', margin: 2 })
      const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${obj.size} ${obj.size}"><path d="${obj.path}"/></svg>`
      sendJson(res, 200, { ok: true, svg, link: state.network.link, size: obj.size })
    } catch (error) {
      sendJson(res, 500, { ok: false, reason: String((error && error.message) || error) })
    }
  })

  const ensure = () => {
    if (disposed) return
    const currentWeb = ctx.get('webServer')
    if (!currentWeb) {
      // 冷启动时 webServer 可能尚未就绪：等待并重试
      if (!retryTimer) retryTimer = setInterval(ensure, 3000)
      return
    }
    for (let i = pending.length - 1; i >= 0; i--) {
      const { path, handler } = pending[i]
      try {
        owned.push(currentWeb.register({ kind: 'exact', path, auth: 'required', handler }))
        pending.splice(i, 1)
      } catch (error) {
        env.log('本地面板路由等待所有权：', path, String(error && error.message || error))
      }
    }
    if (pending.length && !retryTimer) retryTimer = setInterval(ensure, 5000)
    if (!pending.length && retryTimer) { clearInterval(retryTimer); retryTimer = null }
  }
  ensure()

  return () => {
    disposed = true
    if (retryTimer) clearInterval(retryTimer)
    for (const d of owned) { try { d() } catch { /* ignore */ } }
    owned.length = 0
  }
}

export function apply(ctx) {
  // 毒药注册表：插件热更新/重复启用会重新执行 apply 并 spawn 新实例，而旧实例的 dispose
  // 往往不会被宿主调用，导致旧 server 占住低端口、多实例内存状态各跑各的同步引擎。
  // 每个新实例启动时先把已注册的旧实例"毒死"（置 disposed、清定时器、关 server、dispose 引擎）。
  const instances = (globalThis.__remotePlusInstances ||= [])
  for (const inst of [...instances]) { try { inst.poison() } catch { /* ignore */ } }
  instances.length = 0

  const env = {
    port: 0, server: null, tailscaleIp: null, tailscalePeers: [],
    publicPort: 0, publicServer: null, funnelReady: false,
    onlinePeers: new Set(), presence: new Map(), self: null,
    log: (...args) => console.log('[remote-plus]', ...args),
    requestJson,
    saveState,
    engine: null, fileEngine: null, pluginEngine: null, lockEngine: null, attachmentEngine: null,
    stage: { mode: 'off', workspace: null, source: 'default', at: 0 },
    hasOwnControlFile: false,
    tailscaleInstalled: null, tailscaleInstall: null,
  }
  const state = ensureIdentity(loadState())
  saveState(state)
  env.tailscaleInstall = state.tailscaleInstall || null
  env.macOf = (message) => (state.network ? mac(state.network.key, message) : null)

  // ---- v0.5.8 分阶段同步控制：$DSH_HOME/remote-plus/sync-stage.json ----
  const stageFile = join(process.env.DSH_HOME || join(homedir(), '.dsh'), 'remote-plus', 'sync-stage.json')
  const STAGE_MODES = new Set(['off', 'workspaces', 'sessions', 'files', 'plugins', 'full'])
  let lastStageHash = ''
  const stageTick = () => {
    let own = false
    let next = { mode: 'off', workspace: null, source: 'removed', at: Date.now() }
    try {
      const parsed = JSON.parse(readFileSync(stageFile, 'utf8'))
      if (parsed && STAGE_MODES.has(parsed.mode)) {
        own = true
        const workspace = (parsed.mode === 'sessions' || parsed.mode === 'files') && typeof parsed.workspace === 'string'
          ? parsed.workspace
          : null
        next = { mode: parsed.mode, workspace, source: 'control', at: parsed.at || Date.now() }
      }
    } catch { /* 无控制文件或格式错误：默认 off */ }
    env.hasOwnControlFile = own
    if (!own) {
      // 无本地控制文件：不再覆盖跟随对端得到的阶段（presenceTick 每 5s 会重新跟随），
      // 仅在"此前是本地控制文件驱动、现在文件被移除/失效"时才回退 off。
      if (env.stage.source === 'control') env.stage = next
      return
    }
    const hash = sha256(JSON.stringify(next))
    if (hash !== lastStageHash) {
      lastStageHash = hash
      env.stage = next
      env.log('同步阶段切换：', JSON.stringify({ mode: next.mode, workspace: next.workspace }))
    }
  }
  stageTick()

  // 第一层：Tailscale 组网与在线探测，不依赖 DSH 服务，立即启动
  const timers = [
    setInterval(() => { presenceTick(state, env) }, 3000),
    setInterval(() => { discoverTick(state, env) }, 30000),
    setInterval(() => { refreshTailscale(state, env) }, 10000),
    setInterval(stageTick, 3000),
  ]
  bindPublicServer(env)
  refreshTailscale(state, env)
  presenceTick(state, env)
  discoverTick(state, env)
  env.attachmentEngine = createAttachmentSyncEngine(ctx, state, env)
  env.attachmentEngine.start()

  // 第二层：依赖 DSH 服务（sessions/sessionData/sessionPersistence/webServer 等）。
  // 冷启动时这些服务可能在本插件之后才激活，因此轮询等待，就绪后一次性初始化。
  let disposed = false
  let apiDispose = () => {}

  // ---- v0.5.40 Tailscale 自动安装：每次启动先检测，已安装绝不重复安装 ----
  let tailscaleInstallAttempted = false
  const updateTailscaleInstall = (next) => {
    env.tailscaleInstall = next
    state.tailscaleInstall = next
    try { saveState(state) } catch { /* ignore */ }
  }
  const refreshTailscaleInstalled = async (autoInstall) => {
    if (disposed) return
    let detected = { installed: false, path: null }
    try { detected = await detectTailscale() } catch { /* ignore */ }
    if (disposed) return
    env.tailscaleInstalled = detected.installed
    if (detected.installed) {
      if (!env.tailscaleInstall || env.tailscaleInstall.status !== 'installed') {
        updateTailscaleInstall({ status: 'installed', at: Date.now(), ...(detected.path ? { path: detected.path } : {}) })
      }
      refreshTailscale(state, env)
      return
    }
    if (env.tailscaleInstall && env.tailscaleInstall.status === 'installed') {
      updateTailscaleInstall({ status: 'missing', at: Date.now() })
    }
    if (!autoInstall || tailscaleInstallAttempted) return
    tailscaleInstallAttempted = true
    updateTailscaleInstall({ status: 'installing', at: Date.now() })
    env.log('未检测到 Tailscale，开始自动安装…')
    try {
      const result = await installTailscale({ log: (...args) => env.log('[tailscale-auto]', ...args) })
      if (disposed) return
      if (result.ok) {
        updateTailscaleInstall({ status: 'installed', at: Date.now(), method: result.method || 'auto', path: result.path || null })
        env.log('Tailscale 自动安装完成：', result.method || 'auto')
        refreshTailscale(state, env)
      } else {
        updateTailscaleInstall({ status: 'failed', at: Date.now(), error: String(result.error || 'install-failed').slice(0, 400) })
        env.log('Tailscale 自动安装失败：', result.error || 'install-failed')
      }
    } catch (error) {
      updateTailscaleInstall({ status: 'failed', at: Date.now(), error: String(error && error.message || error).slice(0, 400) })
      env.log('Tailscale 自动安装异常：', String(error && error.message || error))
    }
  }
  refreshTailscaleInstalled(true).catch(() => {})
  timers.push(setInterval(() => { refreshTailscaleInstalled(false).catch(() => {}) }, 60000))

  const initOnce = () => {
    if (disposed) return
    const hasCore = !!(ctx.get('sessions') && ctx.get('sessionData') && ctx.get('sessionPersistence') && ctx.get('webServer'))
    if (!hasCore) return
    if (!env.engine) {
      env.engine = createSyncEngine(ctx, state, env)
      env.lockEngine = createLockEngine(ctx, state, env)
      // 一次性自检：验证“远端事件 → 本地会话”导入链路（验证后归档）
      if (env.engine.ready && !state.selfTestDone) {
        ;(async () => {
          const sid = 'rpselftest-' + state.device.id
          const now = Date.now()
          const header = {
            version: 4,
            id: sid,
            createdAt: now,
            cwd: process.cwd(),
            isSeeded: false,
            delegationDepth: 0,
            agentPreset: 'standard',
          }
          const events = [
            { device: 'selftest', seq: 0, type: 'turn/start', time: now, data: { turn: 1 } },
            { device: 'selftest', seq: 1, type: 'step/start', time: now, data: { turn: 1, step: 1 } },
            { device: 'selftest', seq: 2, type: 'user/message', time: now, surfaceOp: 'append', data: { id: randomUUID(), role: 'user', content: [{ type: 'text', text: 'Remote Plus 自检消息' }], source: { kind: 'user' } } },
            { device: 'selftest', seq: 3, type: 'assistant/message', time: now, surfaceOp: 'append', data: { turn: 1, step: 1, message: { id: randomUUID(), role: 'assistant', content: [{ type: 'text', text: '自检回复' }], source: { kind: 'model', provider: 'selftest', model: 'selftest' } }, stream: [] } },
            { device: 'selftest', seq: 4, type: 'step/end', time: now, data: { turn: 1, step: 1 } },
            { device: 'selftest', seq: 5, type: 'turn/end', time: now, data: { turn: 1, reason: { kind: 'completed' } } },
          ]
          try {
            const result = await env.engine.applyRemote(sid, header, events)
            state.selfTestDone = { ok: !!result.ok, applied: result.applied || 0, at: Date.now(), error: result.reason || null }
            const registry = ctx.get('workspaceRegistry')
            if (registry && result.ok) {
              try { await registry.archiveSession(sid) } catch { /* ignore */ }
            }
          } catch (error) {
            state.selfTestDone = { ok: false, applied: 0, at: Date.now(), error: String(error && error.message || error) }
          }
          saveState(state)
          env.log('自检结果：', JSON.stringify(state.selfTestDone))
        })()
      }
    }
    const hasRest = !!(ctx.get('workspaceRegistry') && ctx.get('pluginManager') && ctx.get('configEditor'))
    if (hasRest && !env.fileEngine) {
      // 供自动更新使用：插件管理器能在本机热装新版本，无需用户手动操作。
      env.pluginManager = ctx.get('pluginManager')
      env.fileEngine = createFileSyncEngine(ctx, state, env)
      env.pluginEngine = createPluginSyncEngine(ctx, state, env)
      // 文件镜像自检（一次性）
      if (env.fileEngine.ready && !state.fileSelfTestDone) {
        ;(async () => {
          try {
            const result = await env.fileEngine.selfTest()
            state.fileSelfTestDone = { ok: result.ok, at: Date.now(), error: result.reason || null }
          } catch (error) {
            state.fileSelfTestDone = { ok: false, at: Date.now(), error: String(error && error.message || error) }
          }
          saveState(state)
          env.log('文件自检结果：', JSON.stringify(state.fileSelfTestDone))
        })()
      }
      env.fileEngine.start()
      env.pluginEngine.start()
    }
    if (!apiDisposeInited) {
      apiDisposeInited = true
      apiDispose = registerLocalApi(ctx, state, env)
      env.log(`Remote Plus 初始化完成 · 设备 ${state.device.id}`)
    }
  }
  let apiDisposeInited = false
  initOnce()
  const initTimer = setInterval(initOnce, 2000)

  let self
  const poison = () => {
    if (disposed) return
    disposed = true
    clearInterval(initTimer)
    for (const timer of timers) clearInterval(timer)
    try { if (env.server) env.server.close() } catch { /* ignore */ }
    try { if (env.publicServer) env.publicServer.close() } catch { /* ignore */ }
    try { if (env.engine) env.engine.dispose() } catch { /* ignore */ }
    try { if (env.fileEngine) env.fileEngine.dispose() } catch { /* ignore */ }
    try { if (env.pluginEngine) env.pluginEngine.dispose() } catch { /* ignore */ }
    try { if (env.lockEngine) env.lockEngine.dispose() } catch { /* ignore */ }
    try { if (env.attachmentEngine) env.attachmentEngine.dispose() } catch { /* ignore */ }
    try { apiDispose() } catch { /* ignore */ }
    if (self) {
      const at = instances.indexOf(self)
      if (at >= 0) instances.splice(at, 1)
    }
  }
  self = { poison }
  instances.push(self)
  return poison
}
