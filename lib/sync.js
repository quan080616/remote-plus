/**
 * Remote Plus session sync engine.
 *
 * The local DSH session log is the single source of truth. No side ledger is
 * consulted when computing what to send/receive. A session is synced by
 * comparing the two logs by index (hash of each event) and extending the
 * shorter log with the other side's suffix. Only the exact common prefix can
 * be extended; a real divergence is preserved as a quarantine conflict file
 * and never overwritten.
 *
 * Changes are pushed immediately using a small notify message; peers then
 * pull the canonical suffix from the sender. A periodic pass catches up after
 * disconnects. All incoming batches are validated with DSH's own v4 format
 * validator before they are appended, and appended atomically.
 */
import { createHash } from 'node:crypto'
import { cpSync, createReadStream, createWriteStream, existsSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { writeFile as writeFileAsync } from 'node:fs/promises'
import { request as httpRequest } from 'node:http'
import { dirname, join } from 'node:path'
import { StringDecoder } from 'node:string_decoder'
import { pipeline } from 'node:stream/promises'
import { constants as zstdConstants, createZstdDecompress, zstdCompressSync, zstdDecompressSync } from 'node:zlib'
import { homedir } from 'node:os'
import { pathToFileURL } from 'node:url'
import { localizeHeader, localizeRemotePath, pathKey } from './paths.js'

const SURFACE_TYPES = new Set([
  'system/message',
  'developer/message',
  'assistant/message',
  'tool/result',
  'user/message',
])

const RECONNECT_MS = 5000
// 退避宁可短：同步是"连上就该追上"的事，压太久只会让用户看到"明明连上了
// 还差一截"。出错重试要便宜（幂等 + manifest 早退），所以统一压到 1 分钟级。
const BACKOFF_MS = 60 * 1000
const CONFLICT_BACKOFF_MS = 20 * 1000
const DESYNC_BACKOFF_MS = 60 * 1000
// 重置 = 把一条会话的本地副本整个挪走。只有当它确实"凉"了才允许：
// 日志 30 分钟内被写过，说明用户可能马上回来（2026-12-16 就是把刚用过的
// 会话挪走、DSH 按空目录重建、历史全丢）。
const RESET_GUARD_MIN_AGE_MS = 30 * 60 * 1000
// "主设备优先"是用户明确选定的收敛规则：本地明知道自己那一支要被对端覆盖，
// 不需要等满 30 分钟，只要 20 秒没人再写就动手。
const PRIMARY_WINS_MIN_AGE_MS = 20 * 1000
// 主设备优先、但本机这条会话正开着时，插件改不动它的日志；这种状态下别每
// 20 秒重试一次（用户看到的就是"不停归档"），拉长到 10 分钟，等会话关掉后
// 由 pending 重置一次性收敛。
const PRIMARY_WINS_RETRY_MS = 10 * 60 * 1000
// 任何一次"读本机日志/取会话列表"都必须有上限：宁可这一轮跳过、回报
// local-busy，也不能把 HTTP 服务和对端同步一起拖死（实测过整机卡死）。
// 8s 对慢盘/慢笔记本太紧：实测笔记本读一次 22k 事件要 8.5s，直接恒 reply
// local-busy，导致它对端永远拉不动它的数据（看起来就是"这台机不同步"）。
// 25s 足够慢机跑完，同时仍有上限兜住真卡死。
const LOCAL_READ_TIMEOUT_MS = 25000
const TOMBSTONE_TTL_MS = 30 * 24 * 60 * 60 * 1000
const TOMBSTONE_CAP = 500
// 删除同步的三个时间参数：扫描间隔、确认窗口（连续看不到多久才认定删除）。
// 用户删完一条会话，对端最迟 4 分钟左右消失；短暂的文件锁/读写失败不会误删。
const DELETE_SCAN_MS = 60 * 1000
const DELETE_CONFIRM_MS = 3 * 60 * 1000
const CHUNK = 500
const NOTIFY_DEBOUNCE_MS = 90
const INBOUND_DEBOUNCE_MS = 20
const EVENT_TIMEOUT_MS = 60000
const MANIFEST_TIMEOUT_MS = 30000
const CONFLICT_DIR = 'quarantine'
const AUTO_CLASSIFY_INTERVAL_MS = 15000
const AUTO_RELOCATE_INTERVAL_MS = 30000
const AUTO_REPAIR_COOLDOWN_MS = 600000
// Seeded sessions above this many events are imported by streaming the peer's
// stored JSONL artifact instead of materializing a 100MB+ JSON seed array.
const LARGE_SEED_REMOTE_EVENTS = 10000
const SEED_FILE_TIMEOUT_MS = 10 * 60 * 1000
const SEED_FILE_BATCH = 256

function hashText(text) {
  return createHash('sha256').update(text).digest('base64url').slice(0, 22)
}

function fingerprintOf(event) {
  return hashText(JSON.stringify([
    event?.type ?? null,
    event?.data ?? null,
    SURFACE_TYPES.has(event?.type)
      ? (event?.surfaceOp === undefined ? 'append' : event.surfaceOp)
      : (event?.surfaceOp ?? null),
    event?.sourceEventSeqs ?? null,
    event?.ignorable ?? false,
  ]))
}

// 把任意 promise 限制在 ms 内：超时就返回 fallback，绝不让调用方无限期挂住。
function withTimeout(promise, ms, fallback) {
  let timer = null
  const guard = new Promise((resolve) => {
    timer = setTimeout(() => resolve(fallback), ms)
    if (timer && typeof timer.unref === 'function') timer.unref()
  })
  return Promise.race([Promise.resolve(promise).catch(() => fallback), guard]).finally(() => {
    if (timer) clearTimeout(timer)
  })
}

function wireHeader(header) {
  if (!header || typeof header !== 'object') return header
  const copy = { ...header }
  delete copy.type
  return copy
}

function metaFromHeader(header) {
  const h = header || {}
  const meta = {}
  if (h.createdAt) meta.createdAt = h.createdAt
  if (h.cwd) meta.cwd = h.cwd
  if (h.parentSession) meta.parentSession = h.parentSession
  if (h.origin) meta.origin = h.origin
  if (h.delegationDepth !== undefined) meta.delegationDepth = h.delegationDepth
  if (h.agentPreset) meta.agentPreset = h.agentPreset
  return meta
}

function dshHomePath() {
  return process.env.DSH_HOME || join(homedir(), '.dsh')
}

/** Streaming import bookkeeping for very large seeded sessions. */
function rawSeedMarkerFile() {
  return join(dshHomePath(), 'remote-plus', 'raw-seeds.json')
}

function rawSeedManifestFile(sessionId) {
  const safe = String(sessionId).replace(/[^A-Za-z0-9._-]/g, '_')
  return join(dshHomePath(), 'remote-plus', 'raw-seeds', safe + '.json')
}

function loadRawSeedMarkers() {
  try {
    const data = JSON.parse(readFileSync(rawSeedMarkerFile(), 'utf8'))
    return data && typeof data === 'object' && !Array.isArray(data) ? data : {}
  } catch {
    return {}
  }
}

function saveRawSeedMarkers(markers) {
  try {
    const file = rawSeedMarkerFile()
    mkdirSync(dirname(file), { recursive: true })
    const tmp = file + '.tmp'
    writeFileSync(tmp, JSON.stringify(markers, null, 2))
    renameSync(tmp, file)
  } catch {}
}

function deleteRawSeedRecord(sessionId) {
  try {
    const markers = loadRawSeedMarkers()
    if (Object.prototype.hasOwnProperty.call(markers, sessionId)) {
      delete markers[sessionId]
      saveRawSeedMarkers(markers)
    }
  } catch {}
  try { rmSync(rawSeedManifestFile(sessionId), { force: true }) } catch {}
}

// 活会话的重置登记。0.5.64/0.5.65 曾用 "把会话从 SessionStore 摘掉再搬目录"
// 来重置正在运行的会话：摘掉 store 条目只是把会话从引擎索引里删了，运行中的
// agent 仍握着同一个 Session 对象，它之后任何一次 append 都会撞上 DSH 的
// "cannot append outside a SessionStore"（界面上就是"选不了模型/发不出消息"）。
// 所以活会话一律不摘、不搬，登记到 pending-resets.json，等下一次插件启动时
// （会话还没被任何界面打开）再真正重置。
function pendingResetsFile() {
  return join(dshHomePath(), 'remote-plus', 'pending-resets.json')
}

function loadPendingResets() {
  try {
    const data = JSON.parse(readFileSync(pendingResetsFile(), 'utf8'))
    return data && typeof data === 'object' && !Array.isArray(data) ? data : {}
  } catch {
    return {}
  }
}

function savePendingResets(map) {
  try {
    const file = pendingResetsFile()
    mkdirSync(dirname(file), { recursive: true })
    const tmp = file + '.tmp'
    writeFileSync(tmp, JSON.stringify(map, null, 2))
    renameSync(tmp, file)
  } catch {}
}

function recordPendingReset(sessionId, reason) {
  try {
    const map = loadPendingResets()
    map[sessionId] = { reason: reason || 'live-session', at: Date.now() }
    savePendingResets(map)
  } catch {}
}

function clearPendingReset(sessionId) {
  try {
    const map = loadPendingResets()
    if (Object.prototype.hasOwnProperty.call(map, sessionId)) {
      delete map[sessionId]
      savePendingResets(map)
    }
  } catch {}
}

// 最近一次 retireSessionDir 把会话目录挪到了哪里（会话 id -> Map(原路径 -> 备份路径)）。
// 重置不再是"挪走就不管"：挪完要盯一小段时间，只要发现 DSH 又把日志写回来
// （说明这条会话当时其实还开着），立刻把备份挪回去 —— 宁可这次不同步，
// 也不能让用户的历史会话凭空消失。
const retiredTargets = new Map()

function rememberRetiredTarget(sessionId, from, to) {
  let entries = retiredTargets.get(sessionId)
  if (!entries) {
    entries = new Map()
    retiredTargets.set(sessionId, entries)
  }
  entries.set(from, to)
}

function forgetRetiredTargets(sessionId) {
  retiredTargets.delete(sessionId)
}

// 记录"读不回来"的会话，下次启动时优先尝试原地修复（turn 编号重复这类
// 问题不用等同步扫描碰上才处理，重启后 1 秒内就能修好，用户重开即可用）。
function corruptSessionsFile() {
  return join(dshHomePath(), 'remote-plus', 'corrupt-sessions.json')
}

function loadCorruptSessions() {
  try {
    const data = JSON.parse(readFileSync(corruptSessionsFile(), 'utf8'))
    return data && typeof data === 'object' && !Array.isArray(data) ? data : {}
  } catch {
    return {}
  }
}

function saveCorruptSessions(map) {
  try {
    const file = corruptSessionsFile()
    mkdirSync(dirname(file), { recursive: true })
    const tmp = file + '.tmp'
    writeFileSync(tmp, JSON.stringify(map, null, 2))
    renameSync(tmp, file)
  } catch {}
}

function noteCorruptSession(sessionId, reason) {
  try {
    const map = loadCorruptSessions()
    map[sessionId] = { reason: String(reason || '').slice(0, 160), at: Date.now() }
    saveCorruptSessions(map)
  } catch {}
}

function clearCorruptSession(sessionId) {
  try {
    const map = loadCorruptSessions()
    if (Object.prototype.hasOwnProperty.call(map, sessionId)) {
      delete map[sessionId]
      saveCorruptSessions(map)
    }
  } catch {}
}

// 跨端删除标记。用户在任意一端删掉会话，另一端必须跟着消失；但"删除"一旦
// 变成删除文件就是不可逆的，所以这里只记标记 + 把目录挪进隔离区，30 天内
// 都能捞回来。同一份文件两台机器都读，所以格式保持最简单。
function deletedSessionsFile() {
  return join(dshHomePath(), 'remote-plus', 'deleted-sessions.json')
}

function loadDeletedSessions() {
  try {
    const data = JSON.parse(readFileSync(deletedSessionsFile(), 'utf8'))
    return data && typeof data === 'object' && !Array.isArray(data) ? data : {}
  } catch {
    return {}
  }
}

function saveDeletedSessions(map) {
  try {
    const file = deletedSessionsFile()
    mkdirSync(dirname(file), { recursive: true })
    const tmp = file + '.tmp'
    writeFileSync(tmp, JSON.stringify(map, null, 2))
    renameSync(tmp, file)
  } catch {}
}

function rawEntryListHash(entries, count) {
  const list = Array.isArray(entries) ? entries : []
  return hashText(JSON.stringify(list.slice(0, count).map((entry) => (entry && typeof entry.hash === 'string' ? entry.hash : ''))))
}

function rawSeedArtifactDir(path) {
  if (typeof path !== 'string' || !path) return null
  const lower = path.toLowerCase()
  if (lower.endsWith('.jsonl.zstd') || lower.endsWith('.jsonl') || /session\.v\d+/.test(path)) return dirname(path)
  return path
}

function writeOwnJson(res, status, body) {
  if (!res || res.headersSent || res.writableEnded) return
  const text = JSON.stringify(body)
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'content-length': Buffer.byteLength(text),
  })
  res.end(text)
}

function cleanForCopy(value) {
  try { return JSON.parse(JSON.stringify(value)) } catch { return value }
}

function candidateEvent(event, seq) {
  const out = {
    type: event.type,
    seq,
    time: event.time,
    data: event.data,
  }
  if (event.ignorable === true) out.ignorable = true
  if (SURFACE_TYPES.has(event.type)) out.surfaceOp = event.surfaceOp === undefined ? 'append' : event.surfaceOp
  else if (event.surfaceOp !== undefined) out.surfaceOp = event.surfaceOp
  if (event.sourceEventSeqs !== undefined) out.sourceEventSeqs = event.sourceEventSeqs
  if (event.seq === undefined) out.seq = seq
  if (event.time === undefined) out.time = Date.now()
  return out
}

function wireEvent(event, device, seq) {
  const out = {
    type: event.type,
    seq,
    time: event.time,
    data: event.data,
    device,
  }
  if (event.ignorable === true) out.ignorable = true
  if (SURFACE_TYPES.has(event.type)) out.surfaceOp = event.surfaceOp === undefined ? 'append' : event.surfaceOp
  else if (event.surfaceOp !== undefined) out.surfaceOp = event.surfaceOp
  if (event.sourceEventSeqs !== undefined) out.sourceEventSeqs = event.sourceEventSeqs
  return out
}

function eventInput(event) {
  if (SURFACE_TYPES.has(event.type)) {
    const opts = { surfaceOp: event.surfaceOp === undefined ? 'append' : event.surfaceOp }
    if (event.sourceEventSeqs !== undefined) opts.sourceEventSeqs = event.sourceEventSeqs
    return [event.type, event.data, opts]
  }
  return [event.type, event.data]
}

// Control/metadata events are re-emitted locally (DSH restore markers, model
// selection, permission snapshots, titles). They must not make two otherwise
// identical conversation branches look like real content divergences.
const METADATA_TYPES = new Set([
  'session/end-seed',
  'model/selection',
  'workspace/changes',
  'permission/preset',
  'sandbox/mode',
  'approval/policy',
  'session/title',
  'session/title-llm-request',
  'session/title-llm-response',
  'request/header',
  'request/context',
])

function stableValue(value) {
  if (Array.isArray(value)) return value.map(stableValue)
  if (value && typeof value === 'object') {
    const out = {}
    for (const key of Object.keys(value).sort()) out[key] = stableValue(value[key])
    return out
  }
  return value
}

function eventSignature(event) {
  return event.type + '\u0000' + JSON.stringify(stableValue(event.data ?? null))
}

function countSignatures(events) {
  const counts = new Map()
  for (const event of events) {
    const sig = eventSignature(event)
    counts.set(sig, (counts.get(sig) || 0) + 1)
  }
  return counts
}

function earliestEventTime(events) {
  let earliest = Infinity
  for (const event of events) {
    if (typeof event.time === 'number' && event.time < earliest) earliest = event.time
  }
  return earliest
}

function pickEarlierBranch(localBranch, remoteBranch) {
  const lt = earliestEventTime(localBranch)
  const rt = earliestEventTime(remoteBranch)
  if (lt < rt) return 'local'
  if (rt < lt) return 'remote'
  const lk = hashText(JSON.stringify(localBranch.map(eventSignature)))
  const rk = hashText(JSON.stringify(remoteBranch.map(eventSignature)))
  return lk <= rk ? 'local' : 'remote'
}

// DSH adds interruption-closure events in memory when a session is opened for
// reading while its last turn is still open (interruptedTurnClosers in
// dsh-session-data-persisted). They are never persisted by open(read), so a
// branch that consists only of those synthetic closers must not win over a
// real persisted continuation.
function isSyntheticInterruptionClosure(events) {
  if (!Array.isArray(events) || !events.length) return false
  let sawClosure = false
  let sawTurnEnd = false
  for (const event of events) {
    if (!event || typeof event.type !== 'string') return false
    if (event.type === 'tool/result') {
      const errorCode = event.data && event.data.error && event.data.error.code
      const messageId = event.data && event.data.message && event.data.message.id
      const syntheticId = typeof messageId === 'string' && messageId.startsWith('interrupted-tool-result-')
      if (errorCode !== 'TOOL_OUTCOME_UNKNOWN' && !syntheticId) return false
      sawClosure = true
    } else if (event.type === 'step/end') {
      sawClosure = true
    } else if (event.type === 'turn/end') {
      const kind = event.data && event.data.reason && event.data.reason.kind
      if (kind !== 'interrupted') return false
      sawTurnEnd = true
    } else if (!METADATA_TYPES.has(event.type)) {
      return false
    }
  }
  return sawClosure && sawTurnEnd
}

// Decide whether a divergence is only duplicated/re-ordered history or one
// branch is a content superset of the other. Returns the branch that must be
// kept, or null when both sides contain genuinely different content that
// needs a manual merge.
function classifyUnion(localBranch, remoteBranch) {
  const lClosure = isSyntheticInterruptionClosure(localBranch)
  const rClosure = isSyntheticInterruptionClosure(remoteBranch)
  if (lClosure !== rClosure) return rClosure ? 'local' : 'remote'
  const lContent = localBranch.filter((e) => !METADATA_TYPES.has(e.type))
  const rContent = remoteBranch.filter((e) => !METADATA_TYPES.has(e.type))
  const lCounts = countSignatures(lContent)
  const rCounts = countSignatures(rContent)
  let onlyLocal = 0
  let onlyRemote = 0
  for (const [sig, count] of lCounts) {
    const remoteCount = rCounts.get(sig) || 0
    if (count > remoteCount) onlyLocal += count - remoteCount
  }
  for (const [sig, count] of rCounts) {
    const localCount = lCounts.get(sig) || 0
    if (count > localCount) onlyRemote += count - localCount
  }
  if (!lContent.length && !rContent.length) return pickEarlierBranch(localBranch, remoteBranch)
  // 只有 turn/start、没来得及产出任何内容的尾部（断电/杀进程留下的空轮次）
  // 不能算"本地独有内容"：对端有真实内容时一律以对端为准，否则这种残缺尾部
  // 会让 classifyUnion 返回 null，永远走不到自动合并。
  const lHasBody = lContent.some((e) => e.type !== 'turn/start')
  const rHasBody = rContent.some((e) => e.type !== 'turn/start')
  if (!lHasBody && rHasBody) return 'remote'
  if (lHasBody && !rHasBody) return 'local'
  if (!onlyLocal && !onlyRemote) return pickEarlierBranch(localBranch, remoteBranch)
  if (!onlyRemote) return 'local'
  if (!onlyLocal) return 'remote'
  return null
}

export function createSyncEngine(ctx, state, env) {
  const sessions = ctx.get('sessions')
  const sessionData = ctx.get('sessionData')
  const persistence = ctx.get('sessionPersistence')
  const workspaceRegistry = ctx.get('workspaceRegistry')
  const ready = Boolean(sessions && sessionData && persistence)
  const applyingRemote = new Set()
  const importedSessions = new Set()
  const corruptLogs = new Set()
  const rejectedSessions = new Set()
  const autoRepairAt = new Map()
  const rejectBackoff = new Map()
  const resetEpochs = new Map()
  const backedUpSessions = new Set()
  const desyncBlocked = new Map()
  const desyncBackups = new Map()
  const debugLines = []
  const workspaceCache = new Map()
  const logCache = new Map()
  const manifestCache = new Map()
  const notifyTimers = new Map()
  const inboundTimers = new Map()
  const conflictSessions = new Map()
  const applyQueues = new Map()
  const presence = new Map()
  let validatorPromise = null
  let validatorState = 'unloaded'
  const disposers = []
  let disposed = false
  let lastSyncAt = 0
  let syncTimer = null
  let initialSyncTimer = null
  let workspaceSyncTimer = null
  let workspaceInitialTimer = null
  let lastWorkspaceKey = ''
  let lastWorkspacePushAt = 0
  let workspaceQueue = Promise.resolve()
  const peerSyncRunning = new Set()
  const seedFetches = new Map()
  const rawSeedImporting = new Set()
  let activity = { at: 0, kind: '', sessionId: '' }
  let classifyTimer = null
  let classifyInitialTimer = null
  let classifyRunning = false
  let relocateTimer = null
  let relocateInitialTimer = null
  let relocateRunning = false
  // 删除同步：localIds 记住"本机曾经有哪些会话"，pendingMissing 记录它们
  // 从哪一刻开始消失。必须连续几次扫描都看不到、且磁盘上确实没有，才认定
  // 是用户删除，避免把掉盘的临时状态当成删除。
  let deletedMap = null
  let localIdScan = null
  const pendingMissing = new Map()
  let deleteScanTimer = null
  let pendingResetTimer = null
  let deleteScanInitialTimer = null
  let deleteScanRunning = false

  function syncAllOnlinePeers() {
    if (!ready || disposed) return
    for (const peerId of env.onlinePeers) {
      const peer = state.peers[peerId]
      if (peer && peer.ip) syncWithPeer({ id: peerId, ip: peer.ip }).catch(() => {})
    }
  }

  function onPeerBecameOnline(peerId) {
    if (!ready || disposed) return
    if (env.onlinePeers && !env.onlinePeers.has(peerId)) return
    const peer = state.peers[peerId]
    if (peer && peer.ip) syncWithPeer({ id: peerId, ip: peer.ip }).catch(() => {})
  }
  env.onPeerOnline = onPeerBecameOnline

  const getWorkspaceRegistry = () => ctx.get('workspaceRegistry')
  const syncAuth = () => ({ deviceId: state.device.id, mac: env.macOf('sync:' + state.device.id) })

  function deletedState() {
    if (!deletedMap) deletedMap = loadDeletedSessions()
    return deletedMap
  }

  function isTombstoned(sessionId) {
    if (!sessionId) return false
    const entry = deletedState()[sessionId]
    return Boolean(entry && Number(entry.at) && Date.now() - Number(entry.at) <= TOMBSTONE_TTL_MS)
  }

  function pruneDeletedState(map) {
    const now = Date.now()
    const ids = Object.keys(map)
    for (const id of ids) {
      const at = Number(map[id] && map[id].at) || 0
      if (!at || now - at > TOMBSTONE_TTL_MS) delete map[id]
    }
    const left = Object.keys(map)
    if (left.length <= TOMBSTONE_CAP) return
    left.sort((a, b) => (Number(map[a] && map[a].at) || 0) - (Number(map[b] && map[b].at) || 0))
    for (const id of left.slice(0, left.length - TOMBSTONE_CAP)) delete map[id]
  }

  function tombstoneSession(sessionId, by) {
    if (!sessionId) return false
    const map = deletedState()
    if (map[sessionId]) return false
    map[sessionId] = { at: Date.now(), by: String(by || state.device.id) }
    pruneDeletedState(map)
    saveDeletedSessions(map)
    return true
  }

  function clearTombstone(sessionId) {
    const map = deletedState()
    if (!map[sessionId]) return false
    delete map[sessionId]
    saveDeletedSessions(map)
    return true
  }

  /**
   * 把一条会话从这台机器上"删掉"：目录挪进隔离区（可恢复），并从工作区
   * 登记表里摘掉。live 会话不动 —— 用户可能正开着它，硬删会丢数据。
   * @returns {Promise<boolean>} 是否真的删掉了
   */
  async function removeLocalSession(sessionId) {
    if (!sessionId) return false
    if (sessions.get(sessionId)) {
      debugLog('delete-skip-live', sessionId)
      return false
    }
    let dir = null
    try {
      const stat = await persistence.stat(sessionId)
      if (stat && stat.location && typeof stat.location.path === 'string') dir = stat.location.path
      else if (stat && typeof stat.path === 'string') dir = stat.path
    } catch {}
    if (!dir) {
      for (const candidate of findSessionDirs(sessionId)) {
        try { if (existsSync(candidate)) { dir = candidate; break } } catch {}
      }
    }
    if (dir) {
      if (dir.toLowerCase().endsWith('.zstd')) dir = dirname(dir)
      if (!retireSessionDir(sessionId, dir, 'deleted-by-peer')) return false
    }
    try {
      const registry = getWorkspaceRegistry()
      if (registry && typeof registry.detachSession === 'function') await registry.detachSession(sessionId)
    } catch (error) {
      debugLog('delete-detach-error', sessionId, String(error && error.message || error).slice(0, 160))
    }
    workspaceCache.delete(sessionId)
    resetEpochs.delete(sessionId)
    pendingMissing.delete(sessionId)
    return true
  }

  /**
   * 每 60 秒扫一次本地会话清单：连续 3 分钟不在清单里、也不在磁盘上，
   * 才认定用户删除，记标记并广播给对端。
   */
  async function deleteScanTick(force) {
    if (disposed || !ready || deleteScanRunning) return
    if (!force && !stageAllowsSessions()) return
    deleteScanRunning = true
    try {
      const metas = await collectSessionMetas()
      const current = new Set(metas.map((meta) => meta && meta.id).filter(Boolean))
      if (!localIdScan) {
        localIdScan = new Set(current)
        return
      }
      for (const id of current) {
        localIdScan.add(id)
        pendingMissing.delete(id)
        if (deletedState()[id] && !isTombstoned(id)) clearTombstone(id)
      }
      const now = Date.now()
      for (const id of [...localIdScan]) {
        if (current.has(id)) continue
        if (sessions.get(id)) { pendingMissing.delete(id); continue }
        if (isTombstoned(id)) { pendingMissing.delete(id); continue }
        const since = pendingMissing.get(id)
        if (!since) { pendingMissing.set(id, now); continue }
        if (now - since < DELETE_CONFIRM_MS) continue
        let stillStored = false
        try { stillStored = Boolean(await persistence.stat(id)) } catch {}
        if (stillStored) { pendingMissing.delete(id); continue }
        if (tombstoneSession(id, state.device.id)) {
          pendingMissing.delete(id)
          debugLog('session-deleted-local', id)
          broadcast('/rp/v1/sync/deleted', { sessionId: id }).catch(() => {})
        }
      }
    } catch (error) {
      debugLog('delete-scan-error', String(error && error.message || error).slice(0, 160))
    } finally {
      deleteScanRunning = false
    }
  }

  // One-time upgrade barrier: path-aware workspace snapshots must supersede
  // snapshots written by pre-path-mapping builds, otherwise a peer that
  // skipped foreign paths at the same rev would never accept the fixed one.
  if (!state.workspacePathVersion) {
    state.workspacePathVersion = 1
    state.workspaceRev = (Number(state.workspaceRev) || 0) + 1
    try { env.saveState?.(state) } catch {}
  }

  function enqueueApply(sessionId, task) {
    const previous = applyQueues.get(sessionId) || Promise.resolve()
    const next = previous.catch(() => {}).then(task)
    applyQueues.set(sessionId, next)
    next.finally(() => {
      if (applyQueues.get(sessionId) === next) applyQueues.delete(sessionId)
    }).catch(() => {})
    return next
  }

  function debugLog(...parts) {
    const line = new Date().toISOString() + ' ' + parts.map((part) => {
      if (typeof part === 'string') return part
      try { return JSON.stringify(part) } catch { return String(part) }
    }).join(' ')
    debugLines.push(line)
    if (debugLines.length > 600) debugLines.splice(0, debugLines.length - 600)
    try { if (env.log) env.log(line) } catch {}
  }

  function stageMode() {
    if (!env.stage) return 'off'
    return env.stage.mode || 'off'
  }

  function stageAllowsSessions(ws) {
    const mode = stageMode()
    if (mode === 'full') return true
    if (mode !== 'sessions') return false
    if (!env.stage || !env.stage.workspace) return false
    if (ws == null) return false
    return ws === env.stage.workspace
  }

  function workspaceOfSession(sessionId) {
    const cached = workspaceCache.get(sessionId)
    if (cached && Date.now() - cached.at < 10000) return cached.path
    let found = null
    try {
      const registry = getWorkspaceRegistry()
      const list = registry && typeof registry.list === 'function' ? registry.list() : []
      for (const ws of list) {
        let ids = ws.sessionIds
        if (!Array.isArray(ids) && typeof ws.getSessionHeaders === 'function') {
          try { ids = (ws.getSessionHeaders() || []).map((h) => h && h.id) } catch { ids = [] }
        }
        if (Array.isArray(ids) && ids.includes(sessionId)) { found = ws.path || null; break }
      }
    } catch {}
    const entry = { path: found, at: Date.now() }
    try { workspaceCache.set(sessionId, entry) } catch {}
    return found
  }

  function isSelfTestWorkspacePath(value) {
    return /(^|[\\/])file-selftest([\\/]|$)/i.test(String(value || ''))
  }

  function isForeignHomeCwd(cwd) {
    if (typeof cwd !== 'string' || !cwd) return false
    const p = pathKey(cwd)
    const home = pathKey(homedir())
    if (process.platform === 'win32') {
      const m = p.match(/^([a-z]:\/users\/[^/]+)(?:\/|$)/)
      return !!m && m[1] !== home
    }
    const m = p.match(/^(\/(?:users|home)\/[^/]+)(?:\/|$)/)
    return !!m && m[1] !== home
  }

  /** Attach ungrouped local sessions whose cwd matches a registered workspace. */
  async function autoClassifySessions() {
    if (disposed || classifyRunning || !ready) return
    classifyRunning = true
    try {
      debugLog('auto-classify-run')
      const registry = getWorkspaceRegistry()
      if (!registry || typeof registry.list !== 'function') return
      let list = []
      try { list = (await registry.list()) || [] } catch { return }
      const byCwd = new Map()
      for (const ws of list) {
        if (!ws || typeof ws.path !== 'string') continue
        if (isSelfTestWorkspacePath(ws.path)) continue
        byCwd.set(pathKey(ws.path), ws)
      }
      let items = []
      try { items = (await persistence.list()) || [] } catch { return }
      for (const item of Array.isArray(items) ? items : []) {
        const header = item.header || {}
        const sid = typeof item.id === 'string' ? item.id : (typeof header.id === 'string' ? header.id : '')
        if (!sid) continue
        if (sid.startsWith('rpselftest-')) continue
        if (workspaceOfSession(sid)) continue
        if (!header.cwd || isForeignHomeCwd(header.cwd)) continue
        const ws = byCwd.get(pathKey(header.cwd))
        if (!ws || typeof ws.attachSession !== 'function') continue
        try {
          debugLog('auto-classify-try', sid, ws.path)
          await Promise.race([
            ws.attachSession(sid),
            new Promise((resolve) => setTimeout(resolve, 5000)),
          ])
          workspaceCache.set(sid, { path: ws.path, at: Date.now() })
          debugLog('auto-classify', sid, ws.path)
        } catch (error) {
          const message = String(error && error.message || error)
          if (!/already/i.test(message)) debugLog('auto-classify-error', sid, message.slice(0, 180))
        }
      }
    } catch (error) {
      debugLog('auto-classify-error', String(error && error.message || error).slice(0, 200))
    } finally {
      classifyRunning = false
    }
  }

  /** Reset sessions copied from a peer whose home directory differs from ours. */
  async function autoRelocateSessions() {
    if (disposed || relocateRunning || !ready || stageMode() !== 'full') return
    if (!env.onlinePeers || env.onlinePeers.size === 0) return
    relocateRunning = true
    try {
      let items = []
      try { items = (await persistence.list()) || [] } catch { return }
      let relocated = 0
      for (const item of Array.isArray(items) ? items : []) {
        const header = item.header || {}
        const sid = typeof item.id === 'string' ? item.id : (typeof header.id === 'string' ? header.id : '')
        if (!sid) continue
        if (sid.startsWith('rpselftest-')) continue
        if (!isForeignHomeCwd(header.cwd)) continue
        if (sessions.get(sid)) continue
        let found = false
        for (const peerId of env.onlinePeers) {
          const peer = state.peers[peerId]
          if (!peer || !peer.ip) continue
          try {
            const result = await env.requestJson({
              ip: peer.ip, port: env.port, path: '/rp/v1/sync/manifest', method: 'POST', timeoutMs: 8000,
              body: { auth: syncAuth(), sessionId: sid },
            })
            if (result && result.status < 400 && result.json && result.json.ok
              && Array.isArray(result.json.entries) && result.json.entries.length > 0) {
              found = true
              break
            }
          } catch {}
        }
        if (!found) continue
        const reset = await resetLocalSession(sid, 'home-relocate')
        debugLog('auto-relocate', sid, String(header.cwd), reset && reset.removedPath ? 'removed' : 'skipped')
        if (reset && reset.ok) relocated++
      }
      if (relocated > 0) {
        for (const peerId of env.onlinePeers) {
          const peer = state.peers[peerId]
          if (peer && peer.ip) syncWithPeer({ id: peerId, ip: peer.ip }).catch(() => {})
        }
      }
    } catch (error) {
      debugLog('auto-relocate-error', String(error && error.message || error).slice(0, 200))
    } finally {
      relocateRunning = false
    }
  }

  function quarantinePath(sessionId, label) {
    const base = join(dshHomePath(), 'remote-plus', CONFLICT_DIR)
    mkdirSync(base, { recursive: true })
    return join(base, `${sessionId}-${Date.now()}-${label}.json`)
  }

  function quarantineBatch(sessionId, header, events, startIndex, reason) {
    try {
      const file = quarantinePath(sessionId, reason)
      writeFileSync(file, JSON.stringify({
        at: Date.now(), sessionId, reason, startIndex, header: wireHeader(header), events,
      }, null, 2))
      debugLog('quarantine', sessionId, reason, 'n=' + events.length, file)
      env.log(`远端会话批次被拒绝，已隔离：${file}`)
    } catch (error) {
      debugLog('quarantine-error', sessionId, String(error && error.message || error))
    }
  }

  function setBackoff(sessionId) {
    rejectBackoff.set(sessionId, Date.now() + BACKOFF_MS)
  }

  function setConflictBackoff(sessionId) {
    rejectBackoff.set(sessionId, Date.now() + CONFLICT_BACKOFF_MS)
  }

  async function saveConflictBackup(sessionId, peer, header, common, localLength, remoteEntries, events) {
    try {
      const file = quarantinePath(sessionId, 'conflict')
      await writeFileAsync(file, JSON.stringify({
        at: Date.now(), sessionId, peer: peer.id, header: wireHeader(header), common,
        localLength, remoteLength: remoteEntries.length, events,
      }, null, 2))
      debugLog('conflict-saved', sessionId, 'common=' + common, 'local=' + localLength, 'remote=' + remoteEntries.length, file)
      env.log(`会话出现真实分歧，已保存远端分支：${file}`)
    } catch (error) {
      debugLog('conflict-save-error', sessionId, String(error && error.message || error))
    }
  }

  async function saveLocalBranchBackup(sessionId, header, common, events) {
    try {
      const file = quarantinePath(sessionId, 'union-local')
      await writeFileAsync(file, JSON.stringify({
        at: Date.now(), sessionId, reason: 'union-local-branch', common,
        header: wireHeader(header), events,
      }, null, 2))
      debugLog('union-local-saved', sessionId, 'common=' + common, 'events=' + events.length, file)
    } catch (error) {
      debugLog('union-local-save-error', sessionId, String(error && error.message || error))
    }
  }

  /**
   * 把一次"需要人工处理"的分歧记下来：自动流程不再碰这条会话，
   * 只在状态里显示原因，等用户/下一次人工确认。
   */
  function recordConflictManual(sessionId, note) {
    try {
      conflictSessions.set(sessionId, { manual: true, note: String(note || ''), at: Date.now() })
      rejectBackoff.set(sessionId, Date.now() + CONFLICT_BACKOFF_MS)
      desyncBlocked.set(sessionId, { at: Date.now(), note: String(note || '') })
      debugLog('conflict-manual', sessionId, String(note || '').slice(0, 200))
    } catch {}
  }

  function loadValidator() {
    if (!validatorPromise) {
      validatorState = 'loading'
      validatorPromise = (async () => {
        const resources = env.resourcesPath || process.resourcesPath
        if (!resources) throw new Error('resourcesPath-unavailable')
        const base = join(resources, 'app.asar', 'dsh', 'node_modules', '@deepseek-ai')
        const v4 = await import(pathToFileURL(join(base, 'dsh-session-format-v3-to-v4', 'lib', 'index.js')).href)
        const sx = await import(pathToFileURL(join(base, 'dsh-session', 'lib', 'index.js')).href)
        const restore = v4.restoreReleasedV4Artifact
        const known = sx.KNOWN_SESSION_EVENT_TYPES
        const buildForkSeed = sx.buildForkSeed
        const SessionLogOffset = sx.SessionLogOffset
        if (typeof restore !== 'function' || !known || typeof buildForkSeed !== 'function' || typeof SessionLogOffset !== 'function') {
          throw new Error('validator-exports-missing')
        }
        validatorState = 'ready'
        return { restore, known, buildForkSeed, SessionLogOffset }
      })().catch((error) => {
        validatorState = 'failed'
        debugLog('validator-load-error', String(error && error.message || error))
        return null
      })
    }
    return validatorPromise
  }

  function validateBatch(validator, header, inheritedEventCount, base, events) {
    if (!validator) return false
    try {
      const combined = base.map((event, index) => candidateEvent(event, index))
      for (let i = 0; i < events.length; i++) combined.push(candidateEvent(events[i], base.length + i))
      validator.restore({ header: wireHeader(header), events: combined, inheritedEventCount: inheritedEventCount ?? 0 }, validator.known)
      return true
    } catch (error) {
      debugLog('validate-batch-failed', String(error && error.message || error).slice(0, 240))
      return false
    }
  }

  function ensureBackupSync(session) {
    const sessionId = session.id
    if (backedUpSessions.has(sessionId)) return
    try {
      const backupDir = join(dshHomePath(), 'remote-plus', 'session-backups')
      mkdirSync(backupDir, { recursive: true })
      const file = join(backupDir, `${sessionId}-${Date.now()}.jsonl`)
      const events = session.snapshotEvents()
      writeFileSync(file, events.map((e) => JSON.stringify(e)).join('\n'))
      backedUpSessions.add(sessionId)
      debugLog('backup', sessionId, 'events=' + events.length, file)
    } catch (error) {
      debugLog('backup-error', sessionId, String(error && error.message || error))
    }
  }

  function statKey(stat) {
    let mtime = ''
    try {
      if (stat && stat.location && stat.location.path) mtime = String(statSync(stat.location.path).mtimeMs)
    } catch {}
    return [stat?.revision, stat?.eventCount, stat?.sizeBytes, mtime, stat?.location?.path].join('|')
  }

  async function readStoredEvents(sessionId, allowRepair = true) {
    let stat = null
    try { stat = await persistence.stat(sessionId) } catch {}
    if (!stat) {
      logCache.delete(sessionId)
      manifestCache.delete(sessionId)
      return { missing: true, corrupt: false, header: null, events: [], inheritedEventCount: 0 }
    }
    const key = statKey(stat)
    const cached = logCache.get(sessionId)
    if (cached && cached.key === key) return cached.log
    try {
      const data = await sessionData.open(sessionId, { mode: 'read' })
      const rawEvents = await data.readEvents()
      // open(read) appends in-memory interrupted-turn closers to the event
      // list. Only the persisted prefix may ever be advertised or fetched;
      // otherwise peers import synthetic closures and diverge from the real
      // persisted log.
      const persistedCount = typeof data.persistedEventCount === 'number'
        ? data.persistedEventCount
        : rawEvents.length
      const events = persistedCount >= 0 && persistedCount <= rawEvents.length
        ? rawEvents.slice(0, persistedCount)
        : rawEvents
      const log = {
        missing: false,
        corrupt: false,
        header: data.header,
        events,
        inheritedEventCount: data.inheritedEventCount ?? 0,
      }
      logCache.set(sessionId, { key, log })
      manifestCache.delete(sessionId)
      // 读取成功后必须清掉旧的 corrupt 标记，否则一次瞬时读取失败会让
      // 该会话在本机被永久跳过（表现为“怎么都同步不了”）。
      corruptLogs.delete(sessionId)
      rejectedSessions.delete(sessionId)
      return log
    } catch (error) {
      corruptLogs.add(sessionId)
      const message = String(error && error.message || error)
      debugLog('read-corrupt-error', sessionId, message.slice(0, 240))
      noteCorruptSession(sessionId, message.slice(0, 160))
      // 重复 turn 号是本地日志可原地修复的结构性问题（见 repairStoredLog）。
      // 只修"没有活会话"的文件：活文件由 DSH 自己写着，不能碰。
      // 另一种可修的是"首帧里塞了不止 header 一行"（旧版插件一次压成单帧
      // 写回留下的），DSH 报 header frame failed validation —— 内容没坏，
      // 只是分帧错了，按官方 writer 的两帧重写即可。
      const repairable = message.includes('turn/start does not open the expected turn') ||
        message.includes('header frame failed validation')
      if (allowRepair && repairable && !sessions.get(sessionId)) {
        const fixed = repairStoredLog(sessionId)
        if (fixed.repaired) return readStoredEvents(sessionId, false)
      }
      return { missing: false, corrupt: true, header: null, events: [], inheritedEventCount: 0 }
    }
  }

  function backupLiveSnapshot(live, tag) {
    try {
      const dir = join(dshHomePath(), 'remote-plus', 'session-backups')
      mkdirSync(dir, { recursive: true })
      const file = join(dir, `${live.id}-${tag}-${Date.now()}.jsonl`)
      const events = live.snapshotEvents()
      writeFileSync(file, events.map((e) => JSON.stringify(e)).join('\n'))
      debugLog('live-backup', live.id, 'events=' + events.length, file)
    } catch (error) {
      debugLog('live-backup-error', live.id, String(error && error.message || error).slice(0, 200))
    }
  }

  function sameEventsShape(eventsA, eventsB) {
    if (eventsA.length !== eventsB.length) return false
    if (!eventsA.length) return true
    const checks = [0, Math.floor(eventsA.length / 2), eventsA.length - 1]
    for (const index of checks) {
      if (fingerprintOf(eventsA[index]) !== fingerprintOf(eventsB[index])) return false
    }
    return true
  }

  async function flushSessionData(session) {
    try {
      const data = session && session.data
      if (!data || typeof data.flush !== 'function') return false
      await data.flush()
      return true
    } catch (error) {
      debugLog('data-flush-error', session && session.id, String(error && error.message || error).slice(0, 200))
      return false
    }
  }

  function isTrailingRestoreMarker(liveEvents, storedEvents) {
    if (!Array.isArray(liveEvents) || !Array.isArray(storedEvents)) return false
    if (liveEvents.length !== storedEvents.length + 1) return false
    const last = liveEvents[liveEvents.length - 1]
    if (!last || last.type !== 'session/end-seed') return false
    if (last.data && last.data.inherited === true) return false
    return sameEventsShape(liveEvents.slice(0, -1), storedEvents)
  }

  async function reconcileLive(sessionId, stored) {
    const live = sessions.get(sessionId)
    if (!live) return false
    let canonical = stored || await readStoredEvents(sessionId)
    let liveEvents
    try {
      liveEvents = live.snapshotEvents()
    } catch (error) {
      debugLog('live-snapshot-error', sessionId, String(error && error.message || error).slice(0, 200))
      return false
    }
    if (canonical.corrupt) return false
    if (canonical.missing) {
      try { await sessions.flush(live) } catch (error) { debugLog('live-flush-error', sessionId, String(error && error.message || error).slice(0, 200)) }
      canonical = await readStoredEvents(sessionId)
      if (canonical.missing) return true
    }
    if (sameEventsShape(liveEvents, canonical.events)) return true
    // DSH's Session constructor appends a restore-only session/end-seed {}
    // marker during sessions.prepare(). It is buffered in the SessionData until
    // SessionData.flush() runs, which must happen before the Session enters the
    // store. Persist that marker now instead of mistaking it for a divergence.
    if (isTrailingRestoreMarker(liveEvents, canonical.events)) {
      const flushed = await flushSessionData(live)
      if (flushed) {
        const afterMarker = await readStoredEvents(sessionId)
        if (!afterMarker.missing && !afterMarker.corrupt && sameEventsShape(liveEvents, afterMarker.events)) {
          debugLog('live-marker-flushed', sessionId)
          return true
        }
      }
    }
    if (liveEvents.length > canonical.events.length) {
      try { await sessions.flush(live) } catch (error) { debugLog('live-flush-error', sessionId, String(error && error.message || error).slice(0, 200)) }
      const after = await readStoredEvents(sessionId)
      if (!after.missing && !after.corrupt && sameEventsShape(liveEvents, after.events)) return true
      if (!after.corrupt) canonical = after
    }
    // Never write a full snapshot or detach a live Session here: an active
    // conversation is a moving target, and a synchronous multi-megabyte backup
    // or detaching the Session the user is working in freezes the UI. The
    // durable log remains canonical; callers simply skip this round and retry.
    debugLog('live-desync', sessionId, 'live=' + liveEvents.length, 'stored=' + (canonical.events ? canonical.events.length : 0))
    return false
  }

  async function localLog(sessionId) {
    let stored = await readStoredEvents(sessionId)
    if (stored.corrupt) return stored
    const live = sessions.get(sessionId)
    if (live) {
      const reconciled = await reconcileLive(sessionId, stored)
      const refreshed = await readStoredEvents(sessionId)
      if (reconciled) {
        if (refreshed.missing) {
          try {
            return {
              missing: false, corrupt: false, header: live.header,
              events: live.snapshotEvents(),
              inheritedEventCount: live.inheritedEventCount ?? 0,
              live: true,
            }
          } catch (error) {
            debugLog('live-snapshot-error', sessionId, String(error && error.message || error).slice(0, 200))
          }
        }
        return refreshed
      }
      return refreshed
    }
    return stored
  }

  async function canonicalManifest(sessionId) {
    const log = await localLog(sessionId)
    if (log.corrupt) return { missing: false, corrupt: true, header: null, inheritedEventCount: 0, count: 0, entries: [] }
    if (log.missing) return { missing: true, corrupt: false, header: null, inheritedEventCount: 0, count: 0, entries: [] }
    const headerId = log.header && log.header.id
    let cache = manifestCache.get(sessionId)
    if (!cache || cache.headerId !== headerId || cache.entries.length > log.events.length) {
      cache = { headerId, entries: [] }
      manifestCache.set(sessionId, cache)
    }
    for (let i = cache.entries.length; i < log.events.length; i++) {
      cache.entries.push({ device: state.device.id, seq: i, hash: fingerprintOf(log.events[i]) })
    }
    return {
      missing: false, corrupt: false, header: log.header, inheritedEventCount: log.inheritedEventCount ?? 0,
      count: log.events.length, entries: cache.entries,
    }
  }

  async function ensureLocalSession(sessionId, header) {
    let live = sessions.get(sessionId)
    if (live) {
      const stored = await readStoredEvents(sessionId)
      if (stored.corrupt) throw new Error('local-session-corrupt')
      const reconciled = await reconcileLive(sessionId, stored)
      live = sessions.get(sessionId)
      if (live) {
        if (reconciled) return { session: live, detach: null, fresh: false }
        throw new Error('live-session-desynced')
      }
    }
    let exists = false
    try { exists = Boolean(await persistence.stat(sessionId)) } catch {}
    let data
    let mode
    try {
      if (exists) {
        data = await sessionData.open(sessionId, { mode: 'write' })
        mode = 'restore'
      } else {
        if (header && header.isSeeded) throw new Error('seeded-session-requires-seed')
        data = await sessionData.create(sessionId, metaFromHeader(header), {})
        mode = 'create'
      }
      const session = await sessions.prepare(data, { mode })
      // sessions.prepare() may buffer a session/end-seed {} restore marker in
      // the SessionData; persist it before the Session enters the store, when
      // SessionData.flush() is still safe (it is not safe after entries start
      // flowing through session/event writers).
      await flushSessionData(session)
      const detach = sessions.enter(session)
      importedSessions.add(sessionId)
      sessions.announce(session)
      if (mode === 'create') {
        try { await sessions.flush(session) } catch (error) { debugLog('create-flush-error', sessionId, String(error && error.message || error).slice(0, 200)) }
        debugLog('create-session', sessionId)
      }
      corruptLogs.delete(sessionId)
      rejectedSessions.delete(sessionId)
      rejectBackoff.delete(sessionId)
      desyncBlocked.delete(sessionId)
      return { session, detach, fresh: mode === 'create' }
    } catch (error) {
      corruptLogs.add(sessionId)
      rejectedSessions.add(sessionId)
      debugLog('ensure-local-error', sessionId, String(error && error.message || error).slice(0, 240))
      try { await data?.close?.() } catch {}
      throw error
    }
  }

  async function attachToWorkspace(sessionId, workspacePath) {
    if (!workspacePath) return
    const registry = getWorkspaceRegistry()
    if (!registry) return
    try {
      let workspace = null
      try {
        workspace = await registry.create(workspacePath)
      } catch (firstError) {
        try {
          mkdirSync(workspacePath, { recursive: true })
          workspace = await registry.create(workspacePath)
        } catch (secondError) {
          debugLog('attach-error', sessionId, workspacePath, String(secondError && secondError.message || secondError).slice(0, 200))
        }
      }
      if (workspace && typeof workspace.attachSession === 'function') {
        await workspace.attachSession(sessionId)
        workspaceCache.set(sessionId, { path: workspace.path, at: Date.now() })
        debugLog('attach-done', sessionId, workspace.path, 'verified=' + (workspaceOfSession(sessionId) === workspace.path))
        env.log('会话已归属工作区：', sessionId, '→', workspace.path)
      } else if (workspace && (workspace.sessionIds || []).includes(sessionId)) {
        workspaceCache.set(sessionId, { path: workspace.path, at: Date.now() })
        debugLog('attach-done', sessionId, workspace.path)
      }
    } catch (error) {
      debugLog('attach-error', sessionId, workspacePath, String(error && error.message || error).slice(0, 200))
    }
  }

  function rawSeedMarkerForStat(sessionId, stat) {
    if (!stat || !stat.location || typeof stat.location.path !== 'string') return null
    const marker = loadRawSeedMarkers()[sessionId]
    if (!marker || typeof marker !== 'object') return null
    if (marker.path !== stat.location.path || marker.revision !== stat.revision || marker.sizeBytes !== stat.sizeBytes) return null
    return marker
  }

  /** 只按路径认领标记（revision/sizeBytes 变了但仍是同一个文件）。
   * DSH 每开一次会话就可能把 revision 往上顶，若严格要求 revision 相等，
   * 大种子会话的快路径会一直失效，退化成每隔几秒重读一遍上百 MB 的日志。 */
  function rawSeedMarkerLoose(sessionId, stat) {
    if (!stat || !stat.location || typeof stat.location.path !== 'string') return null
    const marker = loadRawSeedMarkers()[sessionId]
    if (!marker || typeof marker !== 'object') return null
    if (marker.path !== stat.location.path) return null
    return marker
  }

  async function rawSeedManifest(sessionId) {
    let stat = null
    try { stat = await persistence.stat(sessionId) } catch { return null }
    const marker = rawSeedMarkerForStat(sessionId, stat)
    if (!marker || !Number.isInteger(marker.count) || marker.count <= 0) return null
    try {
      const saved = JSON.parse(readFileSync(rawSeedManifestFile(sessionId), 'utf8'))
      if (!saved || saved.sessionId !== sessionId || saved.count !== marker.count) return null
      if (!Array.isArray(saved.entries) || saved.entries.length !== saved.count) return null
      if (typeof saved.entriesHash !== 'string' || saved.entriesHash !== marker.entriesHash) return null
      if (rawEntryListHash(saved.entries, saved.count) !== saved.entriesHash) return null
      const header = saved.header && typeof saved.header === 'object' ? saved.header : null
      if (!header || typeof header.id !== 'string' || header.id !== sessionId) return null
      return {
        missing: false, corrupt: false, header,
        inheritedEventCount: Number(saved.inheritedEventCount) || 0,
        count: saved.count, entries: saved.entries,
      }
    } catch {
      return null
    }
  }

  async function serveSeedFile(body, res) {
    const sender = verifySyncAuth(body)
    if (!sender) return writeOwnJson(res, 403, { ok: false, reason: 'bad-auth' })
    const sessionId = body && body.sessionId
    if (typeof sessionId !== 'string' || !sessionId) return writeOwnJson(res, 400, { ok: false, reason: 'bad-request' })
    if (disposed) return writeOwnJson(res, 503, { ok: false, reason: 'disposed' })
    const mode = stageMode()
    if (mode !== 'sessions' && mode !== 'full') return writeOwnJson(res, 403, { ok: false, reason: 'staged' })
    if (mode === 'sessions') {
      const ws = workspaceOfSession(sessionId)
      if (!ws || ws !== env.stage.workspace) return writeOwnJson(res, 403, { ok: false, reason: 'staged' })
    }
    let stat = null
    try { stat = await persistence.stat(sessionId) } catch { stat = null }
    const filePath = stat && stat.location && typeof stat.location.path === 'string' ? stat.location.path : null
    if (!filePath || !existsSync(filePath)) return writeOwnJson(res, 404, { ok: false, reason: 'missing' })
    let size = 0
    try { size = statSync(filePath).size } catch { return writeOwnJson(res, 404, { ok: false, reason: 'missing' }) }
    debugLog('seed-file-serve-start', sessionId, 'peer=' + sender, 'bytes=' + size)
    await new Promise((resolve) => {
      let settled = false
      const done = () => {
        if (settled) return
        settled = true
        resolve()
      }
      const stream = createReadStream(filePath)
      stream.on('error', (error) => {
        debugLog('seed-file-serve-error', sessionId, String(error && error.message || error).slice(0, 200))
        try { res.destroy(error) } catch {}
        done()
      })
      res.on('close', () => {
        stream.destroy()
        done()
      })
      stream.on('end', () => {
        debugLog('seed-file-serve-done', sessionId, 'bytes=' + size)
        done()
      })
      try {
        res.writeHead(200, {
          'content-type': 'application/octet-stream',
          'content-length': size,
          'cache-control': 'no-store',
        })
        stream.pipe(res)
      } catch (error) {
        stream.destroy()
        try { res.destroy(error) } catch {}
        done()
      }
    })
  }

  function downloadSeedFile(peer, sessionId, destFile) {
    return new Promise((resolve) => {
      let settled = false
      const finish = (value) => {
        if (settled) return
        settled = true
        resolve(value)
      }
      const payload = Buffer.from(JSON.stringify({ auth: syncAuth(), sessionId }), 'utf8')
      let req = null
      try {
        req = httpRequest({
          host: peer.ip, port: env.port, path: '/rp/v1/sync/seed-file', method: 'POST',
          headers: { 'content-type': 'application/json', 'content-length': payload.length },
        }, (res) => {
          if (res.statusCode !== 200) {
            let text = ''
            res.setEncoding('utf8')
            res.on('data', (chunk) => { if (text.length < 4096) text += chunk })
            res.on('end', () => finish({ ok: false, status: res.statusCode, reason: text.slice(0, 200) }))
            res.on('error', (error) => finish({ ok: false, status: res.statusCode, error: String(error && error.message || error) }))
            return
          }
          const out = createWriteStream(destFile)
          pipeline(res, out).then(() => finish({ ok: true })).catch((error) => {
            try { req.destroy() } catch {}
            finish({ ok: false, error: String(error && error.message || error) })
          })
        })
      } catch (error) {
        finish({ ok: false, error: String(error && error.message || error) })
        return
      }
      req.on('error', (error) => finish({ ok: false, error: String(error && error.message || error) }))
      req.setTimeout(SEED_FILE_TIMEOUT_MS, () => { req.destroy(new Error('seed-file-timeout')) })
      req.end(payload)
    })
  }

  /**
   * 本地是否已经有一份能用的日志。stat 抛"日志损坏"时先原地按官方分帧修复，
   * 修不好就把损坏目录挪进 quarantine 再返回 false，让后面的种子导入重建一份。
   * 2026-12-16 的坑：laptop 上残留一份旧版写坏的日志，stat 每次都抛错，导入
   * 连下载都开始不了，这条会话永远同步不过来（而且日志里看不到原因）。
   */
  async function localCopyUsable(sessionId) {
    if (sessions.get(sessionId)) return true
    try {
      return Boolean(await persistence.stat(sessionId))
    } catch (error) {
      const message = String((error && error.message) || error)
      if (!/corrupt Zstandard session log/.test(message)) return false
      debugLog('local-copy-corrupt', sessionId, message.slice(0, 160))
      try {
        const fixed = repairStoredLog(sessionId, true)
        if (fixed && fixed.repaired) {
          const again = await persistence.stat(sessionId).catch(() => null)
          if (again) return true
        }
      } catch {}
      for (const dir of findSessionDirs(sessionId)) {
        try { retireSessionDir(sessionId, dir, 'auto-repair:corrupt-local') } catch {}
      }
      corruptLogs.delete(sessionId)
      rejectedSessions.delete(sessionId)
      rejectBackoff.delete(sessionId)
      manifestCache.delete(sessionId)
      logCache.delete(sessionId)
      try { clearCorruptSession(sessionId) } catch {}
      debugLog('local-copy-quarantined', sessionId, 'retry-import')
      return false
    }
  }

  async function applyRawSeedFile(sessionId, peer, header, inheritedEventCount, remoteEntries, workspace, epoch) {
    const myEpoch = epoch === undefined ? (resetEpochs.get(sessionId) || 0) : epoch
    const stale = () => (resetEpochs.get(sessionId) || 0) !== myEpoch
    const entries = Array.isArray(remoteEntries) ? remoteEntries : []
    let temp = null
    let handle = null
    let owned = false
    let source = null
    let decompressor = null
    let importing = false
    try {
      if (disposed) return { ok: true, skipped: true }
      if (stale()) return { ok: true, skipped: true }
      if (await localCopyUsable(sessionId)) return { ok: true, alreadyExists: true }
      if (!header || !entries.length) return { ok: false, reason: 'missing-header-or-events' }
      const dir = join(dshHomePath(), 'remote-plus', 'seed-import')
      mkdirSync(dir, { recursive: true })
      temp = join(dir, sessionId + '.' + Date.now() + '.zst')
      rawSeedImporting.add(sessionId)
      importing = true
      debugLog('seed-file-download-start', sessionId, 'peer=' + peer.id, 'events=' + entries.length)
      const downloaded = await downloadSeedFile(peer, sessionId, temp)
      if (!downloaded.ok) {
        debugLog('seed-file-download-failed', sessionId, downloaded.status ? ('status=' + downloaded.status) : ('error=' + String(downloaded.error || downloaded.reason || '').slice(0, 200)))
        return { ok: false, reason: 'seed-file-download-failed' }
      }
      if (disposed || stale()) return { ok: true, skipped: true }
      const size = statSync(temp).size
      debugLog('seed-file-download-done', sessionId, 'bytes=' + size)
      const cut = Number.isFinite(Number(inheritedEventCount)) ? Number(inheritedEventCount) : 0
      const cleanHeader = wireHeader(header)
      cleanHeader.isSeeded = true
      source = createReadStream(temp)
      decompressor = createZstdDecompress()
      source.on('error', (error) => { try { decompressor.destroy(error) } catch {} })
      source.pipe(decompressor)
      const decoder = new StringDecoder('utf8')
      let pending = ''
      let lineSeen = false
      let eventCount = 0
      let batch = []

      const flushBatch = async () => {
        if (!batch.length) return
        const current = batch
        batch = []
        await handle.append(current)
        if (disposed || stale()) throw new Error('seed-file-aborted')
      }

      const consumeLine = async (rawLine) => {
        let line = rawLine
        if (line.endsWith('\r')) line = line.slice(0, -1)
        if (!line) return
        if (!lineSeen) {
          lineSeen = true
          let parsedHeader = null
          try { parsedHeader = JSON.parse(line) } catch { throw new Error('seed-file-bad-header') }
          if (!parsedHeader || parsedHeader.type !== 'session' || parsedHeader.id !== sessionId) throw new Error('seed-file-bad-header')
          return
        }
        if (eventCount >= entries.length) throw new Error('seed-file-too-many-events')
        const parsedEvent = JSON.parse(line)
        if (!parsedEvent || parsedEvent.seq !== eventCount) throw new Error('seed-file-seq-mismatch')
        const event = candidateEvent(parsedEvent, eventCount)
        if (fingerprintOf(event) !== entries[eventCount].hash) throw new Error('seed-file-hash-mismatch')
        if (!handle) {
          handle = await persistence.create(cleanHeader, { inheritedEventCount: cut })
          owned = true
        }
        eventCount++
        batch.push(event)
        if (batch.length >= SEED_FILE_BATCH) await flushBatch()
      }

      for await (const chunk of decompressor) {
        pending += decoder.write(chunk)
        let newline = -1
        while ((newline = pending.indexOf('\n')) !== -1) {
          const line = pending.slice(0, newline)
          pending = pending.slice(newline + 1)
          await consumeLine(line)
        }
      }
      pending += decoder.end()
      if (pending) await consumeLine(pending)
      if (!lineSeen) throw new Error('seed-file-empty')
      if (eventCount !== entries.length) throw new Error('seed-file-count-mismatch')
      if (!handle) throw new Error('seed-file-no-events')
      await flushBatch()
      await handle.close()
      handle = null
      if (disposed || stale()) throw new Error('seed-file-aborted')
      const stat = await persistence.stat(sessionId)
      if (!stat || !stat.location || typeof stat.location.path !== 'string') throw new Error('seed-file-not-materialized')
      const entriesHash = rawEntryListHash(entries, eventCount)
      const sidecar = {
        v: 1, sessionId, header: wireHeader(cleanHeader), inheritedEventCount: cut,
        count: eventCount, entriesHash,
        entries: entries.slice(0, eventCount).map((entry) => ({ device: entry.device, seq: entry.seq, hash: entry.hash })),
      }
      try {
        const sidecarFile = rawSeedManifestFile(sessionId)
        mkdirSync(dirname(sidecarFile), { recursive: true })
        const tmpSidecar = sidecarFile + '.tmp'
        writeFileSync(tmpSidecar, JSON.stringify(sidecar))
        renameSync(tmpSidecar, sidecarFile)
      } catch (error) {
        debugLog('seed-file-sidecar-error', sessionId, String(error && error.message || error).slice(0, 200))
      }
      const markers = loadRawSeedMarkers()
      markers[sessionId] = {
        count: eventCount, sizeBytes: stat.sizeBytes, revision: stat.revision,
        path: stat.location.path, entriesHash, at: Date.now(),
      }
      saveRawSeedMarkers(markers)
      corruptLogs.delete(sessionId)
      rejectedSessions.delete(sessionId)
      rejectBackoff.delete(sessionId)
      conflictSessions.delete(sessionId)
      manifestCache.delete(sessionId)
      logCache.delete(sessionId)
      if (workspace) await attachToWorkspace(sessionId, workspace)
      activity = { at: Date.now(), kind: 'seed-file', sessionId }
      debugLog('seed-file-applied', sessionId, 'events=' + eventCount, 'cut=' + cut, 'bytes=' + stat.sizeBytes, 'epoch=' + myEpoch)
      env.log('已从对端导入大种子会话：' + sessionId + '（' + eventCount + ' 条）')
      return { ok: true, applied: eventCount }
    } catch (error) {
      const message = String(error && error.message || error)
      try { if (handle && typeof handle.close === 'function') await handle.close() } catch {}
      handle = null
      try { source?.destroy() } catch {}
      try { decompressor?.destroy() } catch {}
      if (owned) {
        try {
          // 刚导入的产物若被判损坏，先按官方分帧重写一次再判，实在读不出来
          // 才删：这里删掉的是"自己的"目录，但日志里可能已经是完整数据，
          // 盲删会让大种子会话永远导不进来（2026-12-16 的 6b50472d）。
          let salvaged = false
          if (message.includes('header frame failed validation') ||
              message.includes('turn/start does not open the expected turn')) {
            const fixed = repairStoredLog(sessionId, true)
            if (fixed.repaired) {
              try {
                const again = await persistence.stat(sessionId)
                salvaged = Boolean(again && again.location)
              } catch { salvaged = false }
            }
          }
          if (salvaged) {
            debugLog('seed-file-salvaged', sessionId, 'repaired-in-place')
          } else {
            const stat = await persistence.stat(sessionId)
            const dir = stat && stat.location ? rawSeedArtifactDir(stat.location.path) : null
            if (dir) rmSync(dir, { recursive: true, force: true })
            deleteRawSeedRecord(sessionId)
          }
        } catch {}
        corruptLogs.delete(sessionId)
        rejectedSessions.delete(sessionId)
        rejectBackoff.delete(sessionId)
        conflictSessions.delete(sessionId)
        manifestCache.delete(sessionId)
        logCache.delete(sessionId)
      }
      debugLog('seed-file-apply-error', sessionId, message.slice(0, 240))
      return { ok: false, reason: 'seed-file-apply-failed' }
    } finally {
      if (importing) rawSeedImporting.delete(sessionId)
      if (temp) { try { rmSync(temp, { force: true }) } catch {} }
    }
  }

  async function discardRawSeedSession(sessionId) {
    resetEpochs.set(sessionId, (resetEpochs.get(sessionId) || 0) + 1)
    const epoch = resetEpochs.get(sessionId)
    let stat = null
    try { stat = await persistence.stat(sessionId) } catch { stat = null }
    const path = stat && stat.location ? rawSeedArtifactDir(stat.location.path) : null
    if (path) {
      try {
        rmSync(path, { recursive: true, force: true })
      } catch (error) {
        debugLog('seed-file-discard-error', sessionId, String(error && error.message || error).slice(0, 200))
        return { ok: false, reason: 'rm-failed' }
      }
    }
    corruptLogs.delete(sessionId)
    rejectedSessions.delete(sessionId)
    rejectBackoff.delete(sessionId)
    conflictSessions.delete(sessionId)
    manifestCache.delete(sessionId)
    logCache.delete(sessionId)
    deleteRawSeedRecord(sessionId)
    debugLog('seed-file-discard', sessionId, 'removed=' + (path || '(none)'), 'epoch=' + epoch)
    return { ok: true, epoch }
  }

  async function syncLargeSeeded(peer, sessionId, header, remote, remoteEntries, localStat, localWorkspace, epoch) {
    if (disposed) return true
    if (!header) return false
    const count = remoteEntries.length
    if (!localStat) {
      const result = await enqueueApply(sessionId, () => applyRawSeedFile(sessionId, peer, header, remote.inheritedEventCount ?? 0, remoteEntries, localWorkspace, epoch))
      if (!result.ok) debugLog('seed-file-missing-failed', sessionId, result.reason || 'error')
      return true
    }
    const marker = rawSeedMarkerForStat(sessionId, localStat)
    if (!marker) {
      // revision/size 变了但会话内容没动：核对条数后直接把标记刷新回去，
      // 否则每次轮询都会退回“重读整份日志”的慢路径。
      const loose = rawSeedMarkerLoose(sessionId, localStat)
      if (loose && Number.isInteger(loose.count) && loose.count === count) {
        try {
          const local = await localLog(sessionId)
          if (!local.missing && !local.corrupt && local.events.length === count) {
            const markers = loadRawSeedMarkers()
            markers[sessionId] = {
              ...loose,
              path: localStat.location.path,
              revision: localStat.revision,
              sizeBytes: localStat.sizeBytes,
              at: Date.now(),
            }
            saveRawSeedMarkers(markers)
            debugLog('seed-file-marker-refreshed', sessionId, 'events=' + count)
            if (localWorkspace && workspaceOfSession(sessionId) !== localWorkspace) await attachToWorkspace(sessionId, localWorkspace)
            return true
          }
        } catch {}
      }
      // 标记丢了/过期了也能收敛：本机条数和对端一致、前缀哈希也一致时，
      // 直接把标记重新认领下来，避免每 15 秒把几十万条的日志整份重读一遍
      // （实测这就是笔记本 CPU/磁盘被拖慢、其它会话同步跟着变卡的原因）。
      try {
        const local = await localLog(sessionId)
        if (!local.missing && !local.corrupt && local.events.length === count) {
          const localHash = rawEntryListHash(local.events.map((event) => ({ hash: fingerprintOf(event) })), count)
          if (localHash === rawEntryListHash(remoteEntries, count)) {
            const markers = loadRawSeedMarkers()
            markers[sessionId] = {
              path: localStat.location.path,
              revision: localStat.revision,
              sizeBytes: localStat.sizeBytes,
              count,
              entriesHash: localHash,
              at: Date.now(),
            }
            saveRawSeedMarkers(markers)
            debugLog('seed-file-marker-adopted', sessionId, 'events=' + count)
            if (localWorkspace && workspaceOfSession(sessionId) !== localWorkspace) await attachToWorkspace(sessionId, localWorkspace)
            return true
          }
        }
      } catch {}
      debugLog('seed-file-fallback', sessionId, 'reason=no-marker-or-changed')
      return false
    }
    if (count === marker.count) {
      if (rawEntryListHash(remoteEntries, count) !== marker.entriesHash) {
        debugLog('seed-file-fallback', sessionId, 'reason=remote-history-changed')
        return false
      }
      if (localWorkspace && workspaceOfSession(sessionId) !== localWorkspace) await attachToWorkspace(sessionId, localWorkspace)
      debugLog('seed-file-up-to-date', sessionId, 'events=' + count)
      return true
    }
    if (count > marker.count && !sessions.get(sessionId)) {
      if (rawEntryListHash(remoteEntries, marker.count) !== marker.entriesHash) {
        debugLog('seed-file-fallback', sessionId, 'reason=remote-prefix-changed')
        return false
      }
      const result = await enqueueApply(sessionId, async () => {
        const removed = await discardRawSeedSession(sessionId)
        if (!removed.ok) return { ok: false, reason: removed.reason }
        return applyRawSeedFile(sessionId, peer, header, remote.inheritedEventCount ?? 0, remoteEntries, localWorkspace, removed.epoch)
      })
      debugLog(result.ok ? 'seed-file-refreshed' : 'seed-file-refresh-failed', sessionId, 'events=' + count)
      return true
    }
    debugLog('seed-file-fallback', sessionId, 'reason=local-ahead-or-live')
    return false
  }

  function registryArray(registry, name) {
    try {
      const value = registry && registry[name]
      if (Array.isArray(value)) return value.slice()
    } catch {}
    return []
  }

  async function localWorkspaceSnapshot() {
    const registry = getWorkspaceRegistry()
    if (!registry || typeof registry.list !== 'function') return null
    const workspaces = []
    try {
      const list = await registry.list()
      for (const ws of Array.isArray(list) ? list : []) {
        if (!ws || typeof ws.path !== 'string') continue
        let ids = ws.sessionIds
        if (!Array.isArray(ids) && typeof ws.getSessionHeaders === 'function') {
          try { ids = (ws.getSessionHeaders() || []).map((header) => header && header.id).filter(Boolean) } catch { ids = [] }
        }
        workspaces.push({
          path: ws.path,
          title: typeof ws.title === 'string' ? ws.title : '',
          sessionIds: Array.isArray(ids) ? ids.slice() : [],
        })
      }
    } catch (error) {
      debugLog('ws-snapshot-error', String(error && error.message || error).slice(0, 200))
    }
    return {
      home: homedir(),
      workspaces,
      archivedSessionIds: registryArray(registry, 'archivedSessionIds').sort(),
      pinnedSessionIds: registryArray(registry, 'pinnedSessionIds').sort(),
    }
  }

  function workspaceSnapshotKey(snapshot) {
    if (!snapshot) return ''
    return JSON.stringify({
      home: snapshot.home || '',
      // 顺序也进 key：主设备拖动工作区/会话顺序后必须触发一次广播，
      // 否则对端一直拿不到新顺序。
      workspaces: snapshot.workspaces.map((ws) => [ws.path, ws.title, ws.sessionIds.slice()]),
      archived: snapshot.archivedSessionIds.slice().sort(),
      pinned: snapshot.pinnedSessionIds.slice().sort(),
    })
  }

  function workspaceStateAllowed() {
    const mode = stageMode()
    return mode === 'full' || mode === 'workspaces'
  }

  function localIsPrimary() {
    return Boolean(state.primaryId && state.device.id === state.primaryId)
  }

  function enqueueWorkspaceTask(task) {
    const next = workspaceQueue.catch(() => {}).then(task)
    workspaceQueue = next.catch(() => {})
    return next
  }

  // 工作区顺序 / 工作区内会话顺序以主设备为准：对端只跟随主设备的顺序。
  // 本地多出来的工作区（比如自测用 dst）保持相对顺序挂在后面，不参与比较。
  function orderedSubset(current, wanted) {
    const inCurrent = new Set(current)
    const picked = wanted.filter((id) => inCurrent.has(id))
    const pickedSet = new Set(picked)
    const extras = current.filter((id) => !pickedSet.has(id))
    return picked.concat(extras)
  }

  function sameOrder(a, b) {
    if (a.length !== b.length) return false
    for (let i = 0; i < a.length; i += 1) if (a[i] !== b[i]) return false
    return true
  }

  async function reorderWorkspaceOrder(registry, targetIds) {
    if (!registry || typeof registry.insertBefore !== 'function') return false
    let current = []
    try {
      const list = await registry.list()
      current = (Array.isArray(list) ? list : []).map((ws) => ws && ws.id).filter((id) => typeof id === 'string')
    } catch (error) {
      debugLog('ws-order-list-error', String(error && error.message || error).slice(0, 160))
      return false
    }
    const desired = orderedSubset(current, targetIds)
    if (current.length < 2 || sameOrder(current, desired)) return false
    // insertBefore(id, anchor)：从后往前摆，末尾元素用 undefined 表示“移到最后”；
    // 已经就位的元素跳过，只挪真正错位的那几个。
    const cur = current.slice()
    for (let i = desired.length - 1; i >= 0; i -= 1) {
      if (cur[i] === desired[i]) continue
      const id = desired[i]
      const anchor = i === desired.length - 1 ? undefined : desired[i + 1]
      try { await registry.insertBefore(id, anchor) } catch (error) {
        debugLog('ws-order-move-error', id, String(error && error.message || error).slice(0, 160))
        continue
      }
      const without = cur.filter((x) => x !== id)
      const at = anchor === undefined ? without.length : without.indexOf(anchor)
      cur.length = 0
      cur.push(...without.slice(0, at), id, ...without.slice(at))
    }
    return true
  }

  async function reorderWorkspaceSessions(registry, workspaceId, targetSessionIds) {
    if (!registry || typeof workspaceId !== 'string' || !Array.isArray(targetSessionIds)) return false
    let workspace = null
    try { workspace = typeof registry.get === 'function' ? registry.get(workspaceId) : null } catch {}
    const current = workspace && Array.isArray(workspace.sessionIds) ? workspace.sessionIds.slice() : []
    if (current.length < 2) return false
    const desired = orderedSubset(current, targetSessionIds)
    if (sameOrder(current, desired)) return false
    const move = async (sessionId, beforeSessionId) => {
      try {
        if (typeof registry.insertSessionBefore === 'function') await registry.insertSessionBefore(workspaceId, sessionId, beforeSessionId)
        else if (workspace && typeof workspace.insertSessionBefore === 'function') await workspace.insertSessionBefore(sessionId, beforeSessionId)
      } catch (error) {
        debugLog('ws-session-order-error', workspaceId, sessionId, String(error && error.message || error).slice(0, 160))
      }
    }
    const cur = current.slice()
    for (let i = desired.length - 1; i >= 0; i -= 1) {
      if (cur[i] === desired[i]) continue
      const anchor = i === desired.length - 1 ? undefined : desired[i + 1]
      await move(desired[i], anchor)
      const without = cur.filter((x) => x !== desired[i])
      const at = anchor === undefined ? without.length : without.indexOf(anchor)
      cur.length = 0
      cur.push(...without.slice(0, at), desired[i], ...without.slice(at))
    }
    return true
  }

  async function applyWorkspaceSnapshot(remote, senderIsPrimary) {
    const registry = getWorkspaceRegistry()
    if (!registry) return false
    const remoteHome = remote && typeof remote.home === 'string' ? remote.home : null
    const workspaces = Array.isArray(remote && remote.workspaces) ? remote.workspaces : []
    const wantArchived = new Set(Array.isArray(remote && remote.archivedSessionIds) ? remote.archivedSessionIds : [])
    const wantPinned = new Set(Array.isArray(remote && remote.pinnedSessionIds) ? remote.pinnedSessionIds : [])
    try {
      let localList = []
      try { localList = (await registry.list()) || [] } catch {}
      const byPath = new Map()
      for (const ws of localList) { if (ws && typeof ws.path === 'string') byPath.set(pathKey(ws.path), ws) }
      for (const rw of workspaces) {
        if (!rw || typeof rw.path !== 'string' || !rw.path) continue
        const localPath = localizeRemotePath(rw.path, remoteHome)
        if (!localPath) continue
        let lws = byPath.get(pathKey(localPath))
        if (!lws) {
          try {
            mkdirSync(localPath, { recursive: true })
            const title = typeof rw.title === 'string' && rw.title ? rw.title : undefined
            lws = await registry.create(localPath, title)
            byPath.set(pathKey(localPath), lws)
            debugLog('ws-state-created', localPath, 'from=' + rw.path)
          } catch (error) {
            debugLog('ws-state-create-error', localPath, String(error && error.message || error).slice(0, 200))
            continue
          }
        }
        if (lws && typeof rw.title === 'string' && rw.title && lws.title !== rw.title && typeof lws.setTitle === 'function') {
          try { await lws.setTitle(rw.title) } catch (error) {
            debugLog('ws-state-title-error', localPath, String(error && error.message || error).slice(0, 200))
          }
        }
        if (lws && Array.isArray(rw.sessionIds) && typeof lws.attachSession === 'function') {
          const current = new Set(Array.isArray(lws.sessionIds) ? lws.sessionIds : [])
          for (const sid of rw.sessionIds) {
            if (typeof sid !== 'string' || current.has(sid)) continue
            if (isTombstoned(sid)) continue
            let exists = Boolean(sessions.get(sid))
            if (!exists) { try { exists = Boolean(await persistence.stat(sid)) } catch {} }
            if (!exists) continue
            try {
              await lws.attachSession(sid)
              current.add(sid)
            } catch (error) {
              debugLog('ws-state-attach-error', localPath, sid, String(error && error.message || error).slice(0, 200))
            }
          }
        }
      }
      const currentArchived = new Set(registryArray(registry, 'archivedSessionIds'))
      const currentPinned = new Set(registryArray(registry, 'pinnedSessionIds'))
      env.remoteArchiveGuard ||= new Set()
      const guarded = async (sessionId, task, label) => {
        env.remoteArchiveGuard.add(sessionId)
        try { await task() } catch (error) {
          debugLog(label, sessionId, String(error && error.message || error).slice(0, 200))
        } finally {
          env.remoteArchiveGuard.delete(sessionId)
        }
      }
      for (const sid of currentPinned) {
        if (!wantPinned.has(sid) && typeof registry.unpinSession === 'function') {
          await guarded(sid, () => registry.unpinSession(sid), 'ws-state-unpin-error')
        }
      }
      for (const sid of currentArchived) {
        if (!wantArchived.has(sid) && typeof registry.unarchiveSession === 'function') {
          await guarded(sid, () => registry.unarchiveSession(sid), 'ws-state-unarchive-error')
        }
      }
      for (const sid of wantPinned) {
        if (!currentPinned.has(sid) && typeof registry.pinSession === 'function') {
          await guarded(sid, () => registry.pinSession(sid), 'ws-state-pin-error')
        }
      }
      for (const sid of wantArchived) {
        if (!currentArchived.has(sid) && typeof registry.archiveSession === 'function') {
          await guarded(sid, () => registry.archiveSession(sid), 'ws-state-archive-error')
        }
      }
      if (senderIsPrimary) {
        // 主设备发来的快照：按它的顺序重排本地工作区，再按它的顺序重排每个工作区内的会话
        const targetIds = []
        const seen = new Set()
        for (const rw of workspaces) {
          if (!rw || typeof rw.path !== 'string' || !rw.path) continue
          const localPath = localizeRemotePath(rw.path, remoteHome)
          if (!localPath) continue
          const lws = byPath.get(pathKey(localPath))
          if (!lws || typeof lws.id !== 'string' || seen.has(lws.id)) continue
          seen.add(lws.id)
          targetIds.push(lws.id)
        }
        if (targetIds.length > 1) {
          const moved = await reorderWorkspaceOrder(registry, targetIds)
          if (moved) debugLog('ws-state-order-applied', 'from=' + (remote && remote.__sender || 'primary'), 'count=' + targetIds.length)
        }
        for (const rw of workspaces) {
          if (!rw || typeof rw.path !== 'string' || !rw.path) continue
          const localPath = localizeRemotePath(rw.path, remoteHome)
          if (!localPath) continue
          const lws = byPath.get(pathKey(localPath))
          if (!lws || typeof lws.id !== 'string') continue
          const ids = Array.isArray(rw.sessionIds) ? rw.sessionIds.filter((sid) => typeof sid === 'string') : []
          if (ids.length > 1) await reorderWorkspaceSessions(registry, lws.id, ids)
        }
      }
      workspaceCache.clear()
      return true
    } catch (error) {
      debugLog('ws-state-apply-error', String(error && error.message || error).slice(0, 200))
      return false
    }
  }

  function broadcastWorkspaceState(snapshot) {
    if (!snapshot || disposed) return
    const rev = Number(state.workspaceRev) || 0
    for (const peerId of env.onlinePeers) {
      const peer = state.peers[peerId]
      if (!peer || !peer.ip) continue
      env.requestJson({
        ip: peer.ip, port: env.port, path: '/rp/v1/sync/workspace-state', method: 'POST', timeoutMs: 8000,
        body: { auth: syncAuth(), rev, primary: localIsPrimary(), snapshot },
      }).then((result) => {
        if (!result || result.status >= 400) debugLog('ws-state-push-failed', peerId, String(result && result.status || 'no-response'))
      }).catch(() => {})
    }
    lastWorkspacePushAt = Date.now()
  }

  async function workspaceStateTick(forcePush) {
    if (disposed || !ready || !workspaceStateAllowed()) return
    return enqueueWorkspaceTask(async () => {
      if (disposed || !ready || !workspaceStateAllowed()) return
      const snapshot = await localWorkspaceSnapshot()
      if (!snapshot) return
      const key = workspaceSnapshotKey(snapshot)
      let changed = false
      if (!lastWorkspaceKey) {
        lastWorkspaceKey = key
      } else if (key !== lastWorkspaceKey) {
        lastWorkspaceKey = key
        changed = true
        state.workspaceRev = (Number(state.workspaceRev) || 0) + 1
        try { env.saveState?.(state) } catch (error) {
          debugLog('ws-state-save-error', String(error && error.message || error).slice(0, 200))
        }
        debugLog('ws-state-local-change', 'rev=' + state.workspaceRev, 'workspaces=' + snapshot.workspaces.length, 'archived=' + snapshot.archivedSessionIds.length, 'pinned=' + snapshot.pinnedSessionIds.length)
      }
      if (changed || forcePush || Date.now() - lastWorkspacePushAt > 12000) {
        broadcastWorkspaceState(snapshot)
      }
    })
  }

  function remoteWorkspaceStateWins(remoteRev, remotePrimary, remoteDeviceId) {
    // 主设备的顺序/归档状态优先于任何非主设备，非主设备之间才按 rev 比大小
    const senderIsPrimary = Boolean(state.primaryId) && String(remoteDeviceId) === String(state.primaryId)
    const localPri = localIsPrimary()
    if (senderIsPrimary && !localPri) return true
    if (localPri && !senderIsPrimary) return false
    const localRev = Number(state.workspaceRev) || 0
    if (remoteRev > localRev) return true
    if (remoteRev < localRev) return false
    const lp = localIsPrimary()
    if (remotePrimary !== lp) return remotePrimary
    return String(remoteDeviceId) > String(state.device.id)
  }

  async function applySeed(sessionId, header, inheritedEventCount, wireEvents, workspace, epoch) {
    const myEpoch = epoch === undefined ? (resetEpochs.get(sessionId) || 0) : epoch
    const stale = () => (resetEpochs.get(sessionId) || 0) !== myEpoch
    try {
      if (disposed) return { ok: true, applied: 0, skipped: true }
      if (stale()) return { ok: true, applied: 0, skipped: true }
      if (isTombstoned(sessionId)) return { ok: true, applied: 0, reason: 'tombstoned' }
      if (sessions.get(sessionId) || await persistence.stat(sessionId)) return { ok: true, applied: 0, reason: 'already-exists' }
      const validator = await loadValidator()
      if (disposed || stale()) return { ok: true, applied: 0, skipped: true }
      const cut = validator && validator.SessionLogOffset ? validator.SessionLogOffset(inheritedEventCount) : inheritedEventCount
      const seed = wireEvents.map((event, index) => candidateEvent(event, index))
      const cleanHeader = wireHeader(header)
      cleanHeader.isSeeded = true
      const data = await sessionData.create(cleanHeader, { seed, inheritedEventCount: cut })
      if (disposed || stale()) {
        try { await data.close() } catch {}
        return { ok: true, applied: 0, skipped: true }
      }
      await data.flush()
      const session = await sessions.prepare(data, { mode: 'create' })
      sessions.enter(session)
      importedSessions.add(sessionId)
      sessions.announce(session)
      if (workspace) await attachToWorkspace(sessionId, workspace)
      try { await sessions.flush(session) } catch {}
      corruptLogs.delete(sessionId)
      rejectedSessions.delete(sessionId)
      rejectBackoff.delete(sessionId)
      manifestCache.delete(sessionId)
      logCache.delete(sessionId)
      debugLog('seed-applied', sessionId, 'events=' + seed.length, 'cut=' + (typeof cut === 'number' ? cut : inheritedEventCount), 'epoch=' + myEpoch)
      env.log(`已从对端创建种子会话：${sessionId}（${seed.length} 条）`)
      activity = { at: Date.now(), kind: 'seed', sessionId }
      return { ok: true, applied: seed.length }
    } catch (error) {
      debugLog('seed-apply-error', sessionId, String(error && error.message || error).slice(0, 240))
      return { ok: false, reason: 'seed-apply-failed' }
    }
  }

  async function applyRemoteNow(sessionId, header, events, workspace, epoch, startIndex) {
    if (disposed) return { ok: true, applied: 0, skipped: true }
    if (epoch !== undefined && (resetEpochs.get(sessionId) || 0) !== epoch) return { ok: true, applied: 0, reason: 'stale-reset' }
    if (!Array.isArray(events) || events.length === 0) return { ok: true, applied: 0 }
    if (corruptLogs.has(sessionId)) return { ok: false, reason: 'local-session-corrupt' }
    let log = await localLog(sessionId)
    if (log.corrupt) return { ok: false, reason: 'local-session-corrupt' }
    // 已删除的会话不再接收增量；但如果本地文件还在（说明用户又把它捡回来了），
    // 顺手清掉删除标记，恢复正常同步。
    if (isTombstoned(sessionId)) {
      if (log.missing) return { ok: true, applied: 0, reason: 'tombstoned' }
      clearTombstone(sessionId)
    }
    if (log.missing && header && header.isSeeded) return { ok: false, reason: 'seed-required' }
    const validator = await loadValidator()
    if (epoch !== undefined && (resetEpochs.get(sessionId) || 0) !== epoch) return { ok: true, applied: 0, reason: 'stale-reset' }
    if (!validator) return { ok: false, reason: 'validator-unavailable' }
    if (log.missing) {
      if (!validateBatch(validator, header || log.header, 0, [], events)) {
        quarantineBatch(sessionId, header || log.header, events, 0, 'invalid-events')
        rejectedSessions.add(sessionId)
        setBackoff(sessionId)
        activity = { at: Date.now(), kind: 'invalid', sessionId }
        return { ok: true, applied: 0, rejected: events.length, reason: 'invalid-events' }
      }
    }
    let session
    try {
      const ensured = await ensureLocalSession(sessionId, header || log.header)
      session = ensured.session
    } catch (error) {
      debugLog('ensure-local-error', sessionId, String(error && error.message || error).slice(0, 240))
      return { ok: false, reason: 'ensure-local-failed' }
    }
    if (epoch !== undefined && (resetEpochs.get(sessionId) || 0) !== epoch) return { ok: true, applied: 0, reason: 'stale-reset' }
    // Everything from snapshot to append is synchronous: a local append cannot
    // slip in between the index check and the remote append.
    const persisted = await readStoredEvents(sessionId)
    let base = session.snapshotEvents()
    if (!persisted.missing && !persisted.corrupt && base.length !== persisted.events.length && isTrailingRestoreMarker(base, persisted.events)) {
      await flushSessionData(session)
      base = session.snapshotEvents()
    }
    if (!persisted.missing && !persisted.corrupt && base.length !== persisted.events.length) {
      debugLog('live-busy-apply', sessionId, 'live=' + base.length, 'stored=' + persisted.events.length)
      return { ok: true, applied: 0, reason: 'stale-base' }
    }
    // 本地这一轮还没结束时，绝不能把对端的 turn/start 追加进来：同一 turn
    // 号出现两次会让 v4 日志永久性损坏（DSH 自己都读不回来）。等本轮结束
    // 后，对端这批事件会在下一轮前缀比对里自然续上。
    const openTurn = sessions.get(sessionId) ? openTurnAtEnd(base) : null
    if (openTurn !== null && events.some((event) => event && event.type === 'turn/start')) {
      debugLog('skip-incoming-turn-start', sessionId, 'open-turn=' + openTurn, 'events=' + events.length)
      return { ok: true, applied: 0, reason: 'live-turn-open' }
    }
    if (typeof startIndex === 'number' && base.length !== startIndex) {
      debugLog('stale-base', sessionId, 'local=' + base.length, 'start=' + startIndex)
      return { ok: true, applied: 0, reason: 'stale-base' }
    }
    if (!validateBatch(validator, session.header, session.inheritedEventCount, base, events)) {
      quarantineBatch(sessionId, session.header, events, base.length, 'invalid-events')
      rejectedSessions.add(sessionId)
      setBackoff(sessionId)
      activity = { at: Date.now(), kind: 'invalid', sessionId }
      return { ok: true, applied: 0, rejected: events.length, reason: 'invalid-events' }
    }
    const inputs = events.map(eventInput)
    applyingRemote.add(sessionId)
    let appliedEvents
    try {
      appliedEvents = session.append(inputs)
    } catch (error) {
      applyingRemote.delete(sessionId)
      quarantineBatch(sessionId, session.header, events, base.length, 'append-failed')
      setBackoff(sessionId)
      debugLog('append-failed', sessionId, String(error && error.message || error).slice(0, 240))
      return { ok: true, applied: 0, rejected: events.length, reason: 'append-failed' }
    } finally {
      applyingRemote.delete(sessionId)
    }
    let flushError = null
    try { await sessions.flush(session) } catch (error) {
      flushError = error
      debugLog('flush-error', sessionId, String(error && error.message || error))
    }
    if (flushError) {
      const after = await readStoredEvents(sessionId)
      if (after.missing || after.corrupt || after.events.length !== base.length + appliedEvents.length) {
        quarantineBatch(sessionId, session.header, events, base.length, 'flush-failed')
        setBackoff(sessionId)
        debugLog('flush-incomplete', sessionId, 'live=' + (base.length + appliedEvents.length), 'stored=' + (after.events ? after.events.length : 0))
        return { ok: true, applied: 0, rejected: appliedEvents.length, reason: 'flush-failed' }
      }
    }
    if (workspace) await attachToWorkspace(sessionId, workspace)
    rejectBackoff.delete(sessionId)
    rejectedSessions.delete(sessionId)
    corruptLogs.delete(sessionId)
    debugLog('import-done', sessionId, 'from=' + base.length, 'applied=' + appliedEvents.length)
    env.log(`已同步 ${sessionId}：+${appliedEvents.length} 条`)
    activity = { at: Date.now(), kind: 'import', sessionId }
    return { ok: true, applied: appliedEvents.length }
  }

  function applyRemote(sessionId, header, events, workspace, epoch, startIndex) {
    if (!ready || disposed) {
      if (disposed) return Promise.resolve({ ok: true, applied: 0, skipped: true })
      return Promise.resolve({ ok: false, reason: 'not-ready' })
    }
    return enqueueApply(sessionId, async () => {
      const currentEpoch = resetEpochs.get(sessionId) || 0
      let start = startIndex
      if (typeof start !== 'number') {
        let exists = false
        try { exists = Boolean(await persistence.stat(sessionId)) || Boolean(sessions.get(sessionId)) } catch {}
        if (exists) {
          const l = await localLog(sessionId)
          start = l.events ? l.events.length : 0
        } else start = 0
      }
      return applyRemoteNow(sessionId, header, events, workspace, epoch === undefined ? currentEpoch : epoch, start)
    })
  }

  function emitNotify(sessionId, workspace) {
    if (disposed || !ready) return
    const peerIds = [...env.onlinePeers].filter((id) => state.peers[id] && state.peers[id].ip)
    if (!peerIds.length) return
    const live = sessions.get(sessionId)
    if (!live) return
    const header = wireHeader(live.header)
    for (const peerId of peerIds) {
      const peer = state.peers[peerId]
      if (!peer || !peer.ip) continue
      env.requestJson({
        ip: peer.ip, port: env.port, path: '/rp/v1/sync/notify', method: 'POST', timeoutMs: 3000,
        body: { auth: syncAuth(), sessionId, workspace: workspace || null, header, home: homedir() },
      }).then((result) => {
        if (!result) debugLog('notify-failed', peerId, sessionId)
      }).catch(() => {})
    }
  }

  function broadcast(path, body, opts = {}) {
    if (disposed || !ready) return Promise.resolve()
    const skip = opts.exclude ? (opts.exclude instanceof Set ? opts.exclude : new Set([opts.exclude])) : null
    for (const peerId of env.onlinePeers) {
      if (skip && skip.has(peerId)) continue
      const peer = state.peers[peerId]
      if (!peer || !peer.ip) continue
      env.requestJson({
        ip: peer.ip, port: env.port, path, method: 'POST', timeoutMs: opts.timeoutMs || 3000,
        body: { ...body, auth: syncAuth() },
      }).catch(() => {})
    }
    return Promise.resolve()
  }

  function scheduleNotify(sessionId) {
    if (disposed || !ready) return
    if (notifyTimers.has(sessionId)) return
    notifyTimers.set(sessionId, setTimeout(() => {
      notifyTimers.delete(sessionId)
      if (disposed) return
      void (async () => {
        try {
          const live = sessions.get(sessionId)
          if (live) {
            try { await sessions.flush(live) } catch (error) { debugLog('notify-flush-error', sessionId, String(error && error.message || error).slice(0, 200)) }
          }
          if (disposed) return
          const ws = workspaceOfSession(sessionId)
          if (!stageAllowsSessions(ws)) return
          emitNotify(sessionId, ws)
        } catch (error) {
          debugLog('notify-error', sessionId, String(error && error.message || error).slice(0, 200))
        }
      })()
    }, NOTIFY_DEBOUNCE_MS))
  }

  async function fetchEvents(peer, sessionId, entries) {
    const out = []
    for (let i = 0; i < entries.length; i += CHUNK) {
      const chunk = entries.slice(i, i + CHUNK)
      let got = null
      for (let attempt = 0; attempt < 2; attempt++) {
        const result = await env.requestJson({
          ip: peer.ip, port: env.port, path: '/rp/v1/sync/events', method: 'POST', timeoutMs: EVENT_TIMEOUT_MS,
          body: { auth: syncAuth(), sessionId, want: chunk },
        })
        const events = result?.json?.events
        if (Array.isArray(events) && events.length === chunk.length) { got = events; break }
        if (attempt === 0) await new Promise((resolve) => setTimeout(resolve, 300))
      }
      if (!got) {
        debugLog('fetch-incomplete', sessionId, 'offset=' + (i + chunk.length), 'expected=' + chunk.length)
        return { ok: false, events: out }
      }
      out.push(...got)
    }
    return { ok: true, events: out }
  }

  async function syncPeerSession(peer, meta) {
    if (!ready || disposed || !meta || !meta.id) return
    const mode = stageMode()
    if (mode !== 'sessions' && mode !== 'full') return
    const metaHome = typeof meta.home === 'string' ? meta.home : null
    const metaWorkspace = typeof meta.workspace === 'string' && meta.workspace ? localizeRemotePath(meta.workspace, metaHome) : null
    if (mode === 'sessions' && (!metaWorkspace || metaWorkspace !== env.stage.workspace)) return
    const sessionId = meta.id
    // 用户已经在某端删掉的会话，不要从别的端再拉回来。
    if (isTombstoned(sessionId)) return
    let epoch = resetEpochs.get(sessionId) || 0
    if ((rejectBackoff.get(sessionId) || 0) > Date.now()) return
    try {
      let localStat = null
      try { localStat = await persistence.stat(sessionId) } catch {}
      if (corruptLogs.has(sessionId)) {
        // 自愈：corrupt 只是“上一次读取失败”的缓存结论。只要磁盘上的日志
        // 现在能正常读出，就清掉标记继续同步，避免该会话被永久拉黑。
        let healed = false
        try {
          const probe = await readStoredEvents(sessionId)
          healed = !probe.corrupt
        } catch { healed = false }
        if (healed) {
          debugLog('corrupt-flag-healed', sessionId)
          corruptLogs.delete(sessionId)
          rejectedSessions.delete(sessionId)
          rejectBackoff.delete(sessionId)
        } else if (!localStat) {
          corruptLogs.delete(sessionId)
          rejectedSessions.delete(sessionId)
          rejectBackoff.delete(sessionId)
        } else {
          // 仍然读不出来：不要在这里永久拉黑，交给下面的 manifest+auto-repair
          // 流程决定“备份后重建”，这样即使本机日志固化了也能自己恢复。
          debugLog('corrupt-pending-repair', sessionId)
        }
      }
      const manifestResult = await env.requestJson({
        ip: peer.ip, port: env.port, path: '/rp/v1/sync/manifest', method: 'POST', timeoutMs: MANIFEST_TIMEOUT_MS,
        body: { auth: syncAuth(), sessionId },
      })
      const remote = manifestResult?.json
      if (!remote || remote.ok === false) return
      if (remote.missing || remote.corrupt) return
      const remoteEntries = remote.entries || []
      const remoteHome = (typeof remote.home === 'string' && remote.home) || metaHome
      const header = localizeHeader(remote.header || meta.header || null, remoteHome)
      const localWorkspace = typeof meta.workspace === 'string' && meta.workspace ? localizeRemotePath(meta.workspace, remoteHome) : null
      if (header && header.isSeeded && remoteEntries.length > LARGE_SEED_REMOTE_EVENTS) {
        const handled = await syncLargeSeeded(peer, sessionId, header, remote, remoteEntries, localStat, localWorkspace, epoch)
        if (handled) return
      }
      let log = await localLog(sessionId)
      if (log.corrupt) {
        const repaired = await autoRepairCorrupt(sessionId, peer, remoteEntries)
        if (!repaired) { rejectedSessions.add(sessionId); debugLog('skip-corrupt', sessionId); return }
        epoch = resetEpochs.get(sessionId) || 0
        log = await localLog(sessionId)
        if (log.corrupt || log.missing) return
      }
      if (log.missing) {
        if (header && header.isSeeded) {
          let seedPromise = seedFetches.get(sessionId)
          if (!seedPromise) {
            seedPromise = (async () => {
              debugLog('seed-fetch-start', sessionId, 'peer=' + peer.id)
              const seedResult = await env.requestJson({
                ip: peer.ip, port: env.port, path: '/rp/v1/sync/seed', method: 'POST', timeoutMs: EVENT_TIMEOUT_MS,
                limit: 536870912,
                body: { auth: syncAuth(), sessionId },
              })
              const result = seedResult?.json
              if (!result || !result.seeded || !Array.isArray(result.events) || !result.events.length) {
                debugLog('seed-missing', sessionId, seedResult?.tooLarge ? 'too-large' : 'empty')
                return null
              }
              debugLog('seed-fetch-done', sessionId, 'events=' + result.events.length, 'peer=' + peer.id)
              return result
            })().finally(() => {
              if (seedFetches.get(sessionId) === seedPromise) seedFetches.delete(sessionId)
            })
            seedFetches.set(sessionId, seedPromise)
          }
          const seed = await seedPromise
          if (!seed) return
          const seedHome = (typeof seed.home === 'string' && seed.home) || remoteHome
          const seedHeader = localizeHeader(seed.header || header, seedHome)
          const seeded = await enqueueApply(sessionId, () => applySeed(sessionId, seedHeader, seed.inheritedEventCount ?? 0, seed.events, localWorkspace, epoch))
          if (!seeded.ok) return
          epoch = resetEpochs.get(sessionId) || 0
          log = await localLog(sessionId)
        } else {
          let created = false
          for (let attempt = 0; attempt < 2 && !created; attempt++) {
            try {
              await ensureLocalSession(sessionId, header)
              created = true
            } catch (error) {
              const message = String((error && error.message) || error)
              debugLog('create-peer-session-error', sessionId, message.slice(0, 240))
              // “already exists”不是真的存在：是上一次重置只挪走了文件、DSH 的
              // 会话索引还记着它（读不到、也建不出来）。这时必须把那条残骸
              // 彻底重置掉再重建，否则这台机器会永远缺这个会话。
              if (attempt === 0 && /already exists/i.test(message)) {
                const reset = await resetLocalSession(sessionId, 'create-eexist')
                debugLog('create-eexist-reset', sessionId, reset.ok ? 'ok' : String(reset.reason))
                if (!reset.ok) return
                continue
              }
              return
            }
          }
          if (!created) return
          if (localWorkspace) await attachToWorkspace(sessionId, localWorkspace)
          log = await localLog(sessionId)
        }
      }
      if (log.corrupt) {
        const repaired = await autoRepairCorrupt(sessionId, peer, remoteEntries)
        if (!repaired) { rejectedSessions.add(sessionId); return }
        epoch = resetEpochs.get(sessionId) || 0
        log = await localLog(sessionId)
        if (log.corrupt || log.missing) return
      }
      if (log.missing) return
      if (localWorkspace && workspaceOfSession(sessionId) !== localWorkspace) {
        await attachToWorkspace(sessionId, localWorkspace)
      }
      const localEvents = log.events
      const localLen = localEvents.length
      const minLen = Math.min(localLen, remoteEntries.length)
      let common = 0
      while (common < minLen && fingerprintOf(localEvents[common]) === remoteEntries[common].hash) common++
      if (common < minLen) {
        conflictSessions.set(sessionId, { peer: peer.id, localLength: localLen, remoteLength: remoteEntries.length, common, at: Date.now() })
        debugLog('session-conflict', sessionId, 'peer=' + peer.id, 'common=' + common, 'local=' + localLen, 'remote=' + remoteEntries.length)
        try {
          const branch = await fetchEvents(peer, sessionId, remoteEntries.slice(common))
          await saveConflictBackup(sessionId, peer, header, common, localLen, remoteEntries, branch.ok ? branch.events : [])
          if (branch.ok) {
            const verdict = classifyUnion(localEvents.slice(common), branch.events)
            debugLog('union-classify', sessionId, verdict || 'manual', 'common=' + common, 'local=' + (localLen - common), 'remote=' + (remoteEntries.length - common))
            // 两端都真的写了内容（比如各自开了一轮）时，按设计走"主设备优先"：
            // 主设备这一支胜出，另一方把自己的那一支备份后丢掉，自动收敛，
            // 不再停在"等人工合并"上。
            // 用户选定的收敛规则：真分叉（两边都写了内容）时**主设备优先**，
            // 不管 classifyUnion 判成什么（"本地更全"这种启发式在两端各自开轮时
            // 会把两边来回踢皮球），只要两边真的分支了，就由主设备那一支胜出：
            // 非主设备备份自己那段后从主设备重建。
            let target = verdict
            const peerIsPrimary = Boolean(state.primaryId) && String(peer.id) === String(state.primaryId)
            const iAmPrimary = localIsPrimary()
            if (peerIsPrimary !== iAmPrimary) {
              target = peerIsPrimary ? 'remote' : 'local'
              debugLog('union-primary-wins', sessionId, 'target=' + target, 'verdict=' + (verdict || 'manual'),
                'peerPrimary=' + peerIsPrimary, 'localPrimary=' + iAmPrimary,
                'common=' + common, 'local=' + (localLen - common), 'remote=' + (remoteEntries.length - common))
            }
            if (target === 'local') {
              const resetResult = await env.requestJson({
                ip: peer.ip, port: env.port, path: '/rp/v1/sync/session-reset', method: 'POST', timeoutMs: 15000,
                body: { auth: syncAuth(), sessionId, reason: verdict === 'local' ? 'union-resolve' : 'primary-wins' },
              })
              const resetOk = Boolean(resetResult && resetResult.json && resetResult.json.ok)
              debugLog('union-peer-reset', sessionId, resetOk ? 'ok' : String(resetResult && resetResult.json && resetResult.json.reason || 'no-response'))
              if (resetOk) {
                conflictSessions.delete(sessionId)
                setConflictBackoff(sessionId)
                env.requestJson({
                  ip: peer.ip, port: env.port, path: '/rp/v1/sync/notify', method: 'POST', timeoutMs: 3000,
                  body: { auth: syncAuth(), sessionId, workspace: localWorkspace || null, header: wireHeader(header), home: homedir() },
                }).catch(() => {})
                return
              }
            } else if (target === 'remote') {
              // 对端更长、本地尾部是残缺分支：让这条会话重新从对端拉一遍。
              // 会话正开着时不能直接挪文件（DSH 会立刻写回），先借
              // workspaceRegistry 的 archive/unarchive 把它"收起来再放回去"。
              await saveLocalBranchBackup(sessionId, header || log.header, common, localEvents.slice(common)).catch(() => {})
              const reason = verdict === 'remote' ? 'union-resolve' : 'primary-wins'
              const reload = await reloadLocalFromPeer(sessionId, peer, meta, header, remoteEntries, reason)
              debugLog('union-self-reset', sessionId, reload.ok ? 'ok' : String(reload.reason || 'unknown'))
              if (reload.ok) return
              if (reason === 'primary-wins') {
                rejectBackoff.set(sessionId, Date.now() + PRIMARY_WINS_RETRY_MS)
                activity = { at: Date.now(), kind: 'primary-wins-pending', sessionId }
                return
              }
              setConflictBackoff(sessionId)
              activity = { at: Date.now(), kind: 'conflict-deferred', sessionId }
              return
            }
          }
        } catch {}
        setConflictBackoff(sessionId)
        activity = { at: Date.now(), kind: 'conflict', sessionId }
        return
      }
      if (remoteEntries.length > localLen) {
        const want = remoteEntries.slice(localLen)
        const fetched = await fetchEvents(peer, sessionId, want)
        if (!fetched.ok) return
        const result = await applyRemote(sessionId, header, fetched.events, localWorkspace, epoch, localLen)
        if (!result.ok) debugLog('sync-apply-failed', sessionId, result.reason)
        if (result.reason === 'stale-base') scheduleInbound(peer, { ...meta, header })
      }
      if (localWorkspace && workspaceOfSession(sessionId) !== localWorkspace) {
        await attachToWorkspace(sessionId, localWorkspace)
      }
      if (localLen > remoteEntries.length) {
        // We are ahead. Nudge the peer's main engine to pull from us.
        const ws = localWorkspace || workspaceOfSession(sessionId)
        if (ws) {
          const live = sessions.get(sessionId)
          env.requestJson({
            ip: peer.ip, port: env.port, path: '/rp/v1/sync/notify', method: 'POST', timeoutMs: 3000,
            body: { auth: syncAuth(), sessionId, workspace: ws, header: wireHeader(live ? live.header : header), home: homedir() },
          }).catch(() => {})
        }
      }
    } catch (error) {
      debugLog('sync-session-error', sessionId, String(error && error.message || error).slice(0, 240))
    }
  }

  async function collectSessionMetas() {
    const out = []
    const seen = new Set()
    let snapshots = []
    try { snapshots = (await persistence.list()) || [] } catch (error) { debugLog('list-error', String(error && error.message || error)) }
    for (const snapshot of snapshots) {
      const header = snapshot && snapshot.header
      if (!header || !header.id) continue
      if (typeof header.id === 'string' && header.id.startsWith('rpselftest-')) continue
      seen.add(header.id)
      let eventCount = 0
      try { eventCount = snapshot.eventCount ?? 0 } catch {}
      // 某些 DSH 版本的 persistence.list() 不提供 eventCount，列表里会全变 0，
      // 让“对端到底同步到第几条”完全看不出来。此时退回逐个 stat 取真实条数。
      if (!eventCount) {
        try {
          const stat = await persistence.stat(header.id)
          if (stat && Number.isFinite(stat.eventCount)) eventCount = stat.eventCount
        } catch {}
      }
      out.push({ id: header.id, header, workspace: workspaceOfSession(header.id), eventCount })
    }
    try {
      for (const live of sessions.listLive?.() || []) {
        if (!live || !live.id || seen.has(live.id)) continue
        if (typeof live.id === 'string' && live.id.startsWith('rpselftest-')) continue
        seen.add(live.id)
        out.push({ id: live.id, header: live.header, workspace: workspaceOfSession(live.id), eventCount: live.seq ?? 0 })
      }
    } catch {}
    return out
  }

  async function syncWithPeer(peer) {
    if (!ready || disposed) return
    if ((env.onlinePeers && !env.onlinePeers.has(peer.id)) || !peer.ip) return
    const mode = stageMode()
    if (mode !== 'sessions' && mode !== 'full') return
    if (peerSyncRunning.has(peer.id)) return
    peerSyncRunning.add(peer.id)
    try {
      const result = await env.requestJson({
        ip: peer.ip, port: env.port, path: '/rp/v1/sync/sessions', method: 'POST', timeoutMs: 40000,
        body: { auth: syncAuth() },
      })
      const rawMetas = result?.json?.sessions
      const home = result?.json && typeof result.json.home === 'string' ? result.json.home : null
      lastSyncAt = Date.now()
      if (!Array.isArray(rawMetas)) return
      const metas = home ? rawMetas.map((meta) => (meta && typeof meta === 'object' ? { ...meta, home } : meta)) : rawMetas
      const queue = metas.slice()
      const workers = Array.from({ length: Math.min(4, queue.length) }, async () => {
        while (queue.length) {
          const meta = queue.shift()
          await syncPeerSession(peer, meta)
        }
      })
      await Promise.all(workers)
    } catch (error) {
      debugLog('sync-peer-error', peer.id, String(error && error.message || error).slice(0, 200))
    } finally {
      peerSyncRunning.delete(peer.id)
    }
  }

  function onSessionEvent(session, event) {
    if (disposed || !ready || !session || !event) return
    if (applyingRemote.has(session.id)) return
    if (!stageAllowsSessions(workspaceOfSession(session.id))) return
    scheduleNotify(session.id)
  }

  function onSessionCreated(session) {
    if (disposed || !ready || !session) return
    if (importedSessions.has(session.id)) return
    const notifyIfReady = () => {
      if (disposed) return
      const ws = workspaceOfSession(session.id)
      if (!stageAllowsSessions(ws)) return
      scheduleNotify(session.id)
    }
    notifyIfReady()
    setTimeout(notifyIfReady, 1000)
    setTimeout(notifyIfReady, 3000)
  }

  function onSessionArchived(payload) {
    if (disposed || !ready) return
    const sessionId = payload && payload.sessionId
    if (!sessionId) return
    if (env.remoteArchiveGuard && env.remoteArchiveGuard.has(sessionId)) return
    broadcast('/rp/v1/sync/tombstone', { sessionId, archived: true }).catch(() => {})
  }

  function onAgentStatus(first, second) {
    if (disposed || !ready) return
    const payload = first && first.agent ? first : (second && second.agent ? second : null)
    if (!payload || !payload.agent) return
    const running = payload.status === 'running'
    broadcast('/rp/v1/sync/presence', { sessionId: payload.agent.id, running }).catch(() => {})
  }

  function scheduleInbound(peer, meta) {
    if (disposed || !ready) return
    const key = peer.id + ':' + meta.id
    const existing = inboundTimers.get(key)
    if (existing) clearTimeout(existing)
    inboundTimers.set(key, setTimeout(() => {
      inboundTimers.delete(key)
      syncPeerSession(peer, meta).catch(() => {})
    }, INBOUND_DEBOUNCE_MS))
  }

  function peerIp(peerId) {
    const peer = state.peers[peerId]
    return peer && peer.ip ? peer.ip : null
  }

  /** 把即将被重置的会话目录整体挪到 quarantine（rename，秒级、不复制）。 */
  function retireSessionDir(sessionId, dirPath, reason) {
    try {
      // 源目录已经不在了 = 之前已经挪走过，等价于成功，别再报错。
      try {
        if (!existsSync(dirPath)) {
          debugLog('session-reset-already-retired', sessionId, dirPath)
          return true
        }
      } catch {}
      const root = join(dshHomePath(), 'remote-plus', 'quarantine', 'session-reset')
      mkdirSync(root, { recursive: true })
      const stamp = new Date().toISOString().replace(/[:.]/g, '-')
      const label = String(reason || 'reset').replace(/[^a-z0-9-]/gi, '_')
      // 同一秒内可能连续重置两次：目标名必须唯一，否则 rename 会因目标已存在
      // 报 ENOTEMPTY，把一次正常的重置判成失败（实测踩过）。
      const base = `${sessionId.slice(0, 26)}-${label}-${stamp}`
      let target = join(root, base)
      for (let attempt = 1; existsSync(target) && attempt < 50; attempt++) {
        target = join(root, `${base}-${attempt}`)
      }
      try {
        renameSync(dirPath, target)
      } catch (renameError) {
        const code = renameError && renameError.code
        if (code === 'ENOENT') {
          debugLog('session-reset-already-retired', sessionId, dirPath)
          return true
        }
        // 跨盘或目录被占用：退回复制，再删原目录
        debugLog('session-reset-copy-fallback', sessionId, String(renameError && renameError.message || renameError))
        cpSync(dirPath, target, { recursive: true, force: true })
        rmSync(dirPath, { recursive: true, force: true })
      }
      debugLog('session-reset-backup', sessionId, target)
      rememberRetiredTarget(sessionId, dirPath, target)
      pruneRetiredSessions(root)
      return target
    } catch (error) {
      debugLog('session-reset-backup-error', sessionId, String(error && error.message || error))
      return false
    }
  }

  /**
   * 重置后的"看门狗"：等一小会儿，确认 DSH 没有把日志重新写回来。
   * DSH 对会话目录里的日志是持有句柄写的；如果这条会话其实还开着，
   * 挪走之后它会立刻重建目录/文件。这时必须把备份挪回去，
   * 否则用户重启后看到的就是一条空会话（2026-12-16 的事故就是这么来的）。
   * @returns true 表示安全（没被重建），false 表示已回滚。
   */
  async function confirmRetiredSession(sessionId, waitMs = 1200) {
    const entries = retiredTargets.get(sessionId)
    if (!entries || !entries.size) return true
    try { await new Promise((resolve) => setTimeout(resolve, waitMs)) } catch {}
    let recreated = false
    for (const from of entries.keys()) {
      try {
        if (existsSync(from) && sessionLogPathsIn(from).length) { recreated = true; break }
      } catch {}
    }
    if (!recreated) {
      try {
        const stat = await withTimeout(persistence.stat(sessionId), LOCAL_READ_TIMEOUT_MS, null)
        if (stat) recreated = true
      } catch {}
    }
    if (!recreated) {
      forgetRetiredTargets(sessionId)
      return true
    }
    for (const [from, to] of entries.entries()) {
      try {
        if (existsSync(from)) rmSync(from, { recursive: true, force: true })
        if (existsSync(to)) renameSync(to, from)
        debugLog('session-reset-rolled-back', sessionId, 'restored=' + from)
      } catch (error) {
        debugLog('session-reset-rollback-failed', sessionId, String(error && error.message || error).slice(0, 200))
      }
    }
    forgetRetiredTargets(sessionId)
    corruptLogs.delete(sessionId)
    manifestCache.delete(sessionId)
    logCache.delete(sessionId)
    recordConflictManual(sessionId, 'session was recreated right after reset; local copy restored')
    return false
  }

  /** 只保留最近 40 份重置备份，避免 quarantine 无限长大。 */
  function pruneRetiredSessions(root) {
    try {
      const entries = readdirSync(root)
        .map((name) => {
          try {
            const full = join(root, name)
            return { full, at: statSync(full).mtimeMs }
          } catch { return null }
        })
        .filter(Boolean)
        .sort((a, b) => b.at - a.at)
      for (const extra of entries.slice(40)) {
        try { rmSync(extra.full, { recursive: true, force: true }) } catch {}
      }
    } catch {}
  }

  function backupBeforeRepair(sessionId, dirPath) {
    try {
      const dir = join(dshHomePath(), 'remote-plus', 'quarantine', 'auto-repair')
      mkdirSync(dir, { recursive: true })
      const stamp = new Date().toISOString().replace(/[:.]/g, '-')
      const target = join(dir, `${sessionId.slice(0, 26)}-${stamp}`)
      cpSync(dirPath, target, { recursive: true, force: true })
      debugLog('auto-repair-backup', sessionId, target)
      return true
    } catch (error) {
      debugLog('auto-repair-backup-error', sessionId, String(error && error.message || error))
      return false
    }
  }

  // 本地会话读不出来、而邻居有完整日志时，自动“备份→重置→重新拉取”，
  // 让同步在无人干预下自行恢复。同一会话 10 分钟内只尝试一次，避免打转。
  async function autoRepairCorrupt(sessionId, peer, remoteEntries) {
    if (!Array.isArray(remoteEntries) || !remoteEntries.length) return false
    const last = autoRepairAt.get(sessionId) || 0
    if (Date.now() - last < AUTO_REPAIR_COOLDOWN_MS) return false
    autoRepairAt.set(sessionId, Date.now())
    debugLog('auto-repair-start', sessionId, 'peer=' + (peer && peer.id), 'remote=' + remoteEntries.length)
    const result = await resetLocalSession(sessionId, 'auto-repair:corrupt')
    debugLog('auto-repair-done', sessionId, result && result.ok ? 'ok' : String(result && result.reason || 'failed'))
    return Boolean(result && result.ok)
  }

  /** stat 拿不到路径时，按 id 直接扫 sessions 根目录，找出残留的会话目录。 */
  function findSessionDirs(sessionId) {
    const out = []
    try {
      const root = join(dshHomePath(), 'sessions')
      for (const workspaceDir of readdirSync(root, { withFileTypes: true })) {
        if (!workspaceDir.isDirectory()) continue
        // DSH v4 目录名是 session-<uuid>，早期/临时目录可能直接用 uuid
        for (const name of ['session-' + sessionId, sessionId]) {
          const candidate = join(root, workspaceDir.name, name)
          try {
            if (existsSync(candidate) && !out.includes(candidate)) out.push(candidate)
          } catch {}
        }
      }
    } catch (error) {
      debugLog('session-dir-scan-error', sessionId, String((error && error.message) || error).slice(0, 160))
    }
    return out
  }

  /** 会话目录里真正的日志文件（v4 是 zstd 分帧，旧格式是纯 jsonl）。 */
  function sessionLogPaths(sessionId) {
    const out = []
    for (const dir of findSessionDirs(sessionId)) {
      try {
        for (const entry of readdirSync(dir, { withFileTypes: true })) {
          if (!entry.isFile()) continue
          const name = entry.name.toLowerCase()
          if (!name.startsWith('session')) continue
          if (name.endsWith('.jsonl.zstd') || name.endsWith('.jsonl')) out.push(join(dir, entry.name))
        }
      } catch {}
    }
    return out
  }

  /** 某个具体目录里还留着几个日志文件（看门狗用来判断"是不是又被写回来了"）。 */
  function sessionLogPathsIn(dir) {
    const out = []
    try {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        if (!entry.isFile()) continue
        const name = entry.name.toLowerCase()
        if (!name.startsWith('session')) continue
        if (name.endsWith('.jsonl.zstd') || name.endsWith('.jsonl')) out.push(join(dir, entry.name))
      }
    } catch {}
    return out
  }

  /**
   * DSH 的 v4 日志要求 turn 编号严格从 1 递增：一次失败的轮次被重开（或者
   * 两边各跑了一轮同号 turn）会让日志里出现两个 turn/start，之后 DSH 自己
   * 都读不回来（SessionFormatError: turn/start does not open the expected
   * turn）。这里按段重编号：每个 turn/start 开启一段，段内所有带 turn 的
   * 事件改成该段序号。
   */
  function renumberTurns(events) {
    const out = []
    let expected = 1
    let changed = 0
    for (const event of events) {
      if (!event || typeof event !== 'object') { out.push(event); continue }
      const data = event.data
      if (!data || typeof data.turn !== 'number') { out.push(event); continue }
      const next = { ...event, data: { ...data } }
      if (next.type === 'turn/start') {
        if (data.turn !== expected) changed += 1
        next.data.turn = expected
      } else {
        if (data.turn !== expected) { next.data.turn = expected; changed += 1 }
        if (next.type === 'turn/end') expected += 1
      }
      out.push(next)
    }
    return { events: out, changed }
  }

  /** 把会话日志里重复/回退的 turn 编号改回严格递增，原地重写并留底。 */
  function repairStoredLog(sessionId, force = false) {
    if (!force && sessions && sessions.get(sessionId)) return { ok: false, repaired: false, reason: 'live' }
    const file = sessionLogPaths(sessionId)[0]
    if (!file) return { ok: false, repaired: false, reason: 'no-log-file' }
    let text = null
    try {
      const raw = readFileSync(file)
      text = file.toLowerCase().endsWith('.zstd')
        ? zstdDecompressSync(raw).toString('utf8')
        : raw.toString('utf8')
    } catch (error) {
      debugLog('log-repair-read-failed', sessionId, String((error && error.message) || error).slice(0, 160))
      return { ok: false, repaired: false, reason: 'read-failed' }
    }
    const lines = text.split('\n').filter((line) => line.trim())
    const events = []
    for (let i = 0; i < lines.length; i += 1) {
      try { events.push(JSON.parse(lines[i])) } catch {
        debugLog('log-repair-parse-failed', sessionId, 'line=' + (i + 1))
        return { ok: false, repaired: false, reason: 'parse-failed' }
      }
    }
    const fixed = renumberTurns(events)
    if (!fixed.changed) return { ok: true, repaired: false }
    try {
      const backupDir = join(dshHomePath(), 'remote-plus', 'session-backups')
      mkdirSync(backupDir, { recursive: true })
      cpSync(file, join(backupDir, `log-${sessionId}-${Date.now()}.bak`))
    } catch (error) {
      debugLog('log-repair-backup-failed', sessionId, String((error && error.message) || error).slice(0, 160))
      return { ok: false, repaired: false, reason: 'backup-failed' }
    }
    // v4 日志必须是"第一帧只有 header 一行"。一次压成单帧会被 DSH 的
    // assertZstdHeaderFrame 判成 corrupt（"first frame is not exactly one
    // header line"），读不回来 —— 2026-12-16 的丢会话就是这么造成的。
    const headerLine = String(lines[0] || '')
    const bodyLines = fixed.events.map((event) => JSON.stringify(event))
    const isZstd = file.toLowerCase().endsWith('.zstd')
    // 校验和也照 DSH 的写法带上：官方 writer 用 ZSTD_c_checksumFlag=1。
    const zstdOptions = { params: { [zstdConstants.ZSTD_c_checksumFlag]: 1 } }
    const payload = isZstd
      ? Buffer.concat([
        zstdCompressSync(Buffer.from(headerLine + '\n', 'utf8'), zstdOptions),
        ...(bodyLines.length
          ? [zstdCompressSync(Buffer.from(bodyLines.join('\n') + '\n', 'utf8'), zstdOptions)]
          : []),
      ])
      : Buffer.from([headerLine, ...bodyLines].join('\n') + '\n', 'utf8')
    const tmp = `${file}.repair-${process.pid}`
    try {
      writeFileSync(tmp, payload)
      renameSync(tmp, file)
    } catch (error) {
      debugLog('log-repair-write-failed', sessionId, String((error && error.message) || error).slice(0, 160))
      try { rmSync(tmp, { force: true }) } catch {}
      return { ok: false, repaired: false, reason: 'write-failed' }
    }
    logCache.delete(sessionId)
    manifestCache.delete(sessionId)
    corruptLogs.delete(sessionId)
    debugLog('log-repaired', sessionId, 'turns-fixed=' + fixed.changed, 'events=' + events.length)
    return { ok: true, repaired: true, changed: fixed.changed }
  }

  /** 本地日志末尾是否停在一轮未结束的 turn 上；是则返回该 turn 号。 */
  function openTurnAtEnd(events) {
    if (!Array.isArray(events)) return null
    for (let i = events.length - 1; i >= 0; i -= 1) {
      const event = events[i]
      if (!event) continue
      if (event.type === 'turn/end') return null
      if (event.type === 'turn/start') {
        const turn = event.data && event.data.turn
        return typeof turn === 'number' ? turn : 0
      }
    }
    return null
  }

  /**
   * 活会话的即时补齐：不动文件，只把对端比本地多出来的那段事件追加进来。
   * 用于 archive 收不起来（用户正开着这条会话）的情况——内容立刻可见，
   * 代价是本地多保留一条元数据事件，与对端的分歧由下一轮并集规则收敛。
   */
  async function appendLiveCatchUp(sessionId, peer, meta, header, remoteEntries) {
    if (disposed || !sessions.get(sessionId)) return { ok: false, reason: 'not-live' }
    let log = null
    try { log = await localLog(sessionId) } catch {}
    if (!log || log.missing || log.corrupt) return { ok: false, reason: 'no-log' }
    const localLen = log.events.length
    if (!Array.isArray(remoteEntries) || remoteEntries.length <= localLen) return { ok: false, reason: 'nothing-to-append' }
    // 只有本地是对端前缀时才能追加：否则两边各自写了一段不同的内容
    // （比如各开了一轮），追加会把两条分支拼在一起，必须让上层整条重建。
    const minLen = Math.min(localLen, remoteEntries.length)
    for (let i = 0; i < minLen; i++) {
      if (fingerprintOf(log.events[i]) !== remoteEntries[i].hash) return { ok: false, reason: 'diverged' }
    }
    const want = []
    for (let i = localLen; i < remoteEntries.length; i++) want.push({ seq: i })
    const fetched = await fetchEvents(peer, sessionId, want)
    if (!fetched.ok || !fetched.events.length) return { ok: false, reason: 'fetch-failed' }
    const ws = workspaceOfSession(sessionId) || null
    const result = await applyRemote(sessionId, header, fetched.events, ws, undefined, localLen)
    debugLog('live-catchup', sessionId, result.ok ? ('applied=' + (result.applied || 0)) : String(result.reason))
    if (result.ok && result.applied) {
      activity = { at: Date.now(), kind: 'catchup', sessionId }
      return { ok: true, applied: result.applied }
    }
    return { ok: false, reason: result.reason || 'not-applied' }
  }

  /**
   * 让本地这条会话重新从对端拉一遍。
   *
   * 会话正开着时不能直接挪日志：DSH 手里还攥着它，挪完它会立刻按空目录写回
   * （历史全丢）。所以先借 workspaceRegistry.archiveSession({stopActivity:true})
   * 把这条会话从列表里收起来、顺带停掉它的活动，等它真的退出 SessionStore
   * 之后再照常走"备份 -> 退休目录 -> 交给同步重建"的流程，最后 unarchive
   * 放回原位。用户下一次打开看到的就是对端的内容。
   */
  async function reloadLocalFromPeer(sessionId, peer, meta, header, remoteEntries, reason = 'reload') {
    if (disposed) return { ok: false, reason: 'disposed' }
    let archived = false
    if (sessions.get(sessionId)) {
      const registry = getWorkspaceRegistry()
      if (!registry || typeof registry.archiveSession !== 'function') {
        debugLog('reload-no-registry', sessionId)
        const catchUp = await appendLiveCatchUp(sessionId, peer, meta, header, remoteEntries)
        if (!catchUp.ok) recordPendingReset(sessionId, reason)
        return catchUp
      }
      try {
        await registry.archiveSession(sessionId, { stopActivity: true })
        archived = true
        debugLog('reload-archive-ok', sessionId)
      } catch (error) {
        debugLog('reload-archive-failed', sessionId, String((error && error.message) || error).slice(0, 160))
        recordPendingReset(sessionId, reason)
        return { ok: false, reason: 'archive-failed' }
      }
      // archive 是异步释放的：等它真的从 store 里消失再动文件。
      for (let i = 0; i < 25 && sessions.get(sessionId) && !disposed; i++) {
        await new Promise((resolve) => setTimeout(resolve, 120))
      }
    }
    if (sessions.get(sessionId)) {
      // archive 收不起来（用户正盯着这条会话、或 GUI 又把它打开了）：
      // 不动文件，改成把对端缺的那段直接追加进活会话。内容立刻可见，用户
      // 不用等重启；两边的差异只剩一条元数据事件，之后的同步会自行收敛。
      if (archived) {
        const registry = getWorkspaceRegistry()
        if (registry && typeof registry.unarchiveSession === 'function') {
          try { await registry.unarchiveSession(sessionId) } catch {}
        }
      }
      debugLog('reload-still-live', sessionId)
      const catchUp = await appendLiveCatchUp(sessionId, peer, meta, header, remoteEntries)
      if (!catchUp.ok) recordPendingReset(sessionId, reason)
      return catchUp
    }
    const reset = await resetLocalSession(sessionId, 'reload:' + reason)
    if (archived) {
      const registry = getWorkspaceRegistry()
      if (registry && typeof registry.unarchiveSession === 'function') {
        try { await registry.unarchiveSession(sessionId) } catch {}
      }
    }
    if (!reset.ok) {
      debugLog('reload-reset-failed', sessionId, String(reset.reason || 'unknown'))
      return reset
    }
    debugLog('reload-reset-ok', sessionId, 'peer=' + peer.id)
    setTimeout(() => {
      if (!disposed) syncPeerSession(peer, meta).catch(() => {})
    }, 250)
    return { ok: true }
  }

  async function resetLocalSession(sessionId, reason) {
    resetEpochs.set(sessionId, (resetEpochs.get(sessionId) || 0) + 1)
    const epoch = resetEpochs.get(sessionId)
    let stat = null
    try { stat = await withTimeout(persistence.stat(sessionId), LOCAL_READ_TIMEOUT_MS, null) } catch { stat = null }
    if (stat) {
      let stored = null
      try { stored = await withTimeout(readStoredEvents(sessionId), LOCAL_READ_TIMEOUT_MS, null) } catch { stored = null }
      if (stored && !stored.corrupt && !reason) return { ok: false, reason: 'local-copy-healthy' }
    }
    let path = null
    if (stat && stat.location && typeof stat.location.path === 'string') {
      path = stat.location.path
      if (path.toLowerCase().endsWith('.zstd') || path.includes('session.v4')) path = dirname(path)
    }
    // stat 只告诉我们它在哪个工作区；同一 id 可能在别的项目目录还留着残骸
    // （历史导入造成），所以永远把全盘扫描结果并进来。
    const dirs = [...new Set([...(path ? [path] : []), ...findSessionDirs(sessionId)])]
    // 活会话不在这里重置：从 SessionStore 摘掉条目会让运行中的 agent 变成
    // "半截会话"，之后选模型、发消息都会撞 "cannot append outside a
    // SessionStore"。登记成待重置，等下次插件启动、并且确认这条日志确实
    // 没人再动过的时候再做。
    if (sessions.get(sessionId)) {
      recordPendingReset(sessionId, reason || 'live-session')
      debugLog('session-reset-deferred-live', sessionId, 'reason=' + (reason || '(none)'))
      return { ok: false, deferred: true, reason: 'live-deferred' }
    }
    // 2026-12-16 事故：插件启动时把"待重置"一次性执行，把用户正在用的会话
    // 连同目录一起挪进 quarantine，DSH 随即按空目录重建，历史全丢。
    // 判据不能只看 sessions.get()：会话空闲时它已经不在 store 里，但日志
    // 文件随时会被重开。所以"刚被写过"和"还挂在某个工作区的列表里"都算危险。
    // 损坏修复（auto-repair:corrupt）例外：本地日志已经读不出来，留着也没用，
    // 而且原始目录在备份里还有一份。其它来源（并集分歧、对端要求、迁移）
    // 一律先过守卫，宁可这条会话这次不同步。
    // reload: 前缀 = 刚刚由本插件主动 archive 收起来的会话，DSH 已经放手，
    // 不再受"刚被写过"的 30 分钟冷静期限制；auto-repair 同理（本地日志已坏）。
    // repair / primary-wins 也走快通道：前者是本地日志已经读不出来（留着没用），
    // 后者是用户选定的"主设备优先"，本机这一段注定要被覆盖。
    const strict = !/^(auto-repair|reload|repair|primary-wins)/i.test(reason || '')
    const guard = strict ? resetGuardReason(sessionId, dirs, reason) : ''
    if (guard) {
      recordPendingReset(sessionId, reason || guard)
      debugLog('session-reset-deferred-guard', sessionId, 'reason=' + (reason || '(none)'), 'guard=' + guard)
      return { ok: false, deferred: true, reason: guard }
    }
    if (dirs.length) {
      // 任何一次重置都要先留底。用 rename 把旧目录整体挪进 quarantine：
      // 立刻完成、不额外占空间，也不会因为复制失败而丢掉用户历史。
      // 只有确实挪不动时才放弃重置（宁可不同步，也不删数据）。
      for (const dir of dirs) {
        if (!retireSessionDir(sessionId, dir, reason)) {
          debugLog('session-reset-abort', sessionId, 'retire-failed')
          return { ok: false, reason: 'backup-failed' }
        }
      }
    }
    corruptLogs.delete(sessionId)
    rejectedSessions.delete(sessionId)
    rejectBackoff.delete(sessionId)
    conflictSessions.delete(sessionId)
    manifestCache.delete(sessionId)
    logCache.delete(sessionId)
    deleteRawSeedRecord(sessionId)
    try {
      const ledgerFile = join(dshHomePath(), 'remote-plus', 'sync-ledger', `${sessionId}.json`)
      if (existsSync(ledgerFile)) rmSync(ledgerFile, { force: true })
    } catch {}
    // 挪完立刻验：DSH 若还开着这条会话，会马上把目录/日志写回来。
    if (dirs.length) {
      const safe = await confirmRetiredSession(sessionId)
      if (!safe) {
        debugLog('session-reset-abandoned', sessionId, 'recreated-by-owner')
        return { ok: false, reason: 'rolled-back-live' }
      }
    }
    debugLog('session-reset', sessionId, 'reason=' + (reason || '(none)'), 'removed=' + (path || '(none)'), 'epoch=' + epoch)
    return { ok: true, reset: true, removedPath: path || null, epoch }
  }

  /** 重置前必须通过的守卫；返回非空字符串表示"现在不能重置"。 */
  function resetGuardReason(sessionId, dirs, pendingReason) {
    let newest = 0
    for (const dir of dirs || []) {
      for (const file of sessionLogPathsIn(dir)) {
        try { newest = Math.max(newest, statSync(file).mtimeMs) } catch {}
      }
    }
    if (!newest) {
      try { newest = statSync(dirs && dirs[0]).mtimeMs } catch {}
    }
    const minAge = /^primary-wins/i.test(String(pendingReason || '')) ? PRIMARY_WINS_MIN_AGE_MS : RESET_GUARD_MIN_AGE_MS
    if (newest && Date.now() - newest < minAge) return 'recent-activity'
    return ''
  }

  /**
   * 启动时先把上次记录下来的损坏日志修掉（只碰没有活会话的文件）。
   * 这样用户重开那条会话之前日志就已经是好的，不用等同步扫描碰上。
   */
  async function repairKnownCorruptSessions() {
    const ids = Object.keys(loadCorruptSessions())
    if (!ids.length) return 0
    let fixed = 0
    for (const sessionId of ids) {
      if (disposed) break
      if (sessions && sessions.get(sessionId)) continue
      let result = null
      try { result = repairStoredLog(sessionId) } catch {}
      if (!result || !result.ok) continue
      let healthy = result.repaired
      if (!healthy) {
        try {
          const probe = await readStoredEvents(sessionId, false)
          healthy = Boolean(probe && !probe.corrupt)
        } catch { healthy = false }
      }
      if (healthy) {
        corruptLogs.delete(sessionId)
        clearCorruptSession(sessionId)
        if (result.repaired) fixed += 1
      }
    }
    if (fixed) debugLog('corrupt-repaired-at-startup', 'count=' + fixed)
    return fixed
  }

  /** 启动时补做那些因为"当时还活着"而被推迟的重置。 */
  async function applyPendingResets() {
    const pending = loadPendingResets()
    const ids = Object.keys(pending)
    if (!ids.length) return 0
    let applied = 0
    for (const sessionId of ids) {
      try {
        if (sessions.get(sessionId)) {
          debugLog('pending-reset-still-live', sessionId)
          continue
        }
        // 启动瞬间"没有活会话"不等于安全：界面稍后会自动恢复上次的会话，
        // 那时日志会被重新写。所以这里沿用重置前的同一套守卫，而且更严 ——
        // 只有确认这条日志很久没人动、也不在任何工作区列表里时才动它。
        if (pending[sessionId] && pending[sessionId].manual) {
          debugLog('pending-reset-manual-skip', sessionId)
          continue
        }
        let stat = null
        try { stat = await withTimeout(persistence.stat(sessionId), LOCAL_READ_TIMEOUT_MS, null) } catch { stat = null }
        let path = null
        if (stat && stat.location && typeof stat.location.path === 'string') {
          path = stat.location.path
          if (path.toLowerCase().endsWith('.zstd') || path.includes('session.v4')) path = dirname(path)
        }
        const dirs = [...new Set([...(path ? [path] : []), ...findSessionDirs(sessionId)])]
        const guard = resetGuardReason(sessionId, dirs, pending[sessionId] && pending[sessionId].reason)
        if (guard) {
          debugLog('pending-reset-deferred', sessionId, 'guard=' + guard)
          continue
        }
        for (const dir of dirs) retireSessionDir(sessionId, dir, pending[sessionId].reason || 'pending-reset')
        if (dirs.length) {
          const safe = await confirmRetiredSession(sessionId)
          if (!safe) {
            clearPendingReset(sessionId)
            applied += 1
            debugLog('pending-reset-abandoned', sessionId, 'recreated-by-owner')
            continue
          }
        }
        clearPendingReset(sessionId)
        corruptLogs.delete(sessionId)
        rejectedSessions.delete(sessionId)
        rejectBackoff.delete(sessionId)
        desyncBlocked.delete(sessionId)
        manifestCache.delete(sessionId)
        logCache.delete(sessionId)
        deleteRawSeedRecord(sessionId)
        applied += 1
        debugLog('pending-reset-applied', sessionId, 'dirs=' + dirs.length)
      } catch (error) {
        debugLog('pending-reset-error', sessionId, String(error && error.message || error).slice(0, 200))
      }
    }
    return applied
  }

  function peerRoutes() {
    return {
      'notify': async (body, resPeer) => {
        const sender = verifySyncAuth(body)
        if (!sender) return { ok: false, reason: 'bad-auth' }
        const sessionId = body.sessionId
        if (typeof sessionId !== 'string' || !sessionId) return { ok: false, reason: 'missing-session' }
        const mode = stageMode()
        const remoteHome = typeof body.home === 'string' ? body.home : null
        const ws = typeof body.workspace === 'string' && body.workspace ? localizeRemotePath(body.workspace, remoteHome) : null
        if (mode === 'sessions') {
          if (!ws || ws !== env.stage.workspace) return { ok: true, staged: true }
        } else if (mode !== 'full') {
          return { ok: true, staged: true }
        }
        const ip = peerIp(sender)
        if (!ip) return { ok: true, peer: 'unknown' }
        scheduleInbound({ id: sender, ip }, {
          id: sessionId, header: localizeHeader(body.header || null, remoteHome), workspace: ws, home: remoteHome,
        })
        return { ok: true }
      },
      'push': async (body) => {
        const sender = verifySyncAuth(body)
        if (!sender) return { ok: false, reason: 'bad-auth' }
        return { ok: true, ignored: true, reason: 'legacy-push-disabled' }
      },
      'seed': async (body) => {
        if (!verifySyncAuth(body)) return { ok: false, reason: 'bad-auth' }
        const sessionId = body.sessionId
        if (!sessionId) return { ok: false, reason: 'missing-session' }
        const log = await localLog(sessionId)
        if (log.missing) return { ok: true, seeded: false, reason: 'missing' }
        if (log.corrupt) return { ok: false, reason: 'corrupt' }
        const events = log.events
        let cut = -1
        let lastMarker = -1
        for (let i = 0; i < events.length; i++) {
          const e = events[i]
          if (e.type === 'session/end-seed' && !e.ignorable) {
            lastMarker = i
            if (e.data && e.data.inherited === true) cut = i
          }
        }
        if (cut < 0) return { ok: true, seeded: false, reason: 'unseeded' }
        let seedEnd = cut + 1
        try {
          const validator = await loadValidator()
          if (validator && typeof validator.buildForkSeed === 'function') {
            const seed = validator.buildForkSeed(events, cut - 1)
            if (Array.isArray(seed) && seed.length > 0) seedEnd = seed.length
            else seedEnd = cut + 1
          }
        } catch (error) {
          debugLog('seed-build-error', sessionId, String(error && error.message || error).slice(0, 240))
          seedEnd = cut + 1
        }
        const out = events.slice(0, seedEnd).map((event, index) => wireEvent(event, state.device.id, index))
        return { ok: true, seeded: true, header: wireHeader(log.header), inheritedEventCount: cut, events: out, cut, lastMarker, home: homedir() }
      },
      'tombstone': async (body) => {
        if (!verifySyncAuth(body)) return { ok: false, reason: 'bad-auth' }
        const sessionId = body.sessionId
        if (!sessionId) return { ok: false, reason: 'missing-session' }
        const registry = getWorkspaceRegistry()
        if (!registry) return { ok: false, reason: 'no-workspace-service' }
        env.remoteArchiveGuard ||= new Set()
        env.remoteArchiveGuard.add(sessionId)
        try {
          if (body.archived) await registry.archiveSession(sessionId)
          else await registry.unarchiveSession(sessionId)
          workspaceCache.delete(sessionId)
        } catch (error) {
          debugLog('tombstone-error', sessionId, String(error && error.message || error))
        } finally {
          env.remoteArchiveGuard.delete(sessionId)
        }
        return { ok: true }
      },
      // 跨端删除：任意一端删掉会话，其余端跟着删（挪进隔离区，可恢复）。
      // 幂等：已经带标记的直接返回，避免两端互相转发形成环。
      'deleted': async (body) => {
        const fromPeer = verifySyncAuth(body)
        if (!fromPeer) return { ok: false, reason: 'bad-auth' }
        const sessionId = body.sessionId
        if (!sessionId) return { ok: false, reason: 'missing-session' }
        if (isTombstoned(sessionId)) return { ok: true, already: true }
        tombstoneSession(sessionId, fromPeer)
        let removed = false
        try {
          removed = await removeLocalSession(sessionId)
        } catch (error) {
          debugLog('delete-error', sessionId, String(error && error.message || error).slice(0, 200))
        }
        debugLog('delete-applied', sessionId, 'from=' + fromPeer, 'removed=' + removed)
        broadcast('/rp/v1/sync/deleted', { sessionId }, { exclude: fromPeer }).catch(() => {})
        return { ok: true, removed }
      },
      'sessions': async (body) => {
        if (!verifySyncAuth(body)) return { ok: false, reason: 'bad-auth' }
        const mode = stageMode()
        if (mode !== 'sessions' && mode !== 'full') return { ok: true, staged: true, sessions: [] }
        let metas = await withTimeout(collectSessionMetas(), LOCAL_READ_TIMEOUT_MS, null)
        if (!metas) return { ok: false, reason: 'local-busy' }
        // withCounts=true 时用真实日志长度覆盖（体检/排障用，代价是读一遍日志）
        if (body.withCounts) {
          for (const meta of metas) {
            try {
              const log = await withTimeout(localLog(meta.id), LOCAL_READ_TIMEOUT_MS, null)
              if (!log) continue
              if (!log.missing && !log.corrupt) meta.eventCount = log.events.length
              else meta.eventCount = 0
            } catch {}
          }
        }
        if (mode === 'sessions') {
          if (!env.stage.workspace) return { ok: true, sessions: [] }
          metas = metas.filter((meta) => meta.workspace === env.stage.workspace)
        }
        return { ok: true, sessions: metas, home: homedir() }
      },
      'manifest': async (body) => {
        if (!verifySyncAuth(body)) return { ok: false, reason: 'bad-auth' }
        const mode = stageMode()
        if (mode !== 'sessions' && mode !== 'full') return { ok: true, staged: true, missing: true, entries: [] }
        const sessionId = body.sessionId
        if (!sessionId) return { ok: false, reason: 'missing-session' }
        if (rawSeedImporting.has(sessionId)) return { ok: false, reason: 'seed-file-importing' }
        const manifest = await withTimeout(
          (async () => (await rawSeedManifest(sessionId)) || await canonicalManifest(sessionId))(),
          LOCAL_READ_TIMEOUT_MS,
          null,
        )
        if (!manifest) return { ok: false, reason: 'local-busy' }
        if (mode === 'sessions') {
          const ws = workspaceOfSession(sessionId)
          if (ws !== env.stage.workspace) return { ok: true, staged: true, missing: true, entries: [] }
        }
        return {
          ok: true, missing: manifest.missing, corrupt: manifest.corrupt, header: wireHeader(manifest.header),
          inheritedEventCount: manifest.inheritedEventCount, count: manifest.count, entries: manifest.entries,
          home: homedir(),
        }
      },
      'events': async (body) => {
        if (!verifySyncAuth(body)) return { ok: false, reason: 'bad-auth' }
        const mode = stageMode()
        if (mode !== 'sessions' && mode !== 'full') return { ok: true, staged: true, events: [] }
        const sessionId = body.sessionId
        const want = Array.isArray(body.want) ? body.want : []
        if (!sessionId) return { ok: false, reason: 'missing-session' }
        const log = await withTimeout(localLog(sessionId), LOCAL_READ_TIMEOUT_MS, null)
        if (!log) return { ok: false, reason: 'local-busy' }
        if (log.missing) return { ok: true, events: [], found: false }
        if (log.corrupt) return { ok: false, events: [], corrupt: true }
        const out = []
        for (const item of want) {
          const index = typeof item.seq === 'number' ? item.seq : -1
          const event = log.events[index]
          if (!event) continue
          if (item.hash && fingerprintOf(event) !== item.hash) continue
          out.push(wireEvent(event, item.device || state.device.id, index))
        }
        return { ok: true, events: out, found: true }
      },
      'presence': async (body) => {
        if (!verifySyncAuth(body)) return { ok: false, reason: 'bad-auth' }
        presence.set(body.auth.deviceId, {
          sessionId: body.sessionId, running: !!body.running, at: Date.now(),
        })
        return { ok: true }
      },
      'workspace-state': async (body) => {
        if (!verifySyncAuth(body)) return { ok: false, reason: 'bad-auth' }
        if (!workspaceStateAllowed()) return { ok: true, staged: true }
        const snapshot = body && body.snapshot
        if (!snapshot || !Array.isArray(snapshot.workspaces)) return { ok: false, reason: 'bad-snapshot' }
        return enqueueWorkspaceTask(async () => {
          if (!workspaceStateAllowed()) return { ok: true, staged: true }
          if (!remoteWorkspaceStateWins(Number(body.rev) || 0, body.primary === true, body.auth.deviceId)) {
            return { ok: true, accepted: false, reason: 'local-newer' }
          }
          const senderIsPrimary = Boolean(state.primaryId) && String(body.auth.deviceId) === String(state.primaryId) && !localIsPrimary()
          const applied = await applyWorkspaceSnapshot(snapshot, senderIsPrimary)
          if (!applied) return { ok: false, reason: 'apply-failed' }
          state.workspaceRev = Math.max(Number(state.workspaceRev) || 0, Number(body.rev) || 0)
          try { env.saveState?.(state) } catch {}
          lastWorkspaceKey = workspaceSnapshotKey(await localWorkspaceSnapshot())
          debugLog('ws-state-applied', 'peer=' + body.auth.deviceId, 'rev=' + state.workspaceRev,
            'workspaces=' + snapshot.workspaces.length,
            'archived=' + ((snapshot.archivedSessionIds && snapshot.archivedSessionIds.length) || 0),
            'pinned=' + ((snapshot.pinnedSessionIds && snapshot.pinnedSessionIds.length) || 0))
          return { ok: true, accepted: true }
        })
      },
      'debug-log': async (body) => {
        if (!verifySyncAuth(body)) return { ok: false, reason: 'bad-auth' }
        return { ok: true, lines: debugLines.slice(-500), ready, disposed, stage: stageMode() }
      },
      'session-reset': async (body) => {
        if (!verifySyncAuth(body)) return { ok: false, reason: 'bad-auth' }
        const sessionId = body && body.sessionId
        if (typeof sessionId !== 'string' || !sessionId) return { ok: false, reason: 'bad-request' }
        const reason = typeof body.reason === 'string' ? body.reason.slice(0, 200) : ''
        return resetLocalSession(sessionId, reason)
      },
    }
  }

  function verifySyncAuth(body) {
    if (!body || !body.auth || !state.network) return null
    const id = body.auth.deviceId
    if (!id || (id !== state.device.id && !state.peers[id])) return null
    const expected = env.macOf('sync:' + id)
    if (!expected || typeof body.auth.mac !== 'string') return null
    return timingSafeEqualStr(body.auth.mac, expected) ? id : null
  }

  function timingSafeEqualStr(a, b) {
    if (typeof a !== 'string' || typeof b !== 'string') return false
    if (a.length !== b.length) return false
    let diff = 0
    for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i)
    return diff === 0
  }

  function localSyncView() {
    // 以前这里是硬编码的 0，界面上永远是"0 会话 / 0 事件"，看起来像插件没干活。
    // 现在按缓存里的 manifest 统计真实条数（没有 manifest 的会话读本地日志）。
    let events = 0
    for (const entry of manifestCache.values()) {
      // 缓存里存的是 { headerId, entries }，条数在 entries 上；旧字段 count 兼容一下。
      const count = entry && Array.isArray(entry.entries) ? entry.entries.length : (entry && entry.count)
      events += Number(count) || 0
    }
    return {
      status: !ready ? '同步引擎不可用' : disposed ? 'disposed' : 'M2：会话事件实时同步 + 增量补齐（v2 校验门）',
      ready,
      sessionCount: manifestCache.size,
      eventCount: events,
      tombstoneCount: 0,
      quarantined: rejectedSessions.size,
      validator: validatorState,
      rejectedSessions: [...rejectedSessions],
      corruptSessions: [...corruptLogs],
      backups: backedUpSessions.size,
      backoff: [...rejectBackoff.entries()].map(([sessionId, until]) => ({ sessionId, until })),
      conflicts: Object.fromEntries(conflictSessions),
      activity: [...presence.entries()].map(([deviceId, frame]) => ({
        deviceId, sessionId: frame.sessionId, running: frame.running, at: frame.at,
      })),
      workspaceState: {
        rev: Number(state.workspaceRev) || 0,
        key: lastWorkspaceKey ? lastWorkspaceKey.slice(0, 16) : '',
        lastPushAt: lastWorkspacePushAt,
        primary: localIsPrimary(),
      },
      lastSyncAt,
      stage: { mode: stageMode(), workspace: env.stage ? env.stage.workspace : null, source: env.stage ? env.stage.source : 'default' },
    }
  }

  if (ready) {
    try {
      disposers.push(ctx.on('session/event', onSessionEvent))
      disposers.push(ctx.on('session/created', onSessionCreated))
      disposers.push(ctx.on('workspace/session-archived', onSessionArchived))
      disposers.push(ctx.on('agent/status', (first, second) => {
        try { onAgentStatus(first, second) } catch {}
      }))
    } catch {}
    syncTimer = setInterval(() => {
      syncAllOnlinePeers()
    }, RECONNECT_MS)
    if (syncTimer && typeof syncTimer.unref === 'function') syncTimer.unref()
    // 损坏日志要抢在 DSH 自动恢复上次的会话之前修好；一旦会话变 live 就改不动了，
    // 所以在启动头半分钟里多试几次。重置只补做一次。
    let resetsDone = false
    const runStartupRepair = () => {
      repairKnownCorruptSessions()
        .catch(() => {})
        .finally(() => {
          if (resetsDone) return
          resetsDone = true
          applyPendingResets().catch(() => {})
        })
    }
    for (const delay of [0, 300, 1200, 3000, 8000, 20000]) {
      const timer = setTimeout(runStartupRepair, delay)
      if (timer && typeof timer.unref === 'function') timer.unref()
    }
    initialSyncTimer = setTimeout(() => {
      syncAllOnlinePeers()
    }, 800)
    if (initialSyncTimer && typeof initialSyncTimer.unref === 'function') initialSyncTimer.unref()
    workspaceSyncTimer = setInterval(() => {
      workspaceStateTick(false).catch(() => {})
    }, 1500)
    if (workspaceSyncTimer && typeof workspaceSyncTimer.unref === 'function') workspaceSyncTimer.unref()
    workspaceInitialTimer = setTimeout(() => {
      workspaceStateTick(true).catch(() => {})
    }, 3000)
    if (workspaceInitialTimer && typeof workspaceInitialTimer.unref === 'function') workspaceInitialTimer.unref()
    deleteScanInitialTimer = setTimeout(() => {
      deleteScanTick(false).catch(() => {})
    }, 45000)
    if (deleteScanInitialTimer && typeof deleteScanInitialTimer.unref === 'function') deleteScanInitialTimer.unref()
    deleteScanTimer = setInterval(() => {
      deleteScanTick(false).catch(() => {})
    }, DELETE_SCAN_MS)
    if (deleteScanTimer && typeof deleteScanTimer.unref === 'function') deleteScanTimer.unref()
    // 待重置的会话：不再"等到下次启动"。会话一退出、冷静期一过就补做，
    // 做完立刻触发一次同步，让对端内容马上补进来。
    pendingResetTimer = setInterval(() => {
      const pending = loadPendingResets()
      if (!Object.keys(pending).length) return
      applyPendingResets()
        .then((applied) => { if (applied > 0) syncAllOnlinePeers() })
        .catch(() => {})
    }, 10000)
    if (pendingResetTimer && typeof pendingResetTimer.unref === 'function') pendingResetTimer.unref()
    classifyTimer = setInterval(() => {
      autoClassifySessions().catch(() => {})
    }, AUTO_CLASSIFY_INTERVAL_MS)
    if (classifyTimer && typeof classifyTimer.unref === 'function') classifyTimer.unref()
    classifyInitialTimer = setTimeout(() => {
      autoClassifySessions().catch(() => {})
    }, 2000)
    if (classifyInitialTimer && typeof classifyInitialTimer.unref === 'function') classifyInitialTimer.unref()
    relocateTimer = setInterval(() => {
      autoRelocateSessions().catch(() => {})
    }, AUTO_RELOCATE_INTERVAL_MS)
    if (relocateTimer && typeof relocateTimer.unref === 'function') relocateTimer.unref()
    relocateInitialTimer = setTimeout(() => {
      autoRelocateSessions().catch(() => {})
    }, 4000)
    if (relocateInitialTimer && typeof relocateInitialTimer.unref === 'function') relocateInitialTimer.unref()
  }

  function dispose() {
    if (disposed) return
    disposed = true
    try { if (syncTimer) clearInterval(syncTimer) } catch {}
    syncTimer = null
    try { if (initialSyncTimer) clearTimeout(initialSyncTimer) } catch {}
    initialSyncTimer = null
    try { if (workspaceSyncTimer) clearInterval(workspaceSyncTimer) } catch {}
    workspaceSyncTimer = null
    try { if (workspaceInitialTimer) clearTimeout(workspaceInitialTimer) } catch {}
    workspaceInitialTimer = null
    try { if (deleteScanTimer) clearInterval(deleteScanTimer) } catch {}
    deleteScanTimer = null
    try { if (pendingResetTimer) clearInterval(pendingResetTimer) } catch {}
    pendingResetTimer = null
    try { if (deleteScanInitialTimer) clearTimeout(deleteScanInitialTimer) } catch {}
    deleteScanInitialTimer = null
    try { if (classifyTimer) clearInterval(classifyTimer) } catch {}
    classifyTimer = null
    try { if (classifyInitialTimer) clearTimeout(classifyInitialTimer) } catch {}
    classifyInitialTimer = null
    try { if (relocateTimer) clearInterval(relocateTimer) } catch {}
    relocateTimer = null
    try { if (relocateInitialTimer) clearTimeout(relocateInitialTimer) } catch {}
    relocateInitialTimer = null
    for (const timer of notifyTimers.values()) { try { clearTimeout(timer) } catch {} }
    notifyTimers.clear()
    for (const timer of inboundTimers.values()) { try { clearTimeout(timer) } catch {} }
    inboundTimers.clear()
    for (const disposeOne of disposers) { try { disposeOne?.() } catch {} }
    disposers.length = 0
    if (env.onPeerOnline === onPeerBecameOnline) env.onPeerOnline = null
    try { env.engine.onDisposed?.() } catch {}
  }

  // 插件装载的最早期就同步修一次：这时 DSH 往往还没把"上次打开的对话"恢复成
  // live，而同步的 fs 操作会把主线程占住，DSH 的恢复流程不会读到写一半的文件。
  try {
    if (Object.keys(loadCorruptSessions()).length) repairKnownCorruptSessions()
  } catch {}

  // 退出兜底：进程退出前会话文件已经关闭，再修一次，保证下次启动读到的就是干净的日志。
  const repairOnExit = () => {
    try {
      for (const sessionId of Object.keys(loadCorruptSessions())) {
        try {
          const result = repairStoredLog(sessionId, true)
          if (result && result.ok && result.repaired) clearCorruptSession(sessionId)
        } catch {}
      }
    } catch {}
  }
  process.__rpRepairOnExit = repairOnExit
  if (!process.__rpExitHooked) {
    process.__rpExitHooked = true
    process.once('exit', () => {
      try {
        const fn = process.__rpRepairOnExit
        if (typeof fn === 'function') fn()
      } catch {}
    })
  }

  return { ready, peerRoutes: peerRoutes(), serveSeedFile, localSyncView, applyRemote, presence, dispose, repairStoredLog }

  // --- internal helpers below are hoisted; keep the public return above ---
  function _unused() {}
}
