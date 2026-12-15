/** Remote Plus 操作权锁（M5）
 * 全局单写者：同一时刻只有一台设备持有“操作权”。
 * - 仲裁：主设备 > 加入时间早 > 设备 ID 字典序；不打断（持有者操作完成前不释放）
 * - 租约：持有者每 3s 心跳，10s 无心跳视为释放（设备掉线兜底）
 * - 触发：本机 agent/status 进入 running 时申请；回到 idle 时释放
 * - 排队：申请失败（他人持有）时进入等待，对方释放后自动重试
 */

const ACQUIRE_WINDOW_MS = 1500
const HEARTBEAT_MS = 3000
const LEASE_MS = 10000
const RETRY_MS = 2000

export function createLockEngine(ctx, state, env) {
  const lock = { holder: null, holderName: null, since: 0, lastBeat: 0 }
  const contenders = new Map() // deviceId -> { key: [a,b], at }
  let myPending = false
  let myHolding = false
  let running = false
  let heartbeatTimer = null
  let retryTimer = null
  let disposed = false
  const disposers = []

  function joinedAtOf(deviceId) {
    if (deviceId === state.device.id) return state.joinedAt || 0
    const peer = state.peers[deviceId]
    return peer ? (peer.joinedAt || 0) : 0
  }

  function nameOf(deviceId) {
    if (deviceId === state.device.id) return state.device.name
    const peer = state.peers[deviceId]
    return peer ? peer.name : deviceId
  }

  /** 优先级键：[主设备?0:1, 加入顺序]；主设备离线时主设备仍优先（简单处理）。 */
  function priorityKey(deviceId) {
    if (deviceId === state.primaryId) return [0, 0, 0]
    const order = [state.device.id, ...Object.keys(state.peers)]
      .filter((v, i, a) => a.indexOf(v) === i)
      .sort((a, b) => (joinedAtOf(a) - joinedAtOf(b)) || String(a).localeCompare(String(b)))
    const index = order.indexOf(deviceId)
    return [1, index === -1 ? 999 : index, deviceId]
  }

  function keyLess(a, b) {
    for (let i = 0; i < 3; i++) {
      if (a[i] !== b[i]) return a[i] < b[i]
    }
    return false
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

  function broadcast(path, body) {
    const targets = Object.values(state.peers).filter((p) => p.ip && env.onlinePeers.has(p.id))
    return Promise.all(targets.map(async (p) => {
      await env.requestJson({
        ip: p.ip, port: env.port, path, method: 'POST',
        body: { ...body, auth: syncAuth() }, timeoutMs: 4000,
      })
    }))
  }

  function stopHeartbeat() {
    if (heartbeatTimer) { clearInterval(heartbeatTimer); heartbeatTimer = null }
  }

  function startHeartbeat() {
    stopHeartbeat()
    heartbeatTimer = setInterval(() => {
      if (!myHolding || disposed) return stopHeartbeat()
      lock.lastBeat = Date.now()
      broadcast('/rp/v1/lock/heartbeat', { holder: state.device.id }).catch(() => {})
    }, HEARTBEAT_MS)
  }

  async function acquire() {
    if (disposed || myHolding) return
    if (lock.holder && lock.holder !== state.device.id && Date.now() - lock.lastBeat < LEASE_MS) {
      // 他人持有中：排队等待
      myPending = true
      scheduleRetry()
      return
    }
    myPending = true
    contenders.clear()
    contenders.set(state.device.id, { key: priorityKey(state.device.id), at: Date.now() })
    await broadcast('/rp/v1/lock/acquire', { key: priorityKey(state.device.id) })
    setTimeout(() => settle(), ACQUIRE_WINDOW_MS)
  }

  function settle() {
    if (disposed) return
    let winner = null
    let best = null
    for (const [deviceId, entry] of contenders) {
      if (!best || keyLess(entry.key, best)) { best = entry.key; winner = deviceId }
    }
    contenders.clear()
    if (winner === state.device.id) {
      myHolding = true
      myPending = false
      lock.holder = state.device.id
      lock.holderName = state.device.name
      lock.since = Date.now()
      lock.lastBeat = Date.now()
      startHeartbeat()
      broadcast('/rp/v1/lock/hold', { holder: state.device.id }).catch(() => {})
      env.log('已取得操作权')
    } else if (winner) {
      myPending = true
      lock.holder = winner
      lock.holderName = nameOf(winner)
      lock.since = Date.now()
      lock.lastBeat = Date.now()
      scheduleRetry()
    }
  }

  function scheduleRetry() {
    if (retryTimer || disposed) return
    retryTimer = setTimeout(() => {
      retryTimer = null
      if (!running || myHolding) { myPending = false; return }
      acquire()
    }, RETRY_MS)
  }

  function release() {
    myHolding = false
    stopHeartbeat()
    if (lock.holder === state.device.id) {
      lock.holder = null
      lock.holderName = null
      broadcast('/rp/v1/lock/release', {}).catch(() => {})
    }
    if (retryTimer) { clearTimeout(retryTimer); retryTimer = null }
    myPending = false
  }

  function onAgentStatus(first, second) {
    if (disposed) return
    const payload = first && first.agent ? first : (second && second.agent ? second : null)
    if (!payload || !payload.agent) return
    const nextRunning = payload.status === 'running'
    if (nextRunning === running) return
    running = nextRunning
    if (running) {
      if (!myHolding) acquire()
    } else {
      release()
    }
  }

  const peerRoutes = {
    acquire(body) {
      const from = verifyAuth(body)
      if (!from) return { ok: false, reason: 'bad-auth' }
      // 当前持有者操作中（不打断）：拒绝并告知
      if (lock.holder && lock.holder !== state.device.id && Date.now() - lock.lastBeat < LEASE_MS) {
        return { ok: true, denied: true, holder: lock.holder }
      }
      if (lock.holder === state.device.id && myHolding) {
        return { ok: true, denied: true, holder: state.device.id }
      }
      contenders.set(from, { key: body.key || priorityKey(from), at: Date.now() })
      return { ok: true, contested: true }
    },
    hold(body) {
      const from = verifyAuth(body)
      if (!from) return { ok: false, reason: 'bad-auth' }
      if (!myHolding || lock.holder === state.device.id) {
        lock.holder = from
        lock.holderName = nameOf(from)
        lock.since = Date.now()
        lock.lastBeat = Date.now()
      }
      myPending = false
      return { ok: true }
    },
    heartbeat(body) {
      const from = verifyAuth(body)
      if (!from) return { ok: false, reason: 'bad-auth' }
      if (lock.holder === from) lock.lastBeat = Date.now()
      return { ok: true }
    },
    release(body) {
      const from = verifyAuth(body)
      if (!from) return { ok: false, reason: 'bad-auth' }
      if (lock.holder === from || !lock.holder) {
        lock.holder = null
        lock.holderName = null
        myPending = false
        if (retryTimer) { clearTimeout(retryTimer); retryTimer = null }
        if (running && !myHolding) acquire()
      }
      return { ok: true }
    },
  }

  // 租约过期兜底
  const leaseTimer = setInterval(() => {
    if (disposed) return
    if (lock.holder && lock.holder !== state.device.id && Date.now() - lock.lastBeat >= LEASE_MS) {
      lock.holder = null
      lock.holderName = null
      if (running && !myHolding) acquire()
    }
  }, 3000)
  disposers.push(() => clearInterval(leaseTimer))

  // 本机回合状态 → 自动申请/释放
  disposers.push(ctx.on('agent/status', (first, second) => {
    try { onAgentStatus(first, second) } catch { /* ignore */ }
  }))

  function localView() {
    const expired = lock.holder && lock.holder !== state.device.id && Date.now() - lock.lastBeat >= LEASE_MS
    return {
      holder: expired ? null : lock.holder,
      holderName: expired ? null : lock.holderName,
      myPending,
      myHolding,
    }
  }

  return {
    peerRoutes,
    localView,
    dispose() {
      disposed = true
      release()
      for (const dispose of disposers) { try { dispose() } catch { /* ignore */ } }
    },
  }
}
