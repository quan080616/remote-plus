const mod = await import(new URL('./lib/sync.js', import.meta.url).href)
const os = await import('node:os')
const fs = await import('node:fs')
const path = await import('node:path')
const crypto = await import('node:crypto')

function makeRegistry(order) {
  const orderIds = order.slice()
  const sessions = new Map(order.map((id) => [id, ['s1', 's2', 's3']]))
  return {
    async list() { return orderIds.map((id) => ({ id, path: 'C:/w/' + id, title: id, sessionIds: sessions.get(id).slice() })) },
    get(id) { return { id, sessionIds: sessions.get(id).slice() } },
    async insertBefore(id, beforeId) {
      const without = orderIds.filter((x) => x !== id)
      const at = beforeId === undefined ? without.length : without.indexOf(beforeId)
      if (at < 0) throw new Error('bad anchor')
      orderIds.length = 0
      orderIds.push(...without.slice(0, at), id, ...without.slice(at))
      return orderIds.slice()
    },
    async insertSessionBefore(wsId, sessionId, beforeId) {
      const arr = sessions.get(wsId)
      const without = arr.filter((x) => x !== sessionId)
      const at = beforeId === undefined ? without.length : without.indexOf(beforeId)
      arr.length = 0
      arr.push(...without.slice(0, at), sessionId, ...without.slice(at))
    },
    async archiveSession() {}, async unarchiveSession() {}, async pinSession() {}, async unpinSession() {},
    archivedSessionIds: [], pinnedSessionIds: [],
    async create() { throw new Error('no-create') },
  }
}

async function scenario(label, localId, primaryId, sender, rev, remoteOrder) {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'rp-order-'))
  process.env.DSH_HOME = home
  const registry = makeRegistry(['A', 'B', 'C', 'D'])
  const ctx = {
    get(name) {
      if (name === 'workspaceRegistry') return registry
      if (name === 'sessions') return { get: () => undefined, enter() {}, announce() {}, flush: async () => {} }
      if (name === 'sessionData') return { create: async () => { throw new Error('x') }, close: async () => {} }
      if (name === 'sessionPersistence') return { stat: async () => null, list: async () => [] }
      return undefined
    },
    on() { return () => {} },
  }
  const key = 'secret-key'
  const state = {
    device: { id: localId, name: localId }, primaryId, network: { key },
    peers: { 'dev-b': { ip: '10.0.0.2' }, 'dev-x': { ip: '10.0.0.3' }, 'peer-primary': { ip: '10.0.0.4' } }, workspaceRev: rev, workspaces: {},
  }
  const env = {
    port: 26137, onlinePeers: new Set(), stage: { mode: 'full' },
    macOf: (s) => crypto.createHmac('sha256', key).update(s).digest('base64url'),
    dshHome: home, log() {}, saveState() {},
    requestJson: async () => ({ status: 200, body: {} }),
  }
  const engine = mod.createSyncEngine(ctx, state, env)
  const body = {
    auth: { deviceId: sender, mac: env.macOf('sync:' + sender) },
    rev, primary: sender === primaryId,
    snapshot: { home, workspaces: remoteOrder.map((id) => ({ path: 'C:/w/' + id, title: id, sessionIds: [] })), archivedSessionIds: [], pinnedSessionIds: [] },
  }
  const res = await engine.peerRoutes['workspace-state'](body)
  const orderAfter = (await registry.list()).map((w) => w.id)
  console.log(JSON.stringify({ label, res, orderAfter, rev: state.workspaceRev }))
}

await scenario('primary order authoritative', 'me', 'peer-primary', 'peer-primary', 5, ['D', 'C', 'B', 'A'])
await scenario('non-primary cannot reorder', 'me', 'peer-primary', 'dev-x', 20, ['D', 'A', 'B', 'C'])
await scenario('local primary ignores remote reorder', 'me', 'me', 'dev-b', 99, ['D', 'A', 'B', 'C'])
