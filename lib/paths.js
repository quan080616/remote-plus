/** Cross-device path mapping for workspaces, sessions and file sync.
 *  Devices can have different OS user names (e.g. C:\Users\quan0 vs C:\Users\zxq).
 *  Remote paths are mapped through the sender's home directory when provided,
 *  with a conservative fallback for older peers that do not send `home`.
 */
import { homedir } from 'node:os'
import { join } from 'node:path'

export function toSlash(value) {
  return String(value || '').replace(/\\/g, '/').replace(/\/+$/, '')
}

export function homeNative() {
  return homedir()
}

export function homeSlash() {
  return toSlash(homedir())
}

export function pathKey(value) {
  const p = toSlash(value)
  return process.platform === 'win32' ? p.toLowerCase() : p
}

function localFromRest(rest) {
  return rest ? join(homedir(), ...rest.split('/')) : homedir()
}

/** Map an absolute path from a peer into this machine's home directory. */
export function localizeRemotePath(remotePath, remoteHome) {
  if (typeof remotePath !== 'string' || !remotePath) return remotePath
  const p = toSlash(remotePath)
  const localHome = toSlash(homedir())
  const ci = process.platform === 'win32'
  const sameOrUnder = (value, root) => {
    const a = ci ? value.toLowerCase() : value
    const b = ci ? root.toLowerCase() : root
    return a === b || a.startsWith(b + '/')
  }
  if (sameOrUnder(p, localHome)) return remotePath

  const rh = toSlash(remoteHome)
  if (rh) {
    if (sameOrUnder(p, rh)) {
      if (p.length === rh.length) return homedir()
      return localFromRest(p.slice(rh.length + 1))
    }
  }

  // Older peers do not send `home`: infer a user-profile prefix.
  const win = p.match(/^[A-Za-z]:\/Users\/[^/]+(?:\/(.*))?$/)
  if (win) return localFromRest(win[1] || '')
  if (process.platform !== 'win32') {
    const unix = p.match(/^\/(?:Users|home)\/[^/]+(?:\/(.*))?$/)
    if (unix) return localFromRest(unix[1] || '')
  }
  return remotePath
}

/** Localize a session header's cwd without mutating the caller's object. */
export function localizeHeader(header, remoteHome) {
  if (!header || typeof header !== 'object' || typeof header.cwd !== 'string' || !header.cwd) return header
  const cwd = localizeRemotePath(header.cwd, remoteHome)
  return cwd && cwd !== header.cwd ? { ...header, cwd } : header
}
