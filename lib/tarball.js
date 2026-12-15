/** 自发布打包：把本插件目录打成 npm 格式的 tar.gz（package/ 前缀），
 * 供其他设备通过 HTTP 直接下载安装。只包含 files 清单里的文件。
 */

import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs'
import { dirname, join, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import { gunzipSync, gzipSync } from 'node:zlib'

// tarball.js 位于 <bundle>/lib/ 下：上两级即 bundle 根目录
const PACKAGE_DIR = dirname(dirname(fileURLToPath(import.meta.url)))

function readManifest() {
  try {
    return JSON.parse(readFileSync(join(PACKAGE_DIR, 'package.json'), 'utf8'))
  } catch {
    return null
  }
}

function matchPattern(rel, pattern) {
  // 无通配符：目录（含其下所有文件）或精确文件
  if (!pattern.includes('*')) {
    return rel === pattern || rel.startsWith(pattern + '/')
  }
  // 简单 glob：* 匹配文件名任意字符（不跨目录）
  const parts = rel.split('/')
  const pats = pattern.split('/')
  if (pats.length !== parts.length) return false
  for (let i = 0; i < parts.length; i++) {
    const p = pats[i]
    if (p === '*') continue
    if (p.startsWith('*.')) {
      if (!parts[i].endsWith(p.slice(1))) return false
      continue
    }
    if (p !== parts[i]) return false
  }
  return true
}

function collectFiles(manifest) {
  const files = (manifest && Array.isArray(manifest.files)) ? manifest.files : []
  const out = []
  // docs/ 只放行白名单：历史上有人中文名被误解码，留下了一个名字是双重乱码的旧版
  // 说明（内容是 v0.5.0），它会被云同步/编辑器反复还原、删不干净，打包时别带上。
  // 以后新增文档，在这里加一行即可。
  const DOC_ALLOW = new Set(['DETAIL.md', '安装说明-双机测试.md'])
  const walk = (dir, rel) => {
    const entries = readdirSync(dir)
    for (const name of entries) {
      const full = join(dir, name)
      const r = rel ? `${rel}/${name}` : name
      const st = statSync(full)
      if (st.isDirectory()) {
        // 目录只有在其下存在匹配文件时才会被 tar 条目带上
        walk(full, r)
      } else if (st.isFile()) {
        const relPosix = r.split(sep).join('/')
        if (relPosix.startsWith('docs/') && !DOC_ALLOW.has(name)) continue
        if (relPosix === 'package.json' || files.some((p) => matchPattern(relPosix, p))) {
          out.push({ rel: relPosix, full, size: st.size, mtime: Math.floor(st.mtimeMs / 1000) })
        }
      }
    }
  }
  walk(PACKAGE_DIR, '')
  return out
}

/** 写一个 ustar 512 字节头。 */
function tarHeader(name, size, mtime, typeflag) {
  const header = Buffer.alloc(512)
  const nameBuf = Buffer.from(name, 'utf8')
  if (nameBuf.length > 100) throw new Error('name too long: ' + name)
  nameBuf.copy(header, 0)
  const mode = typeflag === '5' ? '0000755' : '0000644'
  Buffer.from(mode + '\0').copy(header, 100)
  Buffer.from('0000000\0').copy(header, 108) // uid
  Buffer.from('0000000\0').copy(header, 116) // gid
  header.write(size.toString(8).padStart(11, '0') + '\0', 124, 'ascii')
  header.write(mtime.toString(8).padStart(11, '0') + '\0', 136, 'ascii')
  header.fill(32, 148, 156) // chksum 空格
  header[156] = typeflag === '5' ? 0x35 : 0x30
  Buffer.from('ustar\0').copy(header, 257)
  Buffer.from('00').copy(header, 263)
  Buffer.from('dsh\0').copy(header, 265) // uname
  Buffer.from('dsh\0').copy(header, 297) // gname
  let sum = 0
  for (const byte of header) sum += byte
  header.write(sum.toString(8).padStart(6, '0') + '\0 ', 148, 'ascii')
  return header
}

function buildTar() {
  const manifest = readManifest()
  const files = collectFiles(manifest)
  const chunks = []
  // 目录条目：package/ 及其子目录
  const dirs = new Set()
  for (const file of files) {
    const parts = file.rel.split('/')
    for (let i = 0; i < parts.length; i++) {
      dirs.add(parts.slice(0, i).join('/'))
    }
  }
  for (const dir of [...dirs].sort()) {
    const name = dir ? `package/${dir}/` : 'package/'
    chunks.push(tarHeader(name, 0, Math.floor(Date.now() / 1000), '5'))
  }
  for (const file of files.sort((a, b) => a.rel.localeCompare(b.rel))) {
    chunks.push(tarHeader(`package/${file.rel}`, file.size, file.mtime, '0'))
    chunks.push(readFileSync(file.full))
    const pad = (512 - (file.size % 512)) % 512
    if (pad) chunks.push(Buffer.alloc(pad))
  }
  chunks.push(Buffer.alloc(1024)) // 两个空块结束
  return Buffer.concat(chunks)
}

let cached = null
let cachedAt = 0

// 最近一次成功打出的包。插件自己也可能是"被安装/被升级"的对象：
// 面板从 http://<本机>:25137/rp/v1/bundle.tgz 安装时，pnpm 会先卸载旧包再
// 回头拉这个 URL——此刻磁盘上的文件正好不在，现场打包会 ENOENT，对方就拿到
// 400 Bad Request（笔记本上就是这么失败的）。所以留一份内存副本兜底。
let lastGood = null

/** 返回 npm 格式 tar.gz（缓存 60s）。 */
export function bundleTarball() {
  const now = Date.now()
  if (!cached || now - cachedAt > 60000) {
    try {
      cached = gzipSync(buildTar(), { level: 9 })
      cachedAt = now
      lastGood = cached
    } catch (error) {
      if (!lastGood) throw error
      // 文件暂时不可读（正在被卸载/替换）：继续发上次的好包，版本号对不上时对端会拒绝，不会装坏
      return lastGood
    }
  }
  return cached
}

/** 读取 tarball 里 package/package.json 的版本号；不是合法包则返回 null。
 * 自动更新前用它核对“下到的包确实是邻居声称的那个版本”。 */
export function tarballVersion(buffer) {
  try {
    const tar = gunzipSync(buffer)
    let offset = 0
    while (offset + 512 <= tar.length) {
      const header = tar.subarray(offset, offset + 512)
      if (header.every((byte) => byte === 0)) break
      const name = header.subarray(0, 100).toString('utf8').replace(/\0.*$/, '')
      const rawSize = header.subarray(124, 136).toString('ascii').replace(/\0.*$/, '').trim()
      const size = parseInt(rawSize || '0', 8) || 0
      if (name.replace(/^\.\//, '') === 'package/package.json') {
        const body = tar.subarray(offset + 512, offset + 512 + size).toString('utf8')
        const version = JSON.parse(body).version
        return typeof version === 'string' ? version : null
      }
      offset += 512 + Math.ceil(size / 512) * 512
    }
    return null
  } catch {
    return null
  }
}
