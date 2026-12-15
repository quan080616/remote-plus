/**
 * Tailscale 检测与自动安装。
 *
 * 设计原则：
 * - 每次启动先检测系统里是否已存在 Tailscale 可执行文件；已安装则绝不
 *   重复安装（只更新状态，后续登录由用户自己决定）。
 * - 未安装时按平台尝试自动安装；不自动执行 `tailscale up`/登录。
 */
import { execFile } from 'node:child_process'
import { createWriteStream, existsSync, mkdirSync, statSync } from 'node:fs'
import { get as httpsGet } from 'node:https'
import { dirname, join } from 'node:path'
import { tmpdir } from 'node:os'

function run(command, args, options = {}) {
  return new Promise((resolve) => {
    execFile(command, args, {
      timeout: options.timeout ?? 120000,
      windowsHide: true,
      maxBuffer: options.maxBuffer ?? 4 * 1024 * 1024,
      ...options,
    }, (error, stdout, stderr) => {
      resolve({
        ok: !error,
        code: error && typeof error.code === 'number' ? error.code : (error ? 1 : 0),
        stdout: String(stdout || ''),
        stderr: String(stderr || ''),
        error: error ? String(error.message || error) : null,
      })
    })
  })
}

function firstLine(text) {
  return String(text || '').split(/\r?\n/).map((line) => line.trim()).find(Boolean) || ''
}

export async function detectTailscale() {
  const platform = process.platform
  const candidates = []
  if (platform === 'win32') {
    const programFiles = process.env.ProgramFiles || 'C:\\Program Files'
    const programFilesX86 = process.env['ProgramFiles(x86)'] || 'C:\\Program Files (x86)'
    const localAppData = process.env.LOCALAPPDATA || ''
    candidates.push(join(programFiles, 'Tailscale', 'tailscale.exe'))
    candidates.push(join(programFilesX86, 'Tailscale', 'tailscale.exe'))
    if (localAppData) candidates.push(join(localAppData, 'Tailscale', 'tailscale.exe'))
    for (const candidate of candidates) {
      if (existsSync(candidate)) return { installed: true, path: candidate }
    }
    const where = await run('where', ['tailscale.exe'], { timeout: 5000 })
    if (where.ok) {
      const path = firstLine(where.stdout)
      if (path) return { installed: true, path }
    }
    return { installed: false, path: null }
  }
  if (platform === 'darwin') {
    candidates.push(
      '/Applications/Tailscale.app/Contents/MacOS/Tailscale',
      '/Applications/Tailscale.app',
      '/usr/local/bin/tailscale',
      '/opt/homebrew/bin/tailscale',
    )
  } else {
    candidates.push('/usr/bin/tailscale', '/usr/sbin/tailscale', '/snap/bin/tailscale')
  }
  for (const candidate of candidates) {
    if (existsSync(candidate)) return { installed: true, path: candidate }
  }
  const which = await run('sh', ['-c', 'command -v tailscale'], { timeout: 5000 })
  if (which.ok) {
    const path = firstLine(which.stdout)
    if (path) return { installed: true, path }
  }
  return { installed: false, path: null }
}

function downloadFile(url, dest, redirects = 0) {
  return new Promise((resolve, reject) => {
    const req = httpsGet(url, { timeout: 60000 }, (res) => {
      const status = res.statusCode || 0
      if (status >= 300 && status < 400 && res.headers.location && redirects < 5) {
        res.resume()
        const next = new URL(res.headers.location, url).toString()
        downloadFile(next, dest, redirects + 1).then(resolve, reject)
        return
      }
      if (status !== 200) {
        res.resume()
        reject(new Error('download-http-' + status))
        return
      }
      mkdirSync(dirname(dest), { recursive: true })
      const file = createWriteStream(dest)
      res.pipe(file)
      file.on('finish', () => file.close(() => resolve(dest)))
      file.on('error', reject)
      res.on('error', reject)
    })
    req.on('timeout', () => { req.destroy(new Error('download-timeout')) })
    req.on('error', reject)
  })
}

function getText(url, redirects = 0) {
  return new Promise((resolve, reject) => {
    const req = httpsGet(url, { timeout: 30000 }, (res) => {
      const status = res.statusCode || 0
      if (status >= 300 && status < 400 && res.headers.location && redirects < 5) {
        res.resume()
        getText(new URL(res.headers.location, url).toString(), redirects + 1).then(resolve, reject)
        return
      }
      if (status !== 200) {
        res.resume()
        reject(new Error('http-' + status))
        return
      }
      let body = ''
      res.setEncoding('utf8')
      res.on('data', (chunk) => { body += chunk })
      res.on('end', () => resolve(body))
      res.on('error', reject)
    })
    req.on('timeout', () => { req.destroy(new Error('http-timeout')) })
    req.on('error', reject)
  })
}

async function waitForInstalled(timeoutMs = 90000) {
  const deadline = Date.now() + timeoutMs
  let last = await detectTailscale()
  while (!last.installed && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 2000))
    last = await detectTailscale()
  }
  return last
}

export async function installTailscale(options = {}) {
  const log = typeof options.log === 'function' ? options.log : () => {}
  const current = await detectTailscale()
  if (current.installed) return { ok: true, already: true, method: 'existing', path: current.path }

  let method = null
  let lastError = null

  if (process.platform === 'win32') {
    // 优先使用 winget（很多 Windows 10/11 自带，静默安装并处理 UAC）
    const whereWinget = await run('where', ['winget.exe'], { timeout: 8000 })
    const winget = whereWinget.ok ? firstLine(whereWinget.stdout) : ''
    if (winget) {
      log('Tailscale 未安装，尝试通过 winget 自动安装…')
      const result = await run(winget, [
        'install', '--id', 'Tailscale.Tailscale', '--exact', '--silent',
        '--accept-package-agreements', '--accept-source-agreements',
      ], { timeout: 15 * 60 * 1000, maxBuffer: 16 * 1024 * 1024 })
      if (result.ok) {
        const after = await waitForInstalled()
        if (after.installed) return { ok: true, already: false, method: 'winget', path: after.path }
        lastError = 'winget-finished-but-not-detected'
      } else {
        lastError = 'winget: ' + (result.stderr || result.stdout || result.error || 'failed').slice(0, 400)
        log('winget 自动安装 Tailscale 失败：', lastError)
      }
    }
    // 回退：从官方 stable 页面解析当前版本的 MSI，静默安装（非管理员会触发一次 UAC 确认）
    try {
      const msi = join(tmpdir(), 'tailscale-setup-latest.msi')
      const page = await getText('https://pkgs.tailscale.com/stable/')
      const arch = process.arch === 'arm64' ? 'arm64' : process.arch === 'ia32' ? 'x86' : 'amd64'
      const match = page.match(new RegExp(`tailscale-setup-\\d+\\.\\d+\\.\\d+-${arch}\\.msi`))
      if (!match) throw new Error('installer-link-not-found')
      const msiUrl = new URL(match[0], 'https://pkgs.tailscale.com/stable/').toString()
      log('下载 Tailscale 官方安装包：', msiUrl)
      await downloadFile(msiUrl, msi)
      const size = existsSync(msi) ? statSync(msi).size : 0
      if (size < 1024 * 1024) throw new Error('installer-download-invalid')
      method = 'msi'
      log('执行 Tailscale 安装程序…')
      const psPath = msi.replace(/'/g, "''")
      const script = `$p = Start-Process -FilePath 'msiexec.exe' -ArgumentList @('/i', '"${psPath}"', '/qn', '/norestart') -Verb RunAs -Wait -PassThru; exit $p.ExitCode`
      const result = await run('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', script], { timeout: 15 * 60 * 1000 })
      if (result.ok) {
        const after = await waitForInstalled()
        if (after.installed) return { ok: true, already: false, method: 'msi', path: after.path }
        lastError = 'msi-finished-but-not-detected'
      } else {
        lastError = 'msi: ' + (result.stderr || result.stdout || result.error || 'failed').slice(0, 400)
      }
    } catch (error) {
      lastError = 'msi: ' + String(error && error.message || error)
    }
  } else if (process.platform === 'darwin') {
    const whereBrew = await run('sh', ['-c', 'command -v brew'], { timeout: 5000 })
    const brew = whereBrew.ok ? firstLine(whereBrew.stdout) : ''
    if (brew) {
      log('Tailscale 未安装，尝试通过 Homebrew 自动安装…')
      const result = await run(brew, ['install', '--cask', 'tailscale'], { timeout: 20 * 60 * 1000, maxBuffer: 16 * 1024 * 1024 })
      if (result.ok) {
        const after = await waitForInstalled()
        if (after.installed) return { ok: true, already: false, method: 'brew', path: after.path }
        lastError = 'brew-finished-but-not-detected'
      } else {
        lastError = 'brew: ' + (result.stderr || result.stdout || result.error || 'failed').slice(0, 400)
      }
    } else {
      lastError = 'brew-not-found'
    }
  } else if (process.platform === 'linux') {
    const shellCmd = 'curl -fsSL https://tailscale.com/install.sh | sh'
    try {
      const isRoot = typeof process.getuid === 'function' && process.getuid() === 0
      if (isRoot) {
        log('Tailscale 未安装，尝试通过官方脚本自动安装…')
        method = 'install.sh'
        const result = await run('sh', ['-c', shellCmd], { timeout: 20 * 60 * 1000, maxBuffer: 16 * 1024 * 1024 })
        if (result.ok) {
          const after = await waitForInstalled()
          if (after.installed) return { ok: true, already: false, method, path: after.path }
          lastError = 'script-finished-but-not-detected'
        } else {
          lastError = 'install-sh: ' + (result.stderr || result.stdout || result.error || 'failed').slice(0, 400)
        }
      } else {
        const pkexec = await run('sh', ['-c', 'command -v pkexec'], { timeout: 5000 })
        if (pkexec.ok) {
          log('Tailscale 未安装，尝试通过 pkexec 运行官方安装脚本…')
          method = 'pkexec-install.sh'
          const result = await run('pkexec', ['sh', '-c', shellCmd], { timeout: 20 * 60 * 1000, maxBuffer: 16 * 1024 * 1024 })
          if (result.ok) {
            const after = await waitForInstalled()
            if (after.installed) return { ok: true, already: false, method, path: after.path }
            lastError = 'pkexec-finished-but-not-detected'
          } else {
            lastError = 'pkexec: ' + (result.stderr || result.stdout || result.error || 'failed').slice(0, 400)
          }
        } else {
          const sudo = await run('sudo', ['-n', 'true'], { timeout: 5000 })
          if (sudo.ok) {
            log('Tailscale 未安装，尝试通过 sudo 运行官方安装脚本…')
            method = 'sudo-install.sh'
            const result = await run('sudo', ['sh', '-c', shellCmd], { timeout: 20 * 60 * 1000, maxBuffer: 16 * 1024 * 1024 })
            if (result.ok) {
              const after = await waitForInstalled()
              if (after.installed) return { ok: true, already: false, method, path: after.path }
              lastError = 'sudo-finished-but-not-detected'
            } else {
              lastError = 'sudo: ' + (result.stderr || result.stdout || result.error || 'failed').slice(0, 400)
            }
          } else {
            lastError = 'root-or-pkexec-required'
          }
        }
      }
    } catch (error) {
      lastError = 'linux: ' + String(error && error.message || error)
    }
  } else {
    lastError = 'unsupported-platform'
  }

  const after = await detectTailscale()
  if (after.installed) return { ok: true, already: false, method: method || 'unknown', path: after.path }
  return { ok: false, already: false, error: lastError || 'tailscale-install-failed' }
}
