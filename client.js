window.__ModuleLoader__.load({
  id: '@local/remote-plus',
  factory(require) {
    const React = require('react')
    let createPortal = null
    try { createPortal = require('react-dom').createPortal } catch (_error) { createPortal = null }
    const h = React.createElement
    const { useState, useEffect, useRef, useCallback } = React

    const CSS = [
      '.rp-root{display:inline-flex;align-items:center}',
      '.rp-btn{display:inline-flex;align-items:center;justify-content:center;width:28px;height:28px;padding:0;border-radius:8px;border:1px solid transparent;background:transparent;color:var(--dsw-alias-fg-muted,#6b7280);cursor:pointer}',
      '.rp-btn:hover{background:var(--dsw-alias-bg-hover,rgba(0,0,0,.06));color:var(--dsw-alias-fg,#111827)}',
      '.rp-panel{position:fixed;z-index:9999;width:340px;max-height:70vh;overflow:auto;background:var(--dsw-alias-bg-container,#fff);border:1px solid var(--dsw-alias-border,#e5e7eb);border-radius:12px;box-shadow:0 8px 28px rgba(0,0,0,.14);font-size:13px;color:var(--dsw-alias-fg,#111827);padding:12px;box-sizing:border-box}',
      '.rp-head{display:flex;align-items:center;justify-content:space-between;margin-bottom:6px}',
      '.rp-close{border:none;background:transparent;color:inherit;font-size:18px;line-height:1;cursor:pointer;padding:2px 6px;border-radius:6px}',
      '.rp-close:hover{background:var(--dsw-alias-bg-hover,rgba(0,0,0,.06))}',
      '.rp-section{margin-top:10px}',
      '.rp-title{font-weight:600;margin:0 0 4px}',
      '.rp-row{display:flex;align-items:center;gap:6px;padding:4px 2px;min-height:26px}',
      '.rp-name{font-weight:500;max-width:120px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}',
      '.rp-dot{width:8px;height:8px;border-radius:50%;background:#9ca3af;flex:none}',
      '.rp-dot.on{background:#22c55e}',
      '.rp-badge{font-size:11px;padding:1px 6px;border-radius:999px;background:rgba(59,130,246,.14);color:#2563eb;white-space:nowrap}',
      '.rp-muted{color:var(--dsw-alias-fg-muted,#6b7280);font-size:12px}',
      '.rp-warn{color:#b45309;font-size:12px;margin-bottom:4px}',
      '.rp-btn2{font-size:12px;padding:3px 8px;border-radius:6px;border:1px solid var(--dsw-alias-border,#d1d5db);background:transparent;cursor:pointer;color:inherit;white-space:nowrap}',
      '.rp-btn2:hover{background:var(--dsw-alias-bg-hover,rgba(0,0,0,.06))}',
      '.rp-btn2.danger{color:#dc2626}',
      '.rp-btn2:disabled{opacity:.5;cursor:default}',
      '.rp-input{flex:1;min-width:0;font-size:12px;padding:4px 8px;border-radius:6px;border:1px solid var(--dsw-alias-border,#d1d5db);background:transparent;color:inherit;box-sizing:border-box}',
      '.rp-banner{display:flex;align-items:center;gap:8px;padding:8px 12px;margin:4px 0;border-radius:8px;background:rgba(245,158,11,.12);border:1px solid rgba(245,158,11,.35);color:#b45309;font-size:12px}',
    ].join('')

    function Icon() {
      return h('svg', { viewBox: '0 0 24 24', width: 17, height: 17, 'aria-hidden': true, fill: 'none' }, [
        h('rect', { x: 3, y: 5, width: 8, height: 6, rx: 1.5, fill: 'currentColor' }),
        h('rect', { x: 13, y: 13, width: 8, height: 6, rx: 1.5, fill: 'currentColor' }),
        h('path', { d: 'M7 11 v2.5 h6', stroke: 'currentColor', strokeWidth: 1.6, strokeLinecap: 'round' }),
      ])
    }

    function copyText(text) {
      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).catch(() => fallbackCopy(text))
      } else {
        fallbackCopy(text)
      }
    }
    function fallbackCopy(text) {
      const ta = document.createElement('textarea')
      ta.value = text
      document.body.appendChild(ta)
      ta.select()
      try { document.execCommand('copy') } catch (_error) { /* ignore */ }
      document.body.removeChild(ta)
    }

    function panelStyle(anchor) {
      if (!anchor) return { right: 12, bottom: 72 }
      const width = 340
      const left = Math.max(8, Math.min(anchor.right - width, window.innerWidth - width - 8))
      const bottom = Math.max(8, window.innerHeight - anchor.top + 10)
      return { left, bottom, width }
    }

    function JoinForm({ act, title, hint }) {
      const [code, setCode] = useState('')
      const [busy, setBusy] = useState(false)
      const [result, setResult] = useState(null)
      const submit = async () => {
        setBusy(true)
        setResult(null)
        try {
          const cleaned = code.trim().replace(/^rpnet:\/\//i, '').trim()
          const r = await act('/rp/api/join', { code: cleaned })
          setResult(r)
        } catch (error) {
          setResult({ ok: false, reason: '请求失败' })
        }
        setBusy(false)
      }
      const text = result
        ? (result.ok ? '已提交，等待主设备点"同意"…' : ({
            'no-network-found': '没找到这个网络（确认主设备在线且 Tailscale 已连接）',
            'tailscale-not-connected': 'Tailscale 未连接',
            'already-in-this-network': '已经在这个网络里了',
            'denied-by-primary': '主设备拒绝了申请',
            'approval-timeout': '等待审批超时',
            'join-failed': '无法联系主设备',
            'bad-code-format': '配对码格式不对',
          }[result.reason] || ('失败：' + (result.reason || '未知'))))
        : null
      return h('div', { className: 'rp-section' }, [
        h('div', { className: 'rp-title' }, title || '加入网络'),
        hint && h('div', { className: 'rp-muted', style: { marginBottom: 4 } }, hint),
        h('div', { className: 'rp-row' }, [
          h('input', {
            className: 'rp-input', placeholder: '粘贴配对码', value: code,
            onChange: (e) => setCode(e.target.value),
          }),
          h('button', { className: 'rp-btn2', disabled: busy || !code.trim(), onClick: submit }, busy ? '…' : '申请加入'),
        ]),
        text && h('div', { className: 'rp-muted', style: { marginTop: 4 } }, text),
      ])
    }

    function QrToggle({ act }) {
      const [svg, setSvg] = useState(null)
      const [busy, setBusy] = useState(false)
      const toggle = async () => {
        if (svg) { setSvg(null); return }
        setBusy(true)
        try {
          const r = await act('/rp/api/qr', {})
          if (r && r.ok && r.svg) setSvg(r.svg)
        } catch (_error) { /* ignore */ }
        setBusy(false)
      }
      return h(React.Fragment, null, [
        h('button', { className: 'rp-btn2', onClick: toggle, disabled: busy }, svg ? '收起二维码' : '二维码'),
        svg && h('div', {
          style: { background: '#fff', padding: 8, borderRadius: 8, marginTop: 6, width: 150, height: 150, boxSizing: 'border-box' },
          dangerouslySetInnerHTML: { __html: svg },
        }),
      ])
    }

    function DeviceRow({ device, canGovern, act, thinking }) {
      const showPriority = device.label && device.label.indexOf('优先') >= 0
      const [editing, setEditing] = useState(false)
      const [draft, setDraft] = useState(device.name)
      const [saving, setSaving] = useState(false)
      const [confirming, setConfirming] = useState(null)
      const inputRef = useRef(null)
      useEffect(() => {
        if (editing && inputRef.current) {
          inputRef.current.focus()
          inputRef.current.select()
        }
      }, [editing])
      useEffect(() => {
        if (!editing) setDraft(device.name)
      }, [device.name, editing])
      const startRename = () => {
        setDraft(device.name)
        setConfirming(null)
        setEditing(true)
      }
      const cancelRename = () => {
        setDraft(device.name)
        setEditing(false)
      }
      const saveRename = async () => {
        const next = draft.trim()
        if (!next || next === device.name) {
          cancelRename()
          return
        }
        if (saving) return
        setSaving(true)
        try {
          await act('/rp/api/rename-device', { id: device.id, name: next })
        } catch (_error) { /* ignore */ }
        setSaving(false)
        setEditing(false)
      }
      const confirmAction = () => {
        const action = confirming
        setConfirming(null)
        if (action === 'kick') act('/rp/api/kick', { id: device.id })
        if (action === 'transfer') act('/rp/api/transfer', { id: device.id })
      }
      const confirmText = confirming === 'kick'
        ? '确定把「' + device.name + '」踢下线？对方需要重新配对。'
        : '确定把主设备转让给「' + device.name + '」？'
      return h(React.Fragment, null, h('div', { className: 'rp-row' }, [
        h('span', { className: 'rp-dot' + (device.online ? ' on' : ''), title: device.online ? '在线' : '离线' }),
        editing
          ? h('input', {
              ref: inputRef, className: 'rp-input', 'aria-label': '设备名称',
              style: { flex: '0 1 130px', width: 130 },
              value: draft, maxLength: 64,
              onChange: (e) => setDraft(e.target.value),
              onKeyDown: (e) => {
                if (e.key === 'Enter') { e.preventDefault(); saveRename() }
                if (e.key === 'Escape') { e.stopPropagation(); cancelRename() }
              },
            })
          : h('span', { className: 'rp-name', title: device.name }, device.name),
        device.isSelf && h('span', { className: 'rp-badge' }, '本机'),
        device.isPrimary && !device.isSelf && h('span', { className: 'rp-badge' }, '主设备'),
        thinking && h('span', { className: 'rp-badge', style: { background: 'rgba(34,197,94,.14)', color: '#16a34a' } }, '思考中'),
        showPriority && h('span', { className: 'rp-muted' }, device.label),
        h('span', { className: 'rp-muted', style: { marginLeft: 'auto' } }, device.online ? '在线' : '离线'),
        (device.isSelf || canGovern) && !editing && h('button', { className: 'rp-btn2', title: '重命名', onClick: startRename }, '✎'),
        editing && h('button', { className: 'rp-btn2', title: '保存', disabled: saving, onClick: saveRename }, saving ? '…' : '保存'),
        editing && h('button', { className: 'rp-btn2', title: '取消', disabled: saving, onClick: cancelRename }, '取消'),
        !editing && !confirming && !device.isSelf && canGovern && h('button', {
          className: 'rp-btn2 danger', title: '强制该设备下线并吊销配对',
          onClick: () => setConfirming('kick'),
        }, '踢下线'),
        !editing && !confirming && !device.isSelf && canGovern && !device.isPrimary && h('button', {
          className: 'rp-btn2', title: '把主设备转让给该设备',
          onClick: () => setConfirming('transfer'),
        }, '设为主设备'),
      ]), confirming && h('div', { className: 'rp-row' }, [
        h('span', { className: 'rp-muted', style: { flex: 1 } }, confirmText),
        h('button', { className: 'rp-btn2 danger', onClick: confirmAction }, '确认'),
        h('button', { className: 'rp-btn2', onClick: () => setConfirming(null) }, '取消'),
      ]))
    }

    function renderBody(data, error, act) {
      if (error && !data) return h('div', { className: 'rp-warn' }, error)
      if (!data) return h('div', { className: 'rp-muted' }, '加载中…')
      const children = []
      if (error) children.push(h('div', { className: 'rp-warn', key: 'err' }, error))
      children.push(h('div', { className: 'rp-section', key: 'net' }, [
        h('div', { className: 'rp-title' }, '本机网络'),
        h('div', { className: 'rp-muted' }, (() => {
          const ts = data.tailscale || {}
          const install = ts.install || {}
          if (ts.connected) return 'Tailscale 已连接 · ' + ts.ip + ' · 同网设备 ' + (ts.devices || []).length + ' 台'
          if (ts.installed === false && install.status === 'installing') return 'Tailscale 未检测到，正在自动安装…（如系统弹出管理员确认请允许）'
          if (ts.installed === false && install.status === 'failed') return 'Tailscale 自动安装失败' + (install.error ? '：' + install.error : '') + '，请手动安装后登录'
          if (ts.installed === false) return 'Tailscale 未检测到，准备自动安装…'
          if (ts.installed === true) return 'Tailscale 已安装，尚未登录/连接（请登录你的 Tailscale 账号，登录账号由你选择）'
          return '正在检测 Tailscale…'
        })()),
      ]))
      if (data.installLink) {
        children.push(h('div', { className: 'rp-section', key: 'install' }, [
          h('div', { className: 'rp-title' }, '给另一台电脑安装本插件'),
          h('div', { className: 'rp-row' }, [
            h('input', { className: 'rp-input', readOnly: true, value: data.installLink, onFocus: (e) => e.target.select() }),
            h('button', { className: 'rp-btn2', onClick: () => copyText(data.installLink) }, '复制'),
          ]),
          h('div', { className: 'rp-muted' }, '在另一台电脑的 DSH 插件页用此链接安装（两台需在同一个 Tailscale 网络）'),
        ]))
      }
      if (data.publicInstallLink) {
        children.push(h('div', { className: 'rp-section', key: 'install-public' }, [
          h('div', { className: 'rp-title' }, '公网安装链接（对方无需先安装 Tailscale）'),
          h('div', { className: 'rp-row' }, [
            h('input', { className: 'rp-input', readOnly: true, value: data.publicInstallLink, onFocus: (e) => e.target.select() }),
            h('button', { className: 'rp-btn2', onClick: () => copyText(data.publicInstallLink) }, '复制'),
          ]),
          h('div', { className: 'rp-muted' }, '已检测到本机 Tailscale Funnel 反代到此插件；对方装好插件后会自动安装 Tailscale，登录由用户自行选择'),
        ]))
      }
      if (data.paired) {
        children.push(h('div', { className: 'rp-section', key: 'key' }, [
          h('div', { className: 'rp-title' }, '网络钥匙（配对码）'),
          h('div', { className: 'rp-row' }, [
            h('input', { className: 'rp-input', readOnly: true, value: data.network.code, onFocus: (e) => e.target.select() }),
            h('button', { className: 'rp-btn2', onClick: () => copyText(data.network.link) }, '复制'),
            h(QrToggle, { act }),
          ]),
        ]))
      }
      children.push(h(JoinForm, {
        key: 'join', act,
        title: data.paired ? '加入其他网络' : '加入网络',
        hint: data.paired ? '本机已在自己创建的网络中；加入其他网络将离开当前网络' : null,
      }))
      if (data.pending && data.pending.length > 0) {
        children.push(h('div', { className: 'rp-section', key: 'pending' }, [
          h('div', { className: 'rp-title' }, '待审批'),
          ...data.pending.map((p) => h('div', { className: 'rp-row', key: 'p-' + p.id }, [
            h('span', { className: 'rp-dot' }),
            h('span', { className: 'rp-name', title: p.name }, p.name),
            h('span', { className: 'rp-muted' }, p.ip || ''),
            data.canGovern
              ? h('button', { className: 'rp-btn2', onClick: () => act('/rp/api/approve', { id: p.id, approve: true }) }, '同意')
              : h('span', { className: 'rp-muted' }, '等待主设备审批'),
            data.canGovern && h('button', { className: 'rp-btn2 danger', onClick: () => act('/rp/api/approve', { id: p.id, approve: false }) }, '拒绝'),
          ])),
        ]))
      }
      children.push(h('div', { className: 'rp-section', key: 'devices' }, [
        h('div', { className: 'rp-title' }, '设备（' + data.devices.length + '）'),
        ...data.devices.map((d) => {
          const activity = ((data.sync && data.sync.activity) || []).find((a) => a.deviceId === d.id)
          return h(DeviceRow, { key: d.id, device: d, canGovern: data.canGovern, act, thinking: !!(activity && activity.running) })
        }),
      ]))
      children.push(h('div', { className: 'rp-section', key: 'lock' }, [
        h('div', { className: 'rp-title' }, '操作权'),
        data.sync && data.sync.lock && data.sync.lock.holder
          ? h('div', { className: 'rp-muted' }, '持有者：' + (data.sync.lock.holderName || data.sync.lock.holder))
          : h('div', { className: 'rp-muted' }, '空闲'),
        data.sync && data.sync.lock && data.sync.lock.myHolding && h('div', { className: 'rp-muted' }, '本机正在操作'),
        data.sync && data.sync.lock && data.sync.lock.myPending && h('div', { className: 'rp-muted' }, '本机已排队，等待操作权…'),
      ]))
      children.push(h('div', { className: 'rp-section', key: 'sync' }, [
        h('div', { className: 'rp-title' }, '同步'),
        h('div', { className: 'rp-muted' }, data.sync ? data.sync.status : '同步未启动'),
        data.sync && data.sync.ready && h('div', { className: 'rp-muted' },
          '会话 ' + data.sync.sessionCount + ' 个 · 事件 ' + data.sync.eventCount + ' 条（毫秒级实时推送）'),
        data.sync && data.sync.fileSync && data.sync.fileSync.ready && h('div', { className: 'rp-muted' },
          '文件镜像：工作区 ' + (data.sync.fileSync.workspaces || []).length + ' 个 · 已同步 ' + data.sync.fileSync.syncedFiles + ' 个文件'),
        data.sync && data.sync.pluginSync && data.sync.pluginSync.ready && data.sync.pluginSync.issues && data.sync.pluginSync.issues.length > 0 && h('div', { className: 'rp-warn' },
          '插件同步提示 ' + data.sync.pluginSync.issues.length + ' 条（版本不一致请升级到相同或最新版本）'),
        data.sync && data.sync.pluginSync && data.sync.pluginSync.restartPending && h('div', { className: 'rp-warn' },
          'Remote Plus ' + data.sync.pluginSync.restartPending.version + ' 已下载，重启 DSH 后生效'),
      ]))
      return h(React.Fragment, null, children)
    }

    function DeviceButton() {
      const [open, setOpen] = useState(false)
      const [data, setData] = useState(null)
      const [error, setError] = useState(null)
      const anchorRef = useRef(null)

      const poll = useCallback(() => {
        fetch('/rp/api/state', { method: 'POST', credentials: 'same-origin' })
          .then((r) => r.json())
          .then((json) => {
            if (json && json.ok) { setData(json.state); setError(null) }
            else setError((json && json.reason) || '加载失败')
          })
          .catch((err) => setError('无法连接本机 Host：' + String(err)))
      }, [])

      useEffect(() => {
        poll()
        const timer = setInterval(poll, 2000)
        return () => clearInterval(timer)
      }, [poll])

      const act = useCallback((path, body) => fetch(path, {
        method: 'POST', credentials: 'same-origin',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(body || {}),
      }).then((r) => r.json()).then((json) => { poll(); return json }), [poll])

      useEffect(() => {
        if (!open) return
        const onKey = (e) => { if (e.key === 'Escape') setOpen(false) }
        const onDown = (e) => {
          if (anchorRef.current && anchorRef.current.contains(e.target)) return
          if (e.target && typeof e.target.closest === 'function' && e.target.closest('.rp-panel')) return
          setOpen(false)
        }
        document.addEventListener('keydown', onKey)
        document.addEventListener('mousedown', onDown)
        return () => {
          document.removeEventListener('keydown', onKey)
          document.removeEventListener('mousedown', onDown)
        }
      }, [open])

      const button = h('span', { ref: anchorRef, className: 'rp-root' }, [
        h('style', { key: 'css' }, CSS),
        h('button', {
          key: 'btn', className: 'rp-btn', title: 'Remote Plus', 'aria-label': 'Remote Plus 设备',
          'aria-expanded': open, onClick: () => setOpen((o) => !o),
        }, h(Icon)),
      ])

      if (!open) return button

      const rect = anchorRef.current ? anchorRef.current.getBoundingClientRect() : null
      const panel = h('div', { className: 'rp-panel', style: panelStyle(rect), role: 'dialog', 'aria-label': 'Remote Plus 设备面板' }, [
        h('div', { className: 'rp-head', key: 'head' }, [
          h('span', { key: 't', style: { fontWeight: 600 } }, 'Remote Plus'),
          h('button', { key: 'x', className: 'rp-close', 'aria-label': '关闭', onClick: () => setOpen(false) }, '×'),
        ]),
        h('div', { key: 'body' }, renderBody(data, error, act)),
      ])
      return h(React.Fragment, null, button, createPortal ? createPortal(panel, document.body) : panel)
    }

    function LockBanner() {
      const [banner, setBanner] = useState(null)
      useEffect(() => {
        const poll = () => {
          fetch('/rp/api/state', { method: 'POST', credentials: 'same-origin' })
            .then((r) => r.json())
            .then((json) => {
              if (!json || !json.ok || !json.state) return
              const lock = json.state.sync && json.state.sync.lock
              const self = json.state.devices && json.state.devices.find((d) => d.isSelf)
              if (lock && lock.holder && self && lock.holder !== self.id) {
                setBanner('「' + (lock.holderName || lock.holder) + '」正在操作，本机为只读（完成后自动恢复）')
              } else if (lock && lock.myPending) {
                setBanner('已排队等待操作权…')
              } else {
                setBanner(null)
              }
            })
            .catch(() => {})
        }
        poll()
        const timer = setInterval(poll, 2000)
        return () => clearInterval(timer)
      }, [])
      if (!banner) return null
      return h('div', { className: 'rp-banner', role: 'status' }, banner)
    }

    return {
      inject: ['slots'],
      apply(ctx) {
        ctx.slots.inject('conversation.input.right', () => ctx.slots.register({
          name: 'conversation.input.right', id: 'remote-plus', order: 50,
        }, DeviceButton))
        ctx.slots.inject('conversation.input.overlay', () => ctx.slots.register({
          name: 'conversation.input.overlay', id: 'remote-plus-lock', order: 10,
        }, LockBanner))
      },
    }
  },
})
