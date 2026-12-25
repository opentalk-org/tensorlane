// One app in a tab. The frame has another port, so another origin: the
// browser keeps the app away from this page, and the server refuses it.
import { h, icon, mount, loading } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { scope } from '../../lib/life.js'
import { describes } from '../../lib/screen.js'
import { toast } from '../../shell/toast.js'
import { appOf, addressOf, startApp, stopApp, checkApp, runsApps } from './run.js'

const CHECK_MS = 5000

export function render({ id }, root) {
  const name = id.slice('app:'.length), sc = scope()
  let shown = null, frame = null
  const stop = async () => { try { await stopApp(name) } catch (error) { toast(error.message, 'error') } }
  const start = label => h('button.btn.primary', { onClick: () => startApp(name) }, icon('play'), label)

  function draw() {
    const app = appOf(name)
    if (app === shown) return
    shown = app
    frame = null
    if (!runsApps()) return mount(root, h('div.state', h('strong', name), h('p', `This window does not run apps. Use tl app run ${name}, or open the project with tl ui --scan.`)))
    if (app.status === 'unknown') return mount(root, loading())
    if (app.status === 'starting') return mount(root, loading(`Starting ${name}…`))
    if (app.status === 'stopped') return mount(root, h('div.state', h('strong', `${name} is not running`), start('Start')))
    if (app.status !== 'running') return mount(root, h('div.state.error',
      h('strong', app.status === 'ended' ? `${name} stopped by itself` : `${name} did not start`),
      app.error && h('p', app.error), app.output?.length && h('pre.raw.app-output', app.output.join('\n')), start('Start again')))
    const url = addressOf(app.port)
    frame = h('iframe.app-frame', { src: url, title: name,
      sandbox: 'allow-scripts allow-same-origin allow-forms allow-modals allow-downloads allow-popups allow-popups-to-escape-sandbox',
      allow: 'clipboard-write; microphone; camera; fullscreen; autoplay' })
    mount(root, h('div.viewbar', h('a.mono', { href: url, target: '_blank', rel: 'noreferrer', title: 'Open in a browser tab' }, url), h('span.grow'),
      h('button.btn.ghost.icon', { title: 'Reload the app', onClick: () => { frame.src = url } }, icon('refresh')),
      h('button.btn', { onClick: stop }, icon('stop'), 'Stop')), frame)
  }
  const check = () => { if (runsApps() && !document.hidden && state.view === 'run' && state.tab === id) checkApp(name).catch(() => {}) }
  sc.on(['apps', 'branch'], draw)
  sc.on(['tab', 'view', 'branch'], check)
  const timer = setInterval(check, CHECK_MS)
  sc.add(() => clearInterval(timer))
  sc.add(describes(id, { describe: () => {
    const { status, port, error, output } = appOf(name)
    return { app: name, status, address: port ? addressOf(port) : null, ...(output ? { output } : {}), loading: ['unknown', 'starting'].includes(status) && runsApps(),
      errors: error ? [error] : [] }
  } }))
  draw()
  check()
  return sc.dispose
}
