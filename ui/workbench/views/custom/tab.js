// A view, or a page from `tl ui show page.html`, in a tab. It reads the run
// the Workbench shows and opens again when another one is picked.
import { mount, failure, loading } from '../../lib/h.js'
import { scope } from '../../lib/life.js'
import { sourceSnapshot } from '../../host.js'
import { openDocument } from './page.js'

export function render({ id }, root) {
  const sc = scope()
  let dispose = null, query = null
  const close = () => { dispose?.(); dispose = null }
  const [, page, title] = /^page:(\d+)\/(.*)$/.exec(id) ?? []
  const open = sc.latest(async ({ active }) => {
    close()
    mount(root, loading('Opening view…'))
    const { branch, commit, local } = sourceSnapshot()
    const what = page ? { shown: page, title } : { view: id.slice('view:'.length) }
    try {
      const opened = await openDocument(root, { key: id, branch, commit, local, active, ...what })
      if (active()) dispose = opened; else opened?.()
    } catch (error) { if (active()) mount(root, failure(error, open)) }
  })
  function sync() {
    const next = sourceSnapshot()
    const now = next && next.query + (next.fingerprint ?? '')
    if (!now || now === query) return
    query = now
    open()
  }
  sc.on(['data', 'branch', 'commit', 'local'], sync)
  sc.add(close)
  mount(root, loading('Opening view…'))
  sync()
  return sc.dispose
}
