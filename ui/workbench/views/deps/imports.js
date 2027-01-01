// Import boxes in the lineage graph and the way back from an upstream.
// A dependency's box (`@alias rev`, graph/model.js) gains a badge when the
// lock trails the upstream head, and opens the upstream at the pinned run.
import { h, icon } from '../../lib/h.js'
import { short } from '../../lib/format.js'
import { projectUrl } from '../../shell/projects.js'
import { edgeOf, openUpstream } from './model.js'

/** Extra label content of a `dep` frame: the lag badge and the jump. */
export function depExtras(box) {
  const badge = h('span.dep-badge')
  edgeOf(box.alias).then(edge => {
    if (!edge) return
    // The map describes the checkout's lock; an older commit may pin another revision.
    const same = !box.sha || box.sha === edge.sha
    if (edge.kind === 'dev') badge.append(h('span.pill.dev', { title: 'tl.local.toml overrides this pin with a local checkout' }, 'dev'))
    else if (same && edge.newer > 0) badge.append(h('span.pill.behind', { title: `The lock pins ${short(edge.sha)}, but the upstream checkout has moved on` },
      `${edge.newer} newer commit${edge.newer === 1 ? '' : 's'} upstream`))
    if (!edge.to) return
    badge.append(h('button.btn.ghost.small.dep-jump', {
      title: `Open ${edge.to} at the pinned commit`,
      onClick: e => { e.stopPropagation(); e.currentTarget.disabled = true; openUpstream(edge.to, box.sha ?? edge.sha, same ? edge.runs : []) },
    }, icon('external', 'small'), 'Open'))
  }, error => { badge.title = 'Dependency status unavailable: ' + error.message })
  return badge
}

/** The top bar's way back after a jump into an upstream (`?from=`). */
export function backCrumb() {
  const query = new URLSearchParams(location.search)
  const from = query.get('from')
  if (!from) return null
  const pin = query.get('pin')
  const note = pin && query.has('norun') ? `No run of ${short(pin)} here, showing the head` : pin ? `Pinned ${short(pin)}` : ''
  return h('span.dep-back',
    h('button.btn.ghost.small', { title: 'Back to ' + from, onClick: () => location.assign(projectUrl(from)) }, '← ', from),
    note && h('span.faint', note))
}
