// Search tables, columns and operations across every listed project. The
// `tl ui --scan` host indexes each project's head commit once; a result opens
// its project at the table or at the operation's definition.
import { h, icon, mount } from '../lib/h.js'
import { symbol } from '../lib/symbols.js'
import { site } from '../host.js'

/** The page URL that opens `project` at a search result. */
export function resultUrl(r) {
  sessionStorage.setItem('tensorlane.project', r.project)
  const q = new URLSearchParams({ project: r.project })
  if (r.kind === 'op') {
    q.set('source', r.path)
    if (r.line != null) q.set('line', r.line)
  } else q.set('table', r.table ?? r.name)
  return '/?' + q
}

/**
 * A search field with a result list. `onChange(active)` reports whether a
 * query is shown, so the page can hide what the results replace.
 */
export function projectSearch(token, onChange = (_active) => {}) {
  const input = h('input.field.ovw-search', { type: 'search', placeholder: 'Search tables, columns and operations',
    'aria-label': 'Search all projects', spellcheck: false })
  const list = h('div.ovw-results', { role: 'listbox' })
  const foot = h('div.ovw-results-foot.faint')
  const box = h('div.hist-filter', input), found = h('div.site-found', foot, list)
  let serial = 0, timer, shown = [], active = 0

  // The query stays in this page's URL, so Back from a result returns to its results.
  const keep = query => {
    const url = new URL(location.href)
    if (query) url.searchParams.set('q', query)
    else url.searchParams.delete('q')
    history.replaceState(null, '', url.href)
  }

  const render = () => {
    active = Math.min(active, Math.max(0, shown.length - 1))
    mount(list, shown.map((r, i) => h('a.ovw-hit', {
      href: resultUrl(r), role: 'option', 'aria-selected': String(i === active), class: i === active ? 'active' : '',
    },
    r.kind === 'op' ? symbol('op') : h('span.glyph', icon('table')),
    h('span.ovw-hit-name', r.kind === 'column' ? [h('span.faint', (r.table || '').split(':').at(-1) + '.'), r.name] : r.name),
    h('span.ovw-hit-kind.faint', r.kind),
    h('span.grow'),
    h('span.ovw-hit-where.faint', r.project, ': ', r.path, r.line != null ? ':' + (r.line + 1) : ''))))
    list.querySelector('.active')?.scrollIntoView({ block: 'nearest' })
  }

  async function run(query, id) {
    let answer
    try { answer = await site(token).search(query) } catch (error) {
      if (id === serial) foot.textContent = 'Search unavailable: ' + error.message
      return
    }
    if (id !== serial) return
    shown = answer.results
    render()
    const parts = [`${answer.matches} ${answer.matches === 1 ? 'match' : 'matches'}`]
    if (answer.matches > shown.length) parts.push(`first ${shown.length} shown`)
    if (answer.pending) parts.push(`indexing ${answer.pending} of ${answer.projects} projects…`)
    if (answer.failed.length) parts.push(`${answer.failed.length} not indexed`)
    foot.textContent = parts.join(', ')
    foot.title = answer.failed.map(f => `${f.project}: ${f.error}`).join('\n')
    // Indexes build within a time budget per request: ask again until all are in.
    if (answer.pending) timer = setTimeout(() => run(query, id), 50)
  }

  input.addEventListener('input', () => {
    clearTimeout(timer)
    const query = input.value.trim(), id = ++serial
    keep(query)
    onChange(Boolean(query))
    if (!query) { shown = []; mount(list); foot.textContent = ''; return }
    foot.textContent = 'Searching…'
    timer = setTimeout(() => run(query, id), 120)
  })
  input.addEventListener('keydown', e => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault()
      active = (active + (e.key === 'ArrowDown' ? 1 : -1) + shown.length) % Math.max(1, shown.length)
      render()
    } else if (e.key === 'Enter' && shown[active]) location.assign(resultUrl(shown[active]))
    else if (e.key === 'Escape' && input.value) { input.value = ''; input.dispatchEvent(new Event('input')) }
  })
  const kept = new URLSearchParams(location.search).get('q')
  if (kept) queueMicrotask(() => { input.value = kept; input.dispatchEvent(new Event('input')) })
  return { el: box, found, focus: () => input.focus(), text: () => input.value.trim() }
}
