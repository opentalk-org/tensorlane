// The site around the projects, apart from any one of them: its own top bar
// with the project list and, for a scan, the dependencies between projects.
// `/?projects` is the list and `/?projects=deps` the dependencies.
import { h, icon, mount } from '../lib/h.js'
import { state, set } from '../lib/store.js'
import { agentButton } from '../screen/person.js'

const PAGES = [['', 'folder', 'Projects'], ['deps', 'link', 'Dependencies']]
const shown = () => new URLSearchParams(location.search).get('projects') || ''

/** Mount the site. */
export function site(list, mode) {
  // A hosted server cannot read the checkouts that declare dependencies.
  const pages = mode.hosted ? PAGES.slice(0, 1) : PAGES
  const deps = h('div.site-page.site-deps'), nav = h('nav#activity', { 'aria-label': 'Pages' })
  let drawn = false
  const theme = () => {
    set({ theme: state.theme === 'dark' ? 'light' : 'dark' })
    document.documentElement.dataset.theme = state.theme
  }
  const actions = h('div.top-actions')
  function render() {
    const at = pages.some(([id]) => id === shown()) ? shown() : ''
    mount(nav, pages.map(([id, ic, name]) => h('a.act', { class: id === at ? 'active' : '', href: '/?projects' + (id && '=' + id), 'aria-label': name, title: name,
      'aria-current': id === at ? 'page' : null, onClick: e => {
        if (e.metaKey || e.ctrlKey || e.shiftKey) return
        e.preventDefault()
        if (id !== at) { history.pushState(null, '', e.currentTarget.href); render() }
      } }, icon(ic), h('span', name))))
    list.hidden = at !== ''
    deps.hidden = at !== 'deps'
    mount(actions, agentButton(), h('button.btn.ghost.icon', { 'data-tool': 'theme', title: `${state.theme === 'dark' ? 'Light' : 'Dark'} theme`,
      onClick: () => { theme(); render() } }, icon(state.theme === 'dark' ? 'sun' : 'moon')))
    document.title = (at ? 'Dependencies' : 'Projects') + ', Tensorlane'
    if (at === 'deps' && !drawn) { drawn = true; import('../views/deps/page.js').then(page => page.render(null, deps)) }
  }
  addEventListener('popstate', render)
  mount(document.getElementById('app'), h('div.site',
    h('header#top', h('div.brand', h('span.crumb', 'Tensorlane')), nav,
      actions),
    list, deps))
  render()
}
