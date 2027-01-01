// DOM construction without templates: values are always text nodes or
// attributes, so nothing user-provided is ever parsed as HTML.
const SVG = 'http://www.w3.org/2000/svg'

/**
 * @param {string | null} ns
 * @param {string} tag
 * @param {Record<string, any>} props
 * @param {any[]} children
 */
function build(ns, tag, props, children) {
  // `tag#id.class.class`: the id may sit before or after the classes.
  const [name, ...parts] = tag.split(/(?=[.#])/)
  const id = parts.find(p => p[0] === '#')?.slice(1)
  const classes = parts.filter(p => p[0] === '.').map(p => p.slice(1))
  const el = ns ? document.createElementNS(ns, name || 'div') : document.createElement(name || 'div')
  if (id) el.id = id
  if (classes.length) el.setAttribute('class', classes.join(' '))
  for (const [key, value] of Object.entries(props || {})) {
    if (value == null || value === false) continue
    if (key.startsWith('on')) el.addEventListener(key.slice(2).toLowerCase(), value)
    else if (key === 'class') el.setAttribute('class', [el.getAttribute('class'), value].filter(Boolean).join(' '))
    else if (key === 'style' && typeof value === 'object') Object.assign(/** @type {HTMLElement} */ (el).style, value)
    else if (key === 'dataset') Object.assign(/** @type {HTMLElement} */ (el).dataset, value)
    else if (key === 'ref') value(el)
    else if (!ns && key in el && (typeof value !== 'string' || key === 'value')) /** @type {any} */ (el)[key] = value
    else el.setAttribute(key, value === true ? '' : value)
  }
  append(el, children)
  return el
}
/** @param {Element} el @param {any[]} children */
function append(el, children) {
  for (const child of children.flat(Infinity)) {
    if (child == null || child === false) continue
    el.append(child instanceof Node ? child : document.createTextNode(String(child)))
  }
}

/**
 * `h('button.btn.icon', {onClick}, child...)`: tag with dot classes, props, children.
 * @param {string} tag
 * @param {any} [props]
 * @param {...any} children
 * @returns {any}
 */
export const h = (tag, props, ...children) =>
  props instanceof Node || Array.isArray(props) || typeof props !== 'object' || props === null
    ? build(null, tag, {}, [props, ...children]) : build(null, tag, props, children)

/**
 * Build an SVG element with the same syntax as `h`.
 * @param {string} tag
 * @param {any} [props]
 * @param {...any} children
 * @returns {SVGElement}
 */
export const s = (tag, props, ...children) =>
  /** @type {SVGElement} */ (build(SVG, tag, props, children))

/**
 * Replace an element's children.
 * @template {Element} T
 * @param {T} el
 * @param {...any} children
 * @returns {T}
 */
export function mount(el, ...children) {
  el.replaceChildren()
  append(el, children)
  return el
}

/**
 * Show `nodes` in `el`. What already reads so stays, with its focus and a press that is under way.
 * @param {Element} el
 * @param {any[]} nodes
 */
export function place(el, nodes) {
  const next = nodes.filter(Boolean), now = [...el.childNodes]
  if (next.length !== now.length || next.some((node, i) => node !== now[i] && !node.isEqualNode(now[i]))) mount(el, next)
}

// Icons: 24-unit strokes, drawn here so the Workbench has no font or sprite dependency.
const PATHS = {
  graph: 'M5 6h4v4H5zM15 14h4v4h-4zM15 4h4v4h-4zM9 8h6M9 8l6 8',
  table: 'M4 5h16v14H4zM4 10h16M4 15h16M10 5v14',
  // Symbol shapes (lib/symbols.js), after VS Code's symbol icons.
  actor: 'M12 8m-3.5 0a3.5 3.5 0 1 0 7 0a3.5 3.5 0 1 0-7 0M5 20a7 7 0 0 1 14 0',
  code: 'M9 8l-4 4 4 4M15 8l4 4-4 4',
  sql: 'M5 7c0-1.7 3.1-3 7-3s7 1.3 7 3-3.1 3-7 3-7-1.3-7-3zM5 7v10c0 1.7 3.1 3 7 3s7-1.3 7-3V7M5 12c0 1.7 3.1 3 7 3s7-1.3 7-3',
  loop: 'M17 2l3 3-3 3M4 11V9a4 4 0 0 1 4-4h12M7 22l-3-3 3-3M20 13v2a4 4 0 0 1-4 4H4',
  union: 'M6 4v8a6 6 0 0 0 12 0V4',
  input: 'M12 3v12M7 10l5 5 5-5M5 20h14',
  play: 'M7 5l12 7-12 7z',
  link: 'M10 14a4 4 0 0 0 6 0l3-3a4 4 0 0 0-6-6l-1 1M14 10a4 4 0 0 0-6 0l-3 3a4 4 0 0 0 6 6l1-1',
  pause: 'M7 5h3v14H7zM14 5h3v14h-3z',
  volume: 'M4 9h4l5-4v14l-5-4H4zM16.5 8.5a5 5 0 0 1 0 7M19 6a8.5 8.5 0 0 1 0 12',
  muted: 'M4 9h4l5-4v14l-5-4H4zM16 9l6 6M22 9l-6 6',
  stop: 'M7 7h10v10H7z',
  flask: 'M9 3h6M10 3v5.5L5.2 18a2 2 0 0 0 1.7 3h10.2a2 2 0 0 0 1.7-3L14 8.5V3M7.5 14h9',
  x: 'M6 6l12 12M18 6L6 18',
  chevron: 'M9 6l6 6-6 6',
  down: 'M6 9l6 6 6-6',
  search: 'M11 11m-6 0a6 6 0 1 0 12 0a6 6 0 1 0-12 0M20 20l-4.5-4.5',
  history: 'M3 12a9 9 0 1 0 3-6.7L3 8M3 3v5h5M12 7v5l3 3',
  branch: 'M6 3v12M18 9a3 3 0 1 0 0-.01M6 21a3 3 0 1 0 0-.01M18 9a9 9 0 0 1-9 9',
  commit: 'M12 12m-3 0a3 3 0 1 0 6 0a3 3 0 1 0-6 0M3 12h6M15 12h6',
  chart: 'M4 20V10M10 20V4M16 20v-7M22 20H2',
  info: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20zM12 16v-4M12 8h.01',
  layers: 'M12 2 2 7l10 5 10-5zM2 17l10 5 10-5M2 12l10 5 10-5',
  diff: 'M6 3v12M18 9v12M6 15a3 3 0 1 0 0 6 3 3 0 0 0 0-6zM18 3a3 3 0 1 0 0 6 3 3 0 0 0 0-6zM6 9h6a6 6 0 0 1 6 6',
  server: 'M4 4h16v6H4zM4 14h16v6H4zM8 7h.01M8 17h.01',
  disk: 'M4 6c0-1.7 3.6-3 8-3s8 1.3 8 3v12c0 1.7-3.6 3-8 3s-8-1.3-8-3zM4 6c0 1.7 3.6 3 8 3s8-1.3 8-3',
  refresh: 'M20 11a8 8 0 0 0-14.9-3.5M4 4v4h4M4 13a8 8 0 0 0 14.9 3.5M20 20v-4h-4',
  sun: 'M12 12m-4 0a4 4 0 1 0 8 0a4 4 0 1 0-8 0M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4',
  moon: 'M20 14.5A8 8 0 1 1 9.5 4a6.5 6.5 0 0 0 10.5 10.5z',
  sidebar: 'M4 4h16v16H4zM10 4v16',
  panel: 'M5 7l5 5-5 5M12 18h7',
  details: 'M4 4h16v16H4zM14 4v16',
  keep: 'M12 17v5M9 3h6l-1 6 3 3v2H7v-2l3-3z',
  trace: 'M5 4v6a4 4 0 0 0 4 4h10M15 10l4 4-4 4',
  copy: 'M9 9h11v11H9zM5 15H4V4h11v1',
  alert: 'M12 3l9 16H3zM12 10v4M12 17h.01',
  check: 'M5 12l5 5 9-10',
  trash: 'M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13M10 11v5M14 11v5',
  lock: 'M6 11h12v10H6zM8 11V7a4 4 0 0 1 8 0v4',
  fit: 'M4 9V4h5M15 4h5v5M20 15v5h-5M9 20H4v-5',
  plus: 'M12 5v14M5 12h14',
  minus: 'M5 12h14',
  fold: 'M7 4l5 5 5-5M7 20l5-5 5 5',
  unfold: 'M7 9l5-5 5 5M7 15l5 5 5-5',
  method: 'M12 3l8 4.5v9L12 21l-8-4.5v-9zM4 7.5l8 4.5 8-4.5M12 12v9',
  filter: 'M4 5h16l-6 7v6l-4 2v-8z',
  more: 'M6 12h.01M12 12h.01M18 12h.01',
  file: 'M6 3h8l4 4v14H6zM14 3v4h4',
  list: 'M9 6h11M9 12h11M9 18h11M4.5 6h.01M4.5 12h.01M4.5 18h.01',
  folder: 'M3 6a1 1 0 0 1 1-1h5l2 2h9a1 1 0 0 1 1 1v10a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1z',
  key: 'M8 15m-4 0a4 4 0 1 0 8 0a4 4 0 1 0-8 0M11 12l9-9M17 6l3 3',
  columns: 'M4 4h16v16H4zM9.3 4v16M14.7 4v16',
  vscode: 'M17 3l4 2v14l-4 2L4 9.5 6 8l11 8.5v-9L6 16l-2-1.5z',
  external: 'M14 4h6v6M20 4l-9 9M18 14v6H4V6h6',
  apps: 'M4 4h6v6H4zM14 4h6v6h-6zM4 14h6v6H4zM14 14h6v6h-6z',
  terminal: 'M4 17l6-5-6-5M12 19h8',
  agent: 'M5 4l15 6-6.5 2.5L11 19z',
}
export const iconPath = name => PATHS[name] ?? PATHS.scalar
export function icon(name, cls = '') {
  return s('svg', { class: 'i ' + cls, viewBox: '0 0 24 24', 'aria-hidden': 'true' },
    s('path', { d: iconPath(name) }))
}

/** Standard async view states. */
export const loading = text => h('div.state', h('div.spinner'), text && h('p', text))
export const empty = (title, text, ...actions) => h('div.state', h('strong', title), text && h('p', text), actions)
export const failure = (error, retry) => h('div.state.error', icon('alert'), h('strong', 'Could not load'),
  h('p', error?.message ?? String(error)), retry && h('button.btn.outline', { onClick: retry }, icon('refresh'), 'Retry'))
