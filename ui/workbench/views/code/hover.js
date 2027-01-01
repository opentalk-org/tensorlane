// Interactions of a code view, answered by the editor for the selected commit:
// a hover card, and Ctrl/⌘-click or F12 to the definition; on an operation's
// own definition in Python or Rust these go to its calls (links.js). A table
// (its name in the source, or its end-of-line badge) gets the table card
// (card.js); any other symbol the editor's markdown hover. Diagnostics at the
// spot come first.
import { h, mount } from '../../lib/h.js'
import { ask } from '../../host.js'
import { go } from '../../lib/store.js'
import { namesOperation, openRows } from './links.js'
import { ROOT } from '../../program.js'
import { markdown } from './markdown.js'
import { caretAt, characterAt } from './text.js'
import { fence } from '../../lib/fence.js'
import { tableCard } from './card.js'

// The pointer must rest this long: a card should not follow a passing pointer.
const DELAY = 600

/** The source position under a pointer event, or null. */
function positionAt(e) {
  const tx = e.target.closest?.('.tx')
  const caret = tx && caretAt(e.clientX, e.clientY)
  if (!caret) return null
  const character = characterAt(tx, ...caret)
  if (character == null) return null
  // An expanded call body (expand.js) shows lines of the function's own file.
  const ln = tx.closest('.ln')
  return { line: Number(ln.dataset.line), character, path: ln.dataset.path }
}

/**
 * Attach hover and go-to-definition to `code` (the lines of `path`).
 * `problems()` returns the file's diagnostics with LSP ranges; `cardOf(key)`
 * the graph card of a table and `shapeOf(key)` its invocation summary.
 */
export function interactions(code, path, problems, cardOf, shapeOf) {
  const host = h('div.hover.float', { hidden: true })
  document.body.append(host)
  let timer = 0, ctrl = null, shownAt = '', spotX = 0, spotY = 0
  let over = null, clicked = null   // where the pointer is and where it last clicked, for F12

  const hide = () => { clearTimeout(timer); ctrl?.abort(); host.hidden = true; shownAt = '' }
  /** Run `fn` after `ms`, instead of what was scheduled. A card still being read for an earlier spot must not open. */
  const later = (fn, ms) => { clearTimeout(timer); if (host.hidden) ctrl?.abort(); timer = setTimeout(fn, ms) }
  // An open card stays a moment, so the pointer can reach it.
  const leaving = () => host.hidden ? hide() : later(hide, 200)
  const at = (pos, range) => (range.start.line < pos.line || (range.start.line === pos.line && range.start.character <= pos.character)) &&
    (pos.line < range.end.line || (pos.line === range.end.line && pos.character <= range.end.character))
  const params = pos => ({ textDocument: { uri: ROOT + (pos.path ?? path) }, position: { line: pos.line, character: pos.character } })

  /** A table card for `key`, about `column` if given (from a badge), or the editor's answer at `pos`. */
  async function show(pos, x, y, key, column) {
    const spot = key ? `key:${key}.${column ?? ''}` : (pos.path ?? '') + ':' + pos.line + ':' + pos.character
    ctrl?.abort()
    ctrl = new AbortController()
    const signal = ctrl.signal
    let body = null, issues = []
    if (!key) {
      const [hover, target] = await ask([
        { path: pos.path ?? path, method: 'textDocument/hover', params: params(pos) },
        { path: pos.path ?? path, method: 'tensorlane/target', params: params(pos) }], signal).catch(() => [])
      if (signal.aborted) return
      issues = pos.path && pos.path !== path ? [] : problems().filter(d => at(pos, d.range))
      key = target?.result?.key
      column = target?.result?.column
      body = hover?.result?.contents?.value
    }
    const card = key && cardOf(key)
    if (!card && !body && !issues.length) return hide()
    mount(host,
      issues.map(d => h('div.hv-issue.' + (d.severity === 1 ? 'error' : 'warning'), d.message)),
      card ? tableCard(card, { column, shape: shapeOf(key), close: hide, signal })
        : body && h('div.hv-md', markdown(body, fence)))
    host.hidden = false
    shownAt = spot
    spotX = x; spotY = y
    place()
  }
  /** Below the pointer, or above it where there is more room; never over it, which would end the hover. */
  function place() {
    if (host.hidden) return
    host.style.maxHeight = ''
    const below = innerHeight - 8 - (spotY + 18), above = spotY - 12 - 8
    const up = host.offsetHeight > below && above > below
    host.style.maxHeight = Math.min(host.offsetHeight, up ? above : below) + 'px'
    const left = Math.max(8, Math.min(innerWidth - host.offsetWidth - 8, spotX - 24))
    Object.assign(host.style, { left: left + 'px', top: (up ? spotY - 12 - host.offsetHeight : spotY + 18) + 'px' })
  }
  // The sample rows arrive later and make the card taller.
  const grown = new MutationObserver(place)
  grown.observe(host, { childList: true, subtree: true })

  const move = e => {
    if (host.contains(e.target)) return
    code.classList.toggle('linking', e.ctrlKey || e.metaKey)
    const badge = e.target.closest?.('.eol-item')
    if (badge) {
      const { key, column } = badge.dataset
      if (shownAt === `key:${key}.${column ?? ''}`) return
      return later(() => show(null, e.clientX, e.clientY, key, column), DELAY)
    }
    const pos = over = positionAt(e)
    if (!pos) return leaving()
    if ((pos.path ?? '') + ':' + pos.line + ':' + pos.character === shownAt) return
    later(() => show(pos, e.clientX, e.clientY), DELAY)
  }
  const click = e => {
    const badge = e.target.closest?.('.eol-item')
    if (badge) {
      hide()
      return openRows(badge)
    }
    clicked = positionAt(e) ?? clicked
    if (!(e.ctrlKey || e.metaKey) || !positionAt(e)) return
    e.preventDefault()
    follow(clicked)
  }
  /** Go to what the name at `pos` is defined by; from an operation's own definition, to its calls. */
  async function follow(pos) {
    hide()
    if (!(pos.path ?? path).endsWith('.tlane')) {
      const ln = code.querySelector(`.ln:not(.xln)[data-line="${pos.line}"]`)
      if (ln && namesOperation(path, pos.line, ln.querySelector('.tx').textContent, pos.character)) /** @type {HTMLElement | null} */ (ln.querySelector('.call-sites'))?.click()
      return
    }
    const [answer] = await ask([{ path: pos.path ?? path, method: 'textDocument/definition', params: params(pos) }]).catch(() => [])
    const target = [answer?.result].flat()[0]
    if (target?.uri?.startsWith(ROOT)) go.source(target.uri.slice(ROOT.length), target.range.start.line)
  }
  const leave = e => { over = null; if (!host.contains(e.relatedTarget)) leaving() }
  host.addEventListener('pointerleave', leaving)
  host.addEventListener('pointerenter', () => clearTimeout(timer))
  code.addEventListener('pointermove', move)
  code.addEventListener('pointerleave', leave)
  code.addEventListener('click', click)
  // Holding Ctrl/⌘ shows names as links.
  const keys = e => code.classList.toggle('linking', e.ctrlKey || e.metaKey)
  const jump = e => {
    const pos = over ?? clicked
    if (e.key !== 'F12' || e.ctrlKey || e.metaKey || e.altKey || e.shiftKey || !pos || !code.clientHeight) return
    e.preventDefault()
    follow(pos)
  }
  addEventListener('keydown', keys)
  addEventListener('keydown', jump)
  addEventListener('keyup', keys)
  return () => { hide(); grown.disconnect(); host.remove(); for (const [type, fn] of /** @type {Array<[string, any]>} */ ([['keydown', keys], ['keydown', jump], ['keyup', keys]])) removeEventListener(type, fn) }
}
