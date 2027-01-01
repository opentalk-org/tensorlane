// Audio player over the shared engine in sound.js, in two sizes: a grid cell
// (play | waveform | time) and the record card (waveform above the toolbar of
// controls.js). Both seek by click and drag. Elements carry their
// ticket in `data-audio`; the engine's changes repaint every element of the
// clips involved, so cells rebuilt mid-playback pick up the playhead at once.
import { h, icon } from '../lib/h.js'
import { analyse, ready, Gone, onChange, currentTicket, isPlaying, position, toggle, seek, follow, release } from './sound.js'
import { controls, facts, toggleLoop, toggleMute } from './controls.js'
import { downloadButton } from './download.js'
import { drawWave } from './wave.js'
import { onGone } from './lifetime.js'

const BARS = { bar: 2, gap: 1 }
const views = new WeakMap()     // element → {size, track, base, played, time, panel, hover}

/** `0:00.58` under a minute, `1:05` under an hour, `1:02:05` beyond. */
export function clock(t, scale = t) {
  if (!Number.isFinite(t)) return '--:--'
  if (scale < 60) return '0:' + t.toFixed(2).padStart(5, '0')
  const s = Math.floor(t % 60), m = Math.floor(t / 60) % 60, hr = Math.floor(t / 3600)
  return (hr ? hr + ':' + String(m).padStart(2, '0') : m) + ':' + String(s).padStart(2, '0')
}

// --- painting -------------------------------------------------------------

function draw(el) {
  const view = views.get(el), info = ready.get(el.dataset.audio)
  if (!view || !info) return
  const { clientWidth: w, clientHeight: ht } = view.track
  if (!w || !ht) return
  const css = getComputedStyle(el)
  drawWave([view.base, view.played], [css.getPropertyValue('--au-wave').trim(), css.getPropertyValue('--au-played').trim()],
    info, w, ht, BARS)
}

/** Playhead, state classes and time text from the engine. */
function sync(el) {
  const view = views.get(el), ticket = el.dataset.audio, info = ready.get(ticket)
  if (!view || !info) return
  const at = position(ticket), d = info.duration
  el.classList.toggle('playing', isPlaying(ticket))
  el.classList.toggle('active', currentTicket() === ticket && (isPlaying(ticket) || at > 0))
  el.style.setProperty('--p', d ? Math.min(1, at / d) : 0)
  const shownAt = view.hover != null && view.size === 'cell' ? view.hover * d : at
  if (view.size === 'cell') view.time.textContent = clock(el.classList.contains('active') || view.hover != null ? shownAt : d, d)
  else view.time.replaceChildren(clock(at, d), h('span.au-dur', ' / ' + clock(d)))
}

const each = (fn, ticket) =>
  document.querySelectorAll(ticket ? `[data-audio="${CSS.escape(ticket)}"]` : '[data-audio]').forEach(fn)

// While a clip plays only its own elements change each frame.
let ticking = false
function frame() {
  const ticket = currentTicket()
  follow()
  ticking = isPlaying(ticket)
  if (ticket) each(sync, ticket)
  if (ticking) requestAnimationFrame(frame)
}
onChange(() => {
  each(el => { views.get(el)?.panel?.paint(); sync(el) })
  if (ticking || !isPlaying(currentTicket())) return
  ticking = true
  requestAnimationFrame(frame)
})

// One observer sizes every waveform; a removed element reports size 0 and is dropped.
const sizer = new ResizeObserver(entries => {
  for (const { target } of entries) {
    if (!target.isConnected) { sizer.unobserve(target); continue }
    draw(target.closest('[data-audio]'))
  }
})
// Canvas colours are baked in when drawn: redraw on a theme switch.
new MutationObserver(() => each(draw)).observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] })

// --- component --------------------------------------------------------------

function view(v, size) {
  const card = size === 'card'
  const button = h('button.au-btn', { title: 'Play / pause' + (card ? ' (space)' : ''), tabIndex: card ? 0 : -1,
    onMousedown: e => e.preventDefault(),
    onClick: e => { if (!card) e.stopPropagation(); start(() => toggle(v)) } },
  icon('play', 'au-play'), icon('pause', 'au-pause'))
  const base = h('canvas.au-base'), played = h('canvas.au-played')
  const ghost = h('div.au-ghost'), tip = card ? h('div.au-tip') : null
  const track = h('div.au-track.loading', base, played, h('div.au-head'), ghost, tip)
  const time = h('span.au-time')
  const panel = card ? controls(v, { play: button, time, restart: () => start(() => seek(v, 0)) }) : null
  const el = card
    ? h('div.au.au-card', { dataset: { audio: v.media }, tabIndex: 0, role: 'group', 'aria-label': 'Audio player' }, track, panel.el)
    : h('div.au.au-cell', { dataset: { audio: v.media } }, button, track, time, downloadButton(v, 'au-save', { tabIndex: -1 }))
  const state = { size, track, base, played, time, panel, hover: null }
  views.set(el, state)
  if (card) {
    panel.paint()
    onGone(el, () => release(v.media))
  }

  const start = act => Promise.resolve(act()).catch(e => fail(e))
  function fail(e) {
    if (e instanceof Gone) return
    el.classList.add('failed')
    track.classList.remove('loading')
    button.disabled = true
    panel?.disable()
    el.title = e?.message || 'Cannot decode this clip'
    track.replaceChildren(h('span.au-err', icon('alert'), 'Cannot decode'))
    time.textContent = ''
  }
  function show(info) {
    track.classList.remove('loading')
    if (card) panel.describe(info)
    else el.title = [...facts(v, info), info.duration.toFixed(2) + ' s'].join(', ')
    draw(el)
    sync(el)
  }
  function load() {
    analyse(v).then(show, e => {
      // Dropped because no view was attached at its turn: retry if this one is.
      if (e instanceof Gone) requestAnimationFrame(() => el.isConnected && load())
      else fail(e)
    })
  }
  const info = ready.get(v.media)
  if (info) queueMicrotask(() => show(info))
  else load()
  sizer.observe(track)

  // Hover shows a ghost line (and the time); press and drag seek.
  const fraction = e => {
    const r = track.getBoundingClientRect()
    return r.width ? Math.min(1, Math.max(0, (e.clientX - r.left) / r.width)) : 0
  }
  function hover(e) {
    const d = ready.get(v.media)?.duration
    if (d == null) return
    state.hover = fraction(e)
    el.classList.add('hovering')
    const x = state.hover * track.clientWidth
    ghost.style.transform = `translateX(${x}px)`
    if (tip) {
      tip.textContent = clock(state.hover * d, d)
      const half = tip.offsetWidth / 2
      tip.style.transform = `translateX(${Math.min(track.clientWidth - half, Math.max(half, x)) - half}px)`
    }
    sync(el)
  }
  track.addEventListener('pointermove', hover)
  track.addEventListener('pointerleave', () => { state.hover = null; el.classList.remove('hovering'); sync(el) })
  track.addEventListener('pointerdown', e => {
    const d = ready.get(v.media)?.duration
    if (d == null || e.button !== 0) return
    e.preventDefault()
    e.stopPropagation()
    if (card) el.focus({ preventScroll: true })
    track.setPointerCapture(e.pointerId)
    start(() => seek(v, fraction(e) * d))
    track.onpointermove = m => start(() => seek(v, fraction(m) * d))
    track.onpointerup = track.onpointercancel = () => { track.onpointermove = track.onpointerup = track.onpointercancel = null }
  })
  // The grid moves its cursor on click, which rebuilds the row under the pointer.
  // A double click still opens the row (grid/table.js).
  track.addEventListener('click', e => e.stopPropagation())

  if (card) {
    // A click anywhere on the player gives it the keys.
    el.addEventListener('click', () => { if (!el.contains(document.activeElement)) el.focus({ preventScroll: true }) })
    el.addEventListener('keydown', e => {
      const d = ready.get(v.media)?.duration
      if (d == null || e.ctrlKey || e.metaKey || e.altKey) return
      // A focused button keeps Space; the volume slider keeps every key.
      const on = /** @type {HTMLElement} */ (e.target)
      if (on.matches('input') || (e.key === ' ' && on.matches('button'))) return
      const step = d < 5 ? 0.25 : 2, at = position(v.media)
      const act = { ' ': () => toggle(v), arrowleft: () => seek(v, at - step), arrowright: () => seek(v, at + step),
        0: () => seek(v, 0), home: () => seek(v, 0), end: () => seek(v, d), l: toggleLoop, m: toggleMute }[e.key.toLowerCase()]
      if (!act) return
      e.preventDefault()
      e.stopPropagation()
      start(act)
    })
  }
  return el
}

/** Grid cell and hover sample: play button, waveform thumbnail, duration. */
export const audioCell = v => view(v, 'cell')
/** Record card: full-width player with every control and the format. */
export const audioPlayer = v => view(v, 'card')
