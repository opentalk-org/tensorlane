// Audio player: play button | waveform | time, in two sizes (grid cell and
// record card) over the shared engine in sound.js. Elements carry their
// ticket in `data-audio`; the engine's changes repaint every element of the
// clips involved, so cells rebuilt mid-playback pick up the playhead at once.
import { h, icon } from '../lib/h.js'
import { bytes } from '../lib/format.js'
import { analyse, ready, Gone, onChange, currentTicket, isPlaying, position, toggle, seek } from './sound.js'
import { drawWave } from './wave.js'

const GEOMETRY = { cell: { bar: 2, gap: 1 }, card: { bar: 2, gap: 1 } }
const views = new WeakMap()     // element → {v, size, track, base, played, ghost, tip, time, hover}

/** `0:00.58` under a minute, `1:05` under an hour, `1:02:05` beyond. */
export function clock(t, scale = t) {
  if (!Number.isFinite(t)) return '–:––'
  if (scale < 60) return '0:' + t.toFixed(2).padStart(5, '0')
  const s = Math.floor(t % 60), m = Math.floor(t / 60) % 60, hr = Math.floor(t / 3600)
  return (hr ? hr + ':' + String(m).padStart(2, '0') : m) + ':' + String(s).padStart(2, '0')
}

function describe(v, info) {
  const rate = info.rate && `${+(info.rate / 1000).toFixed(1)} kHz`
  const channels = info.channels === 1 ? 'mono' : info.channels === 2 ? 'stereo' : info.channels + ' ch'
  return { long: [v.mime, rate, channels, info.bits && info.bits + '-bit', info.duration.toFixed(2) + ' s', bytes(v.length)].filter(Boolean).join(', ') }
}

// --- painting -------------------------------------------------------------

function draw(el) {
  const view = views.get(el), info = ready.get(el.dataset.audio)
  if (!view || !info) return
  const { clientWidth: w, clientHeight: ht } = view.track
  if (!w || !ht) return
  const css = getComputedStyle(el)
  drawWave([view.base, view.played], [css.getPropertyValue('--au-wave').trim(), css.getPropertyValue('--au-played').trim()],
    info, w, ht, GEOMETRY[view.size])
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
let looping = false
function frame() {
  const ticket = currentTicket()
  looping = isPlaying(ticket)
  if (ticket) each(sync, ticket)
  if (looping) requestAnimationFrame(frame)
}
onChange(() => {
  each(sync)
  if (!looping) frame()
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
  const button = h('button.au-btn', { title: 'Play / pause' + (card ? ' (space)' : ''), tabIndex: -1,
    onMousedown: e => e.preventDefault(),
    onClick: e => { e.stopPropagation(); start(() => toggle(v)) } },
  icon('play', 'au-play'), icon('pause', 'au-pause'))
  const base = h('canvas.au-base'), played = h('canvas.au-played')
  const ghost = h('div.au-ghost'), tip = card ? h('div.au-tip') : null
  const track = h('div.au-track.loading', base, played, h('div.au-head'), ghost, tip)
  const time = h('span.au-time')
  const el = h('div.au.au-' + size, { dataset: { audio: v.media }, tabIndex: card ? 0 : null }, button, track, time)
  const state = { v, size, track, base, played, ghost, tip, time, hover: null }
  views.set(el, state)

  const start = act => Promise.resolve(act()).catch(e => fail(e))
  function fail(e) {
    if (e instanceof Gone) return
    el.classList.add('failed')
    track.classList.remove('loading')
    button.disabled = true
    el.title = e?.message || 'Cannot decode this clip'
    track.replaceChildren(h('span.au-err', icon('alert'), 'Cannot decode'))
    time.textContent = ''
  }
  function show(info) {
    track.classList.remove('loading')
    const text = describe(v, info)
    el.title = text.long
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
    return Math.min(1, Math.max(0, (e.clientX - r.left) / r.width))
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

  if (card) el.addEventListener('keydown', e => {
    const d = ready.get(v.media)?.duration
    if (d == null || e.ctrlKey || e.metaKey || e.altKey) return
    const step = Math.min(5, Math.max(0.05, d / 20)), at = position(v.media)
    const act = { ' ': () => toggle(v), ArrowLeft: () => seek(v, at - step), ArrowRight: () => seek(v, at + step),
      Home: () => seek(v, 0), End: () => seek(v, d) }[e.key]
    if (!act) return
    e.preventDefault()
    e.stopPropagation()
    start(act)
  })
  return el
}

/** Grid cell and hover sample: play button, waveform thumbnail, duration. */
export const audioCell = v => view(v, 'cell')
/** Record card: full-width player with time and format. */
export const audioPlayer = v => view(v, 'card')
