// Video without the browser's controls: a poster-frame thumbnail in grid
// cells and a player in the record card. Both stream by range (see `stream`
// in load.js), so a 40 GB video costs only the ranges actually shown.
import { h, icon } from '../lib/h.js'
import { stream } from './load.js'
import { bytes } from '../lib/format.js'

const RATES = [0.5, 1, 1.5, 2]
const STEP = 5                              // seconds per ←/→
const POSTER_WIDTH = 640                    // posters serve the player too; cells scale them down

const clock = t => {
  if (!Number.isFinite(t)) return '–:––'
  const s = Math.floor(t % 60), m = Math.floor(t / 60) % 60, hr = Math.floor(t / 3600)
  return (hr ? hr + ':' + String(m).padStart(2, '0') : m) + ':' + String(s).padStart(2, '0')
}

/** Resolve on `event`; reject with the element's media error instead of hanging. */
const once = (el, event) => new Promise(/** @param {(v?: void) => void} resolve */ (resolve, reject) => {
  const fail = () => { el.removeEventListener(event, ok); reject(Error(el.error?.message || 'Cannot decode this video')) }
  const ok = () => { el.removeEventListener('error', fail); resolve() }
  el.addEventListener(event, ok, { once: true })
  el.addEventListener('error', fail, { once: true })
})

// Posters: one frame at 10% (at most 1 s) per ticket, at most two decoders at
// a time. Waiting captures run newest first and are dropped once no cell or
// player on the page shows that ticket, so fast scrolling past a long video
// table reads nothing for rows already gone. Object URLs are revoked on eviction.
const posters = new Map()                   // ticket → Promise<{url, duration, width, height}>
let decoding = 0
const queue = []
async function capture(v) {
  await new Promise(requestAnimationFrame)             // cells are built before they are attached
  while (decoding >= 2) await new Promise(r => queue.push(r))
  decoding++
  if (!document.querySelector(`[data-video="${CSS.escape(v.media)}"]`)) {
    decoding--; queue.pop()?.()
    throw Error('Poster no longer shown')
  }
  const el = h('video', { muted: true, preload: 'metadata' })
  const ctrl = new AbortController()
  try {
    const meta = once(el, 'loadedmetadata')
    await stream(el, v, ctrl.signal)
    await meta
    const seeked = once(el, 'seeked')
    el.currentTime = Number.isFinite(el.duration) ? Math.min(1, el.duration * 0.1) : 0
    await seeked
    const w = Math.min(POSTER_WIDTH, el.videoWidth), hgt = Math.round(w * el.videoHeight / el.videoWidth)
    const canvas = h('canvas', { width: w, height: hgt })
    canvas.getContext('2d').drawImage(el, 0, 0, w, hgt)
    const blob = await new Promise(r => canvas.toBlob(r, 'image/jpeg', 0.82))
    return { url: URL.createObjectURL(blob), duration: el.duration, width: el.videoWidth, height: el.videoHeight }
  } finally { ctrl.abort(); decoding--; queue.pop()?.() }
}
function poster(v) {
  let p = posters.get(v.media)
  if (p) return p
  p = capture(v)
  p.catch(() => posters.delete(v.media))
  posters.set(v.media, p)
  if (posters.size > 200) {
    const [k, old] = posters.entries().next().value
    posters.delete(k)
    old.then(x => URL.revokeObjectURL(x.url), () => {})
  }
  return p
}

/** Grid cell: poster thumbnail, duration badge, frame size. */
export function videoCell(v) {
  const thumb = h('span.vid-thumb', icon('play', 'vid-glyph'))
  const badge = h('span.vid-dur', '–:––')
  const dims = h('span.faint', bytes(v.length))
  const el = h('span.vid-cell', { dataset: { video: v.media } }, thumb, badge, dims)
  poster(v).then(p => {
    thumb.prepend(h('img', { src: p.url, alt: '' }))
    badge.textContent = clock(p.duration)
    dims.textContent = `${p.width}×${p.height}`
  }, e => { thumb.classList.add('bad'); el.title = e.message; badge.textContent = 'error' })
  return el
}

// Players unload when the record card drops them (row step, close): there is
// no dispose hook, so one observer checks the live players on DOM changes.
const live = new Set()                      // {el, ctrl, seen}
let watcher = null
function track(entry) {
  live.add(entry)
  watcher ??= new MutationObserver(() => {
    for (const p of live) {
      if (p.el.isConnected) { p.seen = true; continue }
      if (!p.seen) continue
      p.ctrl.abort()
      live.delete(p)
    }
    if (!live.size) { watcher.disconnect(); watcher = null }
  })
  watcher.observe(document.body, { childList: true, subtree: true })
}

/** Record card player: click or space plays, ←/→ step, drag the scrubber to seek. */
export function videoPlayer(v) {
  const video = h('video', { preload: 'metadata', playsInline: true })
  const ctrl = new AbortController()
  const button = (title, onClick, ...kids) =>
    h('button.vp-btn', { title, tabIndex: -1, onMousedown: e => e.preventDefault(), onClick: e => { e.stopPropagation(); onClick(e) } }, ...kids)

  const big = h('div.vp-big', icon('play'))
  const msg = h('div.vp-msg')
  const stage = h('div.vp-stage', video, big, msg)
  const play = button('Play / pause (space)', () => toggle(), icon('play', 'vp-play'), icon('pause', 'vp-pause'))
  const time = h('span.vp-time', '0:00 / –:––')
  const buffered = h('div.vp-buffered')
  const played = h('div.vp-played')
  const hover = h('span.vp-hover')
  const scrub = h('div.vp-scrub', h('div.vp-rail', buffered, played, h('div.vp-knob')), hover)
  const rate = button('Playback rate (click: faster, shift+click: slower)', e => {
    const i = RATES.indexOf(video.playbackRate)
    video.playbackRate = RATES[(i + (e.shiftKey ? RATES.length - 1 : 1)) % RATES.length]
  }, '1×')
  const mute = button('Mute (m)', () => { video.muted = !video.muted }, icon('volume', 'vp-on'), icon('muted', 'vp-off'))
  const full = button('Fullscreen (f)', () => fullscreen(), icon('fit'))
  const info = h('span.faint', `${v.mime}, ${bytes(v.length)}`)
  const el = h('div.vp', { tabIndex: 0, dataset: { video: v.media } },
    stage, h('div.vp-bar', play, time, scrub, rate, mute, full), h('div.vp-meta', info))

  const toggle = () => video.paused || video.ended ? video.play().catch(fail) : video.pause()
  const seek = t => { if (Number.isFinite(video.duration)) video.currentTime = Math.min(video.duration, Math.max(0, t)) }
  const fullscreen = () => document.fullscreenElement === el ? document.exitFullscreen() : el.requestFullscreen()
  function fail(e) {
    el.classList.add('failed')
    msg.textContent = e?.message || video.error?.message || 'Cannot play this video'
  }

  function paint() {
    const d = video.duration, t = video.currentTime
    el.classList.toggle('playing', !video.paused && !video.ended)
    el.classList.toggle('muted', video.muted)
    el.style.setProperty('--p', Number.isFinite(d) && d ? t / d : 0)
    time.textContent = clock(t) + ' / ' + clock(d)
    rate.textContent = video.playbackRate + '×'
    const ranges = []
    for (let i = 0; Number.isFinite(d) && d && i < video.buffered.length; i++)
      ranges.push(h('i', { style: { left: video.buffered.start(i) / d * 100 + '%', width: (video.buffered.end(i) - video.buffered.start(i)) / d * 100 + '%' } }))
    buffered.replaceChildren(...ranges)
  }
  for (const e of ['loadedmetadata', 'timeupdate', 'progress', 'play', 'pause', 'ended', 'seeking', 'volumechange', 'ratechange', 'durationchange'])
    video.addEventListener(e, paint)
  video.addEventListener('waiting', () => el.classList.add('waiting'))
  video.addEventListener('playing', () => el.classList.remove('waiting'))
  video.addEventListener('canplay', () => el.classList.remove('waiting'))
  video.addEventListener('error', () => fail())
  stage.addEventListener('click', () => { el.focus(); toggle() })
  stage.addEventListener('dblclick', e => { e.preventDefault(); fullscreen() })

  // Scrubber: drag seeks continuously; hover shows the time under the pointer.
  const at = e => {
    const r = scrub.getBoundingClientRect()
    return Math.min(1, Math.max(0, (e.clientX - r.left) / r.width))
  }
  scrub.addEventListener('pointermove', e => {
    const f = at(e)
    hover.textContent = clock(f * video.duration)
    hover.style.left = f * 100 + '%'
  })
  scrub.addEventListener('pointerdown', e => {
    e.preventDefault()
    el.focus()
    scrub.setPointerCapture(e.pointerId)
    el.classList.add('dragging')
    seek(at(e) * video.duration)
    scrub.onpointermove = m => seek(at(m) * video.duration)
    scrub.onpointerup = () => { scrub.onpointermove = null; el.classList.remove('dragging') }
  })

  // ↑/↓, j/k and Esc belong to the record card (captured on window); these do not clash.
  el.addEventListener('keydown', e => {
    const act = {
      ' ': toggle, ArrowLeft: () => seek(video.currentTime - STEP), ArrowRight: () => seek(video.currentTime + STEP),
      m: () => { video.muted = !video.muted }, f: fullscreen,
    }[e.key]
    if (!act || e.ctrlKey || e.metaKey || e.altKey) return
    e.preventDefault()
    e.stopPropagation()
    act()
  })

  poster(v).then(p => {
    video.poster = p.url
    info.textContent = `${p.width}×${p.height}, ${v.mime}, ${bytes(v.length)}`
  }, () => {})                              // the player reports its own decode errors
  stream(video, v, ctrl.signal).catch(fail)
  track({ el, ctrl, seen: false })
  paint()
  return el
}
