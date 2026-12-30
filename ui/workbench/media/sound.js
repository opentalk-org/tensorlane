// Audio clips without the browser's player: bounded decoding into a
// fixed-resolution envelope, and one shared Web Audio engine that plays a
// single clip at a time. Views hold no state of their own (grid cells are
// rebuilt on every scroll frame); they read everything here by ticket.
import { whole } from './load.js'
import { limiter } from './limit.js'
import { onScreen } from './lifetime.js'

const BUCKETS = 2048        // envelope resolution per clip; views reduce it to their bar count
const slot = limiter(2)     // decodes in flight
const KEEP_PCM = 8          // decoded clips kept for instant playback
const KEEP_INFO = 2000      // envelopes kept (16 KiB each)

const pending = new Map()   // ticket → Promise<Info>
/** Resolved envelopes, read synchronously so rebuilt cells draw without a skeleton frame. */
export const ready = new Map()  // ticket → {peak, power, top, duration, rate, channels, bits}
const pcm = new Map()       // ticket → AudioBuffer, LRU by insertion

/** The view asking for this clip left the page before its turn came. */
export class Gone extends Error {}

/** Rate, channels and bit depth from a RIFF/WAVE `fmt ` chunk; null for other containers. */
function wavHeader(bytes) {
  const d = new DataView(bytes)
  if (d.byteLength < 12 || d.getUint32(0) !== 0x52494646 || d.getUint32(8) !== 0x57415645) return null
  for (let at = 12; at + 8 <= d.byteLength;) {
    const size = d.getUint32(at + 4, true)
    if (d.getUint32(at) === 0x666d7420 && at + 24 <= d.byteLength)
      return { rate: d.getUint32(at + 12, true), channels: d.getUint16(at + 10, true), bits: d.getUint16(at + 22, true) }
    at += 8 + size + (size & 1)
  }
  return null
}

// decodeAudioData resamples to its context's rate, so the source rate comes
// from the header and WAV decodes at that rate. An OfflineAudioContext needs
// no user gesture; the live context is created on the first play.
async function decode(bytes) {
  const head = wavHeader(bytes)
  const rate = Math.min(768000, Math.max(3000, head?.rate || 48000))
  const buffer = await new OfflineAudioContext(1, 1, rate).decodeAudioData(bytes.slice(0))  // the bytes are shared through the cache
  return { buffer, head }
}

/** Peak (max |x| over channels) and mean power per bucket, plus the clip's peak. */
function envelope(buffer) {
  const n = buffer.length, count = Math.min(BUCKETS, n)
  const peak = new Float32Array(count), power = new Float32Array(count)
  const channels = Array.from({ length: buffer.numberOfChannels }, (_, c) => buffer.getChannelData(c))
  let top = 0
  for (let b = 0; b < count; b++) {
    const from = Math.floor(b * n / count), to = Math.floor((b + 1) * n / count)
    let m = 0, sum = 0
    for (const data of channels) for (let i = from; i < to; i++) {
      const x = data[i], a = x < 0 ? -x : x
      if (a > m) m = a
      sum += x * x
    }
    peak[b] = m
    power[b] = sum / ((to - from) * channels.length)
    if (m > top) top = m
  }
  return { peak, power, top }
}

function keep(ticket, buffer) {
  pcm.delete(ticket)
  pcm.set(ticket, buffer)
  if (pcm.size > KEEP_PCM) pcm.delete(pcm.keys().next().value)
}

const decoding = new Map()  // ticket → Promise<{buffer, head}>
const shown = ticket => !!document.querySelector(`[data-audio="${CSS.escape(ticket)}"]`)

/** Decode a clip, once for everyone who asks meanwhile, unless it left the page before its turn. */
function load(v) {
  const running = decoding.get(v.media)
  if (running) return running
  const p = slot(async () => {
    if (!shown(v.media)) throw new Gone('Clip left the page before decoding')
    const found = await decode(await whole(v))
    keep(v.media, found.buffer)
    return found
  })
  const done = () => decoding.delete(v.media)
  p.then(done, done)
  decoding.set(v.media, p)
  return p
}

/** The envelope of a clip, computed once per ticket. */
export function analyse(v) {
  let p = pending.get(v.media)
  if (p) return p
  p = (async () => {
    await new Promise(requestAnimationFrame)          // views are built before they are attached
    const { buffer, head } = await load(v)
    const info = { ...envelope(buffer), duration: buffer.duration,
      rate: head?.rate ?? null, channels: head?.channels ?? buffer.numberOfChannels, bits: head?.bits ?? null }
    ready.set(v.media, info)
    return info
  })()
  p.catch(() => { if (pending.get(v.media) === p) pending.delete(v.media) })
  pending.set(v.media, p)
  if (pending.size > KEEP_INFO) {
    const old = pending.keys().next().value
    pending.delete(old)
    ready.delete(old)
  }
  return p
}

async function pcmOf(v) {
  const hit = pcm.get(v.media)
  if (hit) { keep(v.media, hit); return hit }
  return (await load(v)).buffer
}

// Engine. `seq` cancels a play still awaiting bytes when a newer action arrives,
// so two quick clicks never leave two sources running.
// `wanted` is the clip of the newest play.
let ctx = null, gain = null, seq = 0, wanted = null
// `started` is the context time at which `offset` seconds of the clip had played.
const now = { ticket: null, source: null, started: 0, offset: 0, playing: false, duration: 0 }
let changed = () => {}
/** Called after every play, pause, seek and end. */
export const onChange = fn => { changed = fn }
export const currentTicket = () => now.ticket
export const isPlaying = ticket => now.playing && now.ticket === ticket

// Playback settings apply to every clip and outlive the tab.
export const RATES = [0.5, 0.75, 1, 1.25, 1.5, 2]
const STORED = 'tl-audio'
/** Read here, change with `setPrefs`. */
export const prefs = { rate: 1, loop: false, volume: 1, muted: false }
try {
  const { rate, loop, volume, muted } = JSON.parse(localStorage.getItem(STORED)) ?? {}
  if (RATES.includes(rate)) prefs.rate = rate
  if (Number.isFinite(volume)) prefs.volume = Math.min(1, Math.max(0, volume))
  prefs.loop = loop === true
  prefs.muted = muted === true
} catch { /* no storage in this host, or not ours */ }

export function setPrefs(change) {
  Object.assign(prefs, change)
  try { localStorage.setItem(STORED, JSON.stringify(prefs)) } catch { /* they last as long as the page */ }
  if (gain) gain.gain.setTargetAtTime(loudness(), ctx.currentTime, 0.01)   // a step would click
  if (now.source) tune()
  changed()
}
const loudness = () => prefs.muted ? 0 : prefs.volume ** 2    // about even steps to the ear
// Only the record card has a loop button, so only a clip with an open card repeats.
const carded = ticket => [...document.querySelectorAll(`.au-card[data-audio="${CSS.escape(ticket)}"]`)].some(onScreen)
const loops = ticket => prefs.loop && carded(ticket)

/** Give the playing source the current settings, counting time anew from here. */
function tune() {
  now.offset = position(now.ticket)
  now.started = ctx.currentTime
  now.source.playbackRate.value = prefs.rate
  now.source.loop = loops(now.ticket)
}
/** Called on every frame of playback: opening the card of a clip that plays in the grid may loop it. */
export function follow() { if (now.source && now.source.loop !== loops(now.ticket)) tune() }

/** A card of `ticket` closed: end its sound and any play still loading, unless a rebuilt card took over. */
export function release(ticket) {
  if (carded(ticket)) return
  if (wanted === ticket) seq++
  if (!isPlaying(ticket)) return
  halt()
  changed()
}

/** Seconds into `ticket`; 0 for any clip but the current one. */
export function position(ticket) {
  if (ticket !== now.ticket) return 0
  if (!now.playing) return now.offset
  const at = now.offset + (ctx.currentTime - now.started) * now.source.playbackRate.value
  return now.source.loop && now.duration > 0 ? at % now.duration : Math.min(now.duration, at)
}

function halt() {
  if (now.source) {
    now.offset = position(now.ticket)
    now.source.onended = null
    now.source.stop()
  }
  now.source = null
  now.playing = false
}

export async function play(v, from) {
  const token = ++seq
  wanted = v.media
  const info = await analyse(v)
  const buffer = await pcmOf(v)
  if (!ctx) {
    ctx = new AudioContext()
    gain = ctx.createGain()
    gain.gain.value = loudness()
    gain.connect(ctx.destination)
  }
  if (ctx.state !== 'running') await ctx.resume()
  if (token !== seq) return
  halt()
  for (const video of document.querySelectorAll('video')) video.pause()  // one thing plays at a time
  const at = from ?? (now.ticket === v.media && now.offset < info.duration - 0.02 ? now.offset : 0)
  const source = ctx.createBufferSource()
  source.buffer = buffer
  source.playbackRate.value = prefs.rate
  source.loop = loops(v.media)
  source.connect(gain)
  source.onended = () => {
    if (now.source !== source) return
    Object.assign(now, { source: null, playing: false, offset: 0 })
    changed()
  }
  source.start(0, at)
  Object.assign(now, { ticket: v.media, source, started: ctx.currentTime, offset: at, playing: true, duration: info.duration })
  changed()
}

export function pause() {
  seq++
  halt()
  changed()
}

export const toggle = v => isPlaying(v.media) ? pause() : play(v)

/** Move the playhead to `t` seconds; a playing clip keeps playing from there. */
export function seek(v, t) {
  const info = ready.get(v.media)
  if (!info) return
  t = Math.min(info.duration, Math.max(0, t))
  if (isPlaying(v.media)) return play(v, t)
  seq++
  halt()
  Object.assign(now, { ticket: v.media, offset: t, duration: info.duration })
  changed()
}
