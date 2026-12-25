// Audio clips without the browser's player: bounded decoding into a
// fixed-resolution envelope, and one shared Web Audio engine that plays a
// single clip at a time. Views hold no state of their own (grid cells are
// rebuilt on every scroll frame); they read everything here by ticket.
import { whole } from './load.js'

const BUCKETS = 2048        // envelope resolution per clip; views reduce it to their bar count
const DECODERS = 2          // decodes in flight; waiting ones run newest first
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

let decoding = 0
const waiting = []
const shown = ticket => !!document.querySelector(`[data-audio="${CSS.escape(ticket)}"]`)

/** Decode once per ticket, at most DECODERS at a time, skipping clips no longer on the page. */
export function analyse(v) {
  let p = pending.get(v.media)
  if (p) return p
  p = (async () => {
    await new Promise(requestAnimationFrame)          // views are built before they are attached
    while (decoding >= DECODERS) await new Promise(r => waiting.push(r))
    decoding++
    try {
      if (!shown(v.media)) throw new Gone('Clip left the page before decoding')
      const { buffer, head } = await decode(await whole(v))
      keep(v.media, buffer)
      const info = { ...envelope(buffer), duration: buffer.duration,
        rate: head?.rate ?? null, channels: head?.channels ?? buffer.numberOfChannels, bits: head?.bits ?? null }
      ready.set(v.media, info)
      return info
    } finally { decoding--; waiting.pop()?.() }
  })()
  p.catch(() => pending.delete(v.media))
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
  const { buffer } = await decode(await whole(v))
  keep(v.media, buffer)
  return buffer
}

// Engine. `seq` cancels a play still awaiting bytes when a newer action arrives,
// so two quick clicks never leave two sources running.
let ctx = null, seq = 0
const now = { ticket: null, source: null, started: 0, offset: 0, playing: false, duration: 0 }
let changed = () => {}
/** Called after every play, pause, seek and end. */
export const onChange = fn => { changed = fn }
export const currentTicket = () => now.ticket
export const isPlaying = ticket => now.playing && now.ticket === ticket

/** Seconds into `ticket`; 0 for any clip but the current one. */
export function position(ticket) {
  if (ticket !== now.ticket) return 0
  return now.playing ? Math.min(now.duration, now.offset + ctx.currentTime - now.started) : now.offset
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
  const info = await analyse(v)
  const buffer = await pcmOf(v)
  ctx ??= new AudioContext()
  if (ctx.state !== 'running') await ctx.resume()
  if (token !== seq) return
  halt()
  for (const video of document.querySelectorAll('video')) video.pause()  // one thing plays at a time
  const at = from ?? (now.ticket === v.media && now.offset < info.duration - 0.02 ? now.offset : 0)
  const source = ctx.createBufferSource()
  source.buffer = buffer
  source.connect(ctx.destination)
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
