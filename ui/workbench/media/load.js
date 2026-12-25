// Media bytes for the Workbench viewers: ranged reads of a stored file,
// at most four in flight, results kept in a small LRU. Grid cells render on
// every scroll, so everything they draw comes from these caches.
import { send } from '../../session.js'
import { db } from '../host.js'
import { streams } from '../lib/platform.js'

export const LIMIT = 32 << 20          // largest value previewed in full
const CHUNK = 1 << 20, PARALLEL = 4, KEEP = 96 << 20

const bytesCache = new Map()           // media key → {bytes: Promise<ArrayBuffer>, size}, LRU by insertion
let held = 0, active = 0
const waiting = []

async function slot(fn) {
  if (active >= PARALLEL) await new Promise(r => waiting.push(r))
  active++
  try { return await fn() } finally { active--; waiting.shift()?.() }
}

// A link opens one file for ten minutes; every range of it uses the same one.
const LINK_S = 600, links = new Map()  // media key → { url: Promise<string>, until }
function linkTo(v) {
  const known = links.get(v.media)
  if (known && known.until > Date.now()) return known.url
  const url = db().files.url(v.file, { ttlS: LINK_S })
  url.catch(() => links.delete(v.media))
  links.delete(v.media)
  links.set(v.media, { url, until: Date.now() + (LINK_S - 60) * 1000 })
  if (links.size > 512) links.delete(links.keys().next().value)
  return url
}

/** Bytes `[start, end)` of a value. Small ones came with their row. */
export async function range(v, start, end, signal) {
  if (v.file instanceof Uint8Array) return v.file.slice(start, end).buffer
  const r = await send(await linkTo(v), { headers: { Range: `bytes=${start}-${end - 1}` }, signal, redirect: 'error' })
  if (!r.ok) throw Error(`Media read failed (${r.status})`)
  return r.arrayBuffer()
}

/** The whole value, shared by every viewer of the same value. */
export function whole(v) {
  if (v.length > LIMIT) return Promise.reject(Error(`Preview exceeds ${LIMIT >> 20} MiB`))
  const hit = bytesCache.get(v.media)
  if (hit) { bytesCache.delete(v.media); bytesCache.set(v.media, hit); return hit.bytes }
  const bytes = slot(async () => {
    const out = new Uint8Array(v.length)
    for (let at = 0; at < v.length; at += CHUNK) out.set(new Uint8Array(await range(v, at, Math.min(v.length, at + CHUNK))), at)
    return out.buffer
  })
  bytes.catch(() => { if (bytesCache.get(v.media)?.bytes === bytes) { bytesCache.delete(v.media); held -= v.length } })
  bytesCache.set(v.media, { bytes, size: v.length })
  held += v.length
  for (const [k, e] of bytesCache) {
    if (held <= KEEP || k === v.media) break
    bytesCache.delete(k)
    held -= e.size
  }
  return bytes
}

// Video (and any value too large to read whole) streams through the native
// <video> element instead of MediaSource: the element issues its own Range
// requests to /preview/<id>, the playback service worker (ui/playback.js)
// hands each one to this page, and the page answers with `range()` over the
// file link. Any container Chromium can demux works (MP4 with
// its index at the end, unfragmented WebM), seeking needs no container
// parsing, and only the ranges the element asks for are read. MediaSource
// would need fragmented inputs and our own demuxing to seek; blob chunks would
// read the whole value before the first frame.
// Chromium defers loading once it has buffered ahead and later re-requests
// from inside the previous answer, so each stream keeps its recent blocks and
// overlapping requests are served once (measured: 60 MB read for a 44 MB WebM
// without the blocks).
const BLOCK = 512 << 10, ANSWER = 4, BLOCKS_KEPT = 32   // 2 MiB per answer, 16 MiB kept per stream
let worker = null
function playback() {
  return worker ??= (async () => {
    const sw = navigator.serviceWorker
    if (!sw) throw Error('Streaming needs service workers; open the Workbench over https or 127.0.0.1')
    await sw.register('/playback.js')
    await sw.ready
    if (!sw.controller) await new Promise(r => { sw.addEventListener('controllerchange', r, { once: true }); setTimeout(r, 2000) })
    if (!sw.controller) throw Error('The playback worker did not take control of this page; reload it')
    return sw
  })().catch(e => { worker = null; throw e })
}

/** `bytes=a-b`, `bytes=a-` or `bytes=-n` as `[start, end)`, clamped to the value. */
function span(header, size) {
  const m = /^bytes=(\d*)-(\d*)$/.exec(header || 'bytes=0-')
  if (!m || (!m[1] && !m[2])) return null
  const start = m[1] ? +m[1] : Math.max(0, size - +m[2])
  const open = (Math.floor(start / BLOCK) + ANSWER) * BLOCK  // open-ended: up to a block boundary
  const end = Math.min(size, m[1] && m[2] ? +m[2] + 1 : open)
  return start < end ? [start, end] : null
}

/**
 * An embedding host without the playback worker (the VS Code webview) plays
 * a value from its whole bytes: the same ranged reads, then a blob URL.
 * Larger values need `tl ui` in a browser.
 */
async function wholeStream(el, v, signal) {
  if (v.length > LIMIT) throw Error(`Playing values over ${LIMIT >> 20} MiB needs the browser Workbench (tl ui)`)
  const bytes = await whole(v)
  if (signal.aborted) return
  const url = URL.createObjectURL(new Blob([bytes], { type: v.mime }))
  signal.addEventListener('abort', () => {
    el.pause()
    el.removeAttribute('src')
    el.load()
    URL.revokeObjectURL(url)
  }, { once: true })
  el.src = url
}

/** Play `v` in a media element by range; `signal` aborts reads and unloads the element. */
export async function stream(el, v, signal) {
  if (!streams()) return wholeStream(el, v, signal)
  const sw = await playback()
  if (signal.aborted) return
  const id = crypto.randomUUID()
  const blocks = new Map()             // block index → Promise<ArrayBuffer>, LRU by insertion
  function block(i) {
    let b = blocks.get(i)
    if (b) blocks.delete(i)
    else {
      b = range(v, i * BLOCK, Math.min(v.length, (i + 1) * BLOCK), signal)
      b.catch(() => blocks.delete(i))
    }
    blocks.set(i, b)
    if (blocks.size > BLOCKS_KEPT) blocks.delete(blocks.keys().next().value)
    return b
  }
  async function read(start, end) {
    const first = Math.floor(start / BLOCK), parts = []
    for (let i = first; i * BLOCK < end; i++) parts.push(block(i))
    const out = new Uint8Array(end - start)
    ;(await Promise.all(parts)).forEach((b, k) => {
      const at = (first + k) * BLOCK, from = Math.max(start, at), to = Math.min(end, at + b.byteLength)
      out.set(new Uint8Array(b, from - at, to - from), from - start)
    })
    return out.buffer
  }
  async function answer({ source, data, ports }) {
    if (source !== sw.controller || data?.id !== id || !ports[0]) return
    const at = span(data.range, v.length)
    if (!at) return ports[0].postMessage({ bytes: new ArrayBuffer(0), status: 416, headers: { 'content-range': `bytes */${v.length}` } })
    try {
      const bytes = await read(at[0], at[1])
      ports[0].postMessage({ bytes, status: 206, headers: {
        'content-type': v.mime, 'content-length': String(bytes.byteLength), 'accept-ranges': 'bytes',
        'content-range': `bytes ${at[0]}-${at[0] + bytes.byteLength - 1}/${v.length}`, 'cache-control': 'no-store' } }, [bytes])
    } catch { ports[0].postMessage(null) }   // the worker answers 404 and the element reports a media error
  }
  sw.addEventListener('message', answer)
  signal.addEventListener('abort', () => {
    sw.removeEventListener('message', answer)
    el.pause()
    el.removeAttribute('src')
    el.load()
  }, { once: true })
  el.src = '/preview/' + id
}

export const kindOf = v => {
  const m = (v.mime || '').toLowerCase()
  return m.startsWith('audio/') ? 'audio' : m.startsWith('image/') ? 'image' : m.startsWith('video/') ? 'video' : 'binary'
}
