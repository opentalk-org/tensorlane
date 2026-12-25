// One component per value type, sized for a 26px grid row. The opened card
// (Data tab) shows the full value; cells stay one line.
import { h, s, icon } from '../lib/h.js'
import { bytes } from '../lib/format.js'
import { kindOf } from '../media/load.js'
import { audioCell } from '../media/audio.js'
import { imageCell } from '../media/image.js'
import { videoCell } from '../media/video.js'

export const isMedia = v => v && typeof v === 'object' && typeof v.media === 'string' && typeof v.length === 'number'
export const isNumericType = t => /^(u?int|float|decimal)\d*\??$/i.test(String(t ?? ''))

/** Plain text of a value, used for copy, export and tooltips. */
export function text(v) {
  if (v == null) return 'null'
  if (isMedia(v)) return `<${v.mime || 'binary'} ${v.length} bytes>`
  return typeof v === 'object' ? JSON.stringify(v, (_, x) => typeof x === 'bigint' ? x.toString() : x) : String(v)
}

const isNum = x => typeof x === 'number' || typeof x === 'bigint' || (typeof x === 'string' && /^-?\d+(\.\d+)?(e-?\d+)?$/i.test(x))
const fmt = v => {
  const n = Number(v)
  if (!Number.isFinite(n) || /^-?\d+$/.test(String(v))) return String(v)
  return Math.abs(n) >= 1e6 || (Math.abs(n) < 1e-3 && n !== 0) ? n.toExponential(3) : String(+n.toPrecision(6))
}

/** Integers get digit grouping; floats show the fraction dimmer than the whole part. */
function number(v, type) {
  const str = String(v)
  if (/^-?\d+$/.test(str)) {
    const neg = str.startsWith('-'), digits = neg ? str.slice(1) : str
    return h('span.v-int', { class: neg ? 'neg' : '' }, (neg ? '−' : '') + digits.replace(/\B(?=(\d{3})+(?!\d))/g, '\u2009'))
  }
  const f = fmt(v), at = f.search(/[.e]/)
  return h('span.v-float', { class: Number(v) < 0 ? 'neg' : '' }, at < 0 ? f : [f.slice(0, at), h('span.frac', f.slice(at))])
}

/** Numeric vector: dimension chip, a sparkline (or bars when short), range. */
function vector(v) {
  const nums = v.map(Number), lo = Math.min(...nums), hi = Math.max(...nums), span = hi - lo || 1
  const w = 64, ht = 16
  const shape = nums.length <= 16
    ? s('svg', { class: 'v-bars', width: w, height: ht, viewBox: `0 0 ${w} ${ht}` }, nums.map((x, i) => {
      const bw = w / nums.length, zero = lo >= 0 ? ht : hi <= 0 ? 0 : ht * hi / (hi - lo), y = ht - (x - lo) / span * ht
      return s('rect', { x: i * bw + .5, width: Math.max(1, bw - 1), y: Math.min(y, zero), height: Math.max(1, Math.abs(zero - y)), class: x < 0 ? 'neg' : '' })
    }))
    : s('svg', { class: 'v-spark', width: w, height: ht, viewBox: `0 0 ${w} ${ht}` },
      s('polyline', { points: nums.slice(0, 256).map((x, i, a) => `${i / Math.max(1, a.length - 1) * w},${ht - 1 - (x - lo) / span * (ht - 2)}`).join(' ') }))
  return h('span.v-vec', h('span.dim', nums.length + 'd'), shape, h('span.range', fmt(lo), h('span.faint', ' … '), fmt(hi)))
}

/** Strings: short identifiers as mono tags, URLs with a link glyph, prose as text. */
function string(str) {
  if (str === '') return h('span.v-empty', 'empty')
  if (/^https?:\/\/\S+$/.test(str)) return h('span.v-url', icon('link', 'small'), str)
  if (str.length <= 48 && /^[\w.:/@-]+$/.test(str) && /[_\d:/.-]/.test(str)) return h('span.v-id', str)
  const one = str.replace(/\s+/g, ' ')
  return h('span.v-str', one.length > 240 ? one.slice(0, 240) + '…' : one, str.length > 60 && h('span.len', str.length + ' ch'))
}

function media(v) {
  const kind = kindOf(v)
  if (kind === 'audio') return audioCell(v)
  if (kind === 'image') return imageCell(v)
  if (kind === 'video') return videoCell(v)
  return h('span.v-blob', icon('file', 'small'), h('span', v.mime || 'bytes'), h('span.faint', bytes(v.length)))
}

export function cell(v, type) {
  if (v == null) return h('span.v-null', '∅')
  if (isMedia(v)) return media(v)
  if (typeof v === 'boolean') return h('span.v-bool.' + v, h('i'), v ? 'true' : 'false')
  if (Array.isArray(v)) {
    if (!v.length) return h('span.v-empty', '[ ]')
    if (v.length >= 2 && v.every(isNum)) return vector(v)
    if (v.every(x => typeof x === 'string')) return h('span.v-tags', h('span.dim', v.length), v.slice(0, 6).map(x => h('span.tag', x)))
    if (v.every(x => x && typeof x === 'object' && !Array.isArray(x)))
      return h('span.v-rows', icon('table', 'small'), `${v.length} × ${Object.keys(v[0]).length}`, h('span.faint', Object.keys(v[0]).slice(0, 4).join(', ')))
    return h('span.v-tags', h('span.dim', v.length), v.slice(0, 6).map(x => h('span.tag', text(x))))
  }
  if (typeof v === 'object') return h('span.v-obj', Object.entries(v).slice(0, 4).map(([k, x]) => h('span.kv', h('span.k', k), h('span.v', text(x).slice(0, 40)))))
  if (typeof v === 'number' || typeof v === 'bigint' || isNumericType(type)) return number(v, type)
  return string(String(v))
}
