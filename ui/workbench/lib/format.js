// Display formatting shared by every view.
export const short = hash => String(hash ?? '').slice(0, 8)

/** Integer counts, including lossless digit strings beyond 2^53. */
export function count(n) {
  if (n == null || n === '') return '-'
  return (/^-?\d+$/.test(String(n)) ? BigInt(n) : Number(n)).toLocaleString('en-US')
}
/** Compact counts for dense surfaces: 1.2k, 3.4M. */
export function compact(n) {
  if (n == null) return '-'
  const v = Number(n)
  if (Math.abs(v) < 1000) return String(v)
  return new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 }).format(v)
}
/** `1 row`, `35 cols`, `1.2K rows`. */
export const counted = (n, word) => `${compact(n)} ${word}${n === 1 ? '' : 's'}`
export const rowsText = n => counted(n, 'row')
export function bytes(n) {
  if (n == null) return '-'
  for (const unit of ['B', 'KiB', 'MiB', 'GiB', 'TiB']) {
    if (n < 1024 || unit === 'TiB') return `${+n.toFixed(n < 10 ? 1 : 0)} ${unit}`
    n /= 1024
  }
}
/**
 * Unix seconds of a time as the API says it: seconds, or from SQL an ISO 8601
 * timestamp, which without a zone is in UTC. Null when it is neither.
 */
export function toEpochSeconds(time) {
  if (time == null || time === '') return null
  const seconds = Number(time)
  if (Number.isFinite(seconds)) return seconds
  const text = String(time).replace(' ', 'T')
  const ms = Date.parse(/T.*(Z|[+-]\d\d:?\d\d)$/i.test(text) || !text.includes('T') ? text : text + 'Z')
  return Number.isNaN(ms) ? null : ms / 1000
}
/** How long ago a time was. */
export function ago(time) {
  const seconds = toEpochSeconds(time)
  if (seconds == null) return ''
  const s = Math.max(0, Date.now() / 1000 - seconds)
  if (s < 45) return 'just now'
  if (s < 3600) return Math.round(s / 60) + 'm ago'
  if (s < 86400) return Math.round(s / 3600) + 'h ago'
  if (s < 86400 * 30) return Math.round(s / 86400) + 'd ago'
  return when(seconds)
}
export function when(time) {
  const seconds = toEpochSeconds(time)
  return seconds == null ? '' : new Date(seconds * 1000).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' })
}
/** The time of day, to the second. */
export function clock(time) {
  const seconds = toEpochSeconds(time)
  return seconds == null ? '' : new Date(seconds * 1000).toLocaleTimeString([], { hour12: false })
}

/** The first names of a list, and how many more there are. */
export const someOf = (names, limit = 12) => names.slice(0, limit).join(', ') + (names.length > limit ? ` and ${names.length - limit} more` : '')
/** `data.tlane:audio_clips` → `audio_clips`; nested names keep their dots. */
export const tableName = key => String(key ?? '').split(':').at(-1)
export const fileOf = key => String(key ?? '').includes(':') ? key.split(':')[0] : ''
