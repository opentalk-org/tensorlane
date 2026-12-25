// Display formatting shared by every view.
export const short = hash => String(hash ?? '').slice(0, 8)

/** Integer counts, including lossless digit strings beyond 2^53. */
export function count(n) {
  if (n == null || n === '') return '—'
  return (/^-?\d+$/.test(String(n)) ? BigInt(n) : Number(n)).toLocaleString('en-US')
}
/** Compact counts for dense surfaces: 1.2k, 3.4M. */
export function compact(n) {
  if (n == null) return '—'
  const v = Number(n)
  if (Math.abs(v) < 1000) return String(v)
  return new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 }).format(v)
}
export function bytes(n) {
  if (n == null) return '—'
  for (const unit of ['B', 'KiB', 'MiB', 'GiB', 'TiB']) {
    if (n < 1024 || unit === 'TiB') return `${+n.toFixed(n < 10 ? 1 : 0)} ${unit}`
    n /= 1024
  }
}
/** Relative time from Unix seconds. */
export function ago(seconds) {
  if (!seconds) return ''
  const s = Math.max(0, Date.now() / 1000 - seconds)
  if (s < 45) return 'just now'
  if (s < 3600) return Math.round(s / 60) + 'm ago'
  if (s < 86400) return Math.round(s / 3600) + 'h ago'
  if (s < 86400 * 30) return Math.round(s / 86400) + 'd ago'
  return when(seconds)
}
export const when = seconds => new Date(seconds * 1000).toLocaleString(undefined,
  { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' })

/** `data.tlane:audio_clips` → `audio_clips`; nested names keep their dots. */
export const tableName = key => String(key ?? '').split(':').at(-1)
export const fileOf = key => String(key ?? '').includes(':') ? key.split(':')[0] : ''
