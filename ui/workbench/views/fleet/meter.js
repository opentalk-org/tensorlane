// Capacity readings: a bar, and `used / total` beside it. The bar shows
// `used` of `total`, clamped, since samples of different sources (cgroup limit
// vs. host free memory) can disagree.
import { h } from '../../lib/h.js'

/** `pressure` colors the bar when a resource nears exhaustion; slot bars omit it. */
export function meter(used, total, pressure = false) {
  const f = total > 0 && used != null ? Math.min(1, Math.max(0, used / total)) : null
  const tone = f == null ? 'none' : pressure && f >= 0.95 ? 'fail' : pressure && f >= 0.85 ? 'warn' : 'ok'
  return h('span.fleet-meter.' + tone, { title: f == null ? 'not sampled' : `${Math.round(f * 100)}%` },
    h('i', { style: { width: f == null ? '0' : `${Math.max(f * 100, f > 0 ? 2 : 0)}%` } }))
}
export const pair = (used, total, fmt) => h('span.fleet-pair', h('span', fmt(used)), h('span.faint', ' / ', fmt(total)))
