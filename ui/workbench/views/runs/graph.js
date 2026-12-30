// Commit-graph cells: the lane drawing for one row (Git Graph style).
import { s } from '../../lib/h.js'

const LANE = 14, DOT = 4.5
const COLORS = ['var(--accent)', 'var(--ok)', 'var(--purple)', 'var(--stale)', 'var(--k-union)', 'var(--fail)']
const color = i => COLORS[i % COLORS.length]

export function lanesSvg(l, status, height) {
  const width = Math.max(1, l.width) * LANE + 4, x = i => 2 + LANE / 2 + i * LANE, mid = height / 2
  const edge = (from, to, y0, y1) => from === to
    ? s('line', { x1: x(from), y1: y0, x2: x(to), y2: y1, stroke: color(to) })
    : s('path', { d: `M${x(from)} ${y0} C${x(from)} ${(y0 + y1) / 2} ${x(to)} ${(y0 + y1) / 2} ${x(to)} ${y1}`, stroke: color(Math.max(from, to)), fill: 'none' })
  return s('svg.lanes', { width, height, viewBox: `0 0 ${width} ${height}`, style: { color: color(l.lane) } },
    l.top.map(([a, b]) => edge(a, b, 0, mid)),
    l.bottom.map(([a, b]) => edge(a, b, mid, height)),
    s('circle', { cx: x(l.lane), cy: mid, r: DOT, class: 'node ' + status, stroke: color(l.lane) }))
}
// Local changes have not run: a hollow, dashed dot.
/** Whether a version is all that its run was to make. `complete` is that of an earlier server. */
export const finished = status => status === 'succeeded' || status === 'complete'
export const statusOf = c => c.local ? 'local' : finished(c.status) ? 'succeeded' : c.status
