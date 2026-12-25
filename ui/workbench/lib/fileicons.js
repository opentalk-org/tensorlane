// File-type icons for the explorer, in the spirit of editor icon themes:
// one recognisable glyph per language, drawn inline (no image assets).
// Colours come from theme variables so dark and light themes both read.
import { s } from './h.js'

const svg = (...children) => s('svg', { class: 'fi', viewBox: '0 0 16 16', 'aria-hidden': 'true' }, ...children)
// Stroke and fill live on the elements, so a glyph never depends on the
// stylesheet having loaded; CSS classes only supply theme colours.
const LINE = { fill: 'none', stroke: 'currentColor', 'stroke-width': 1.3, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }
// Fixed brand fills for language marks; `currentColor` marks take the theme
// colour their CSS class sets (and the text colour if the sheet is missing).
const FILLS = { 'fi-py-a': '#3d7ab8', 'fi-py-b': '#f2c94c', 'fi-rs': '#dea584', 'fi-folder': '#c09553' }
const fill = cls => ({ fill: FILLS[cls] ?? 'currentColor', stroke: 'none' })
const path = (d, cls) => s('path', { d, class: cls, ...(/fi-line/.test(cls) ? LINE : fill(cls)) })
const dot = (cx, cy, r, cls) => s('circle', { cx, cy, r, class: cls, ...fill(cls) })

// A gear's outline: `teeth` square teeth around a ring, as one closed path.
function gear(cx, cy, outer, inner, teeth) {
  const points = []
  for (let i = 0; i < teeth * 4; i++) {
    const r = (i % 4 < 2) ? outer : inner
    const a = ((i - 0.5) / (teeth * 4)) * Math.PI * 2
    points.push(`${(cx + r * Math.cos(a)).toFixed(2)} ${(cy + r * Math.sin(a)).toFixed(2)}`)
  }
  return 'M' + points.join('L') + 'Z'
}
const GEAR = gear(8, 8, 7.2, 5.6, 10)

const GLYPHS = {
  // A small lineage: two sources feeding one result.
  tlane: () => svg(
    path('M4 4.5C8 4.5 8 8 12 8M4 11.5C8 11.5 8 8 12 8', 'fi-line'),
    dot(3.5, 4.5, 2, 'fi-tlane'),
    dot(3.5, 11.5, 2, 'fi-tlane'),
    dot(12.5, 8, 2.5, 'fi-tlane')),
  // The two interlocking snakes.
  py: () => svg(
    path('M7.9 1C4.6 1 4.8 2.4 4.8 2.4v1.5h3.2v.5H3.5S1.4 4.1 1.4 7.6c0 3.4 1.9 3.3 1.9 3.3h1.1V9.3s-.1-1.9 1.9-1.9h3.1s1.8 0 1.8-1.8V2.8S11.5 1 7.9 1zM6.2 2a.6.6 0 1 1 0 1.2.6.6 0 0 1 0-1.2z', 'fi-py-a'),
    path('M8.1 15c3.3 0 3.1-1.4 3.1-1.4v-1.5H8v-.5h4.5s2.1.3 2.1-3.2c0-3.4-1.9-3.3-1.9-3.3h-1.1v1.6s.1 1.9-1.9 1.9H6.6s-1.8 0-1.8 1.8v2.8S4.5 15 8.1 15zm1.7-1a.6.6 0 1 1 0-1.2.6.6 0 0 1 0 1.2z', 'fi-py-b')),
  // A gear with a hub, Rust's mark reduced to its outline.
  rs: () => svg(path(GEAR, 'fi-rs'), s('circle', { cx: 8, cy: 8, r: 2.4, class: 'fi-hole', fill: 'var(--bg-1, #1e1e1e)' })),
  // Settings: two sliders.
  toml: () => svg(path('M2 5h12M2 11h12', 'fi-line'),
    dot(5, 5, 2, 'fi-cfg'), dot(11, 11, 2, 'fi-cfg')),
  // A padlock.
  lock: () => svg(path('M5 7V5a3 3 0 0 1 6 0v2', 'fi-line'), path('M3.5 7h9v7h-9z', 'fi-cfg')),
  // Markdown's M with a down arrow.
  md: () => svg(path('M1.5 4h13v8h-13z', 'fi-line'), path('M3.5 10V6l2 2.2L7.5 6v4M10.5 6v4M9 8.5l1.5 1.5 1.5-1.5', 'fi-line')),
  // Braces.
  json: () => svg(path('M6 2.5C4 2.5 4.5 5 4.5 6.3S3 8 3 8s1.5.4 1.5 1.7S4 13.5 6 13.5M10 2.5c2 0 1.5 2.5 1.5 3.8S13 8 13 8s-1.5.4-1.5 1.7.5 3.8-1.5 3.8', 'fi-line fi-json')),
  // Rows and columns.
  parquet: () => svg(path('M2 3h12v10H2zM2 6.3h12M2 9.6h12M6 3v10', 'fi-line')),
  // A tag.
  html: () => svg(path('M5 4.5L1.5 8 5 11.5M11 4.5L14.5 8 11 11.5M9.2 3L6.8 13', 'fi-line fi-html')),
  // A database cylinder.
  sql: () => svg(s('ellipse', { cx: 8, cy: 4, rx: 5, ry: 2, class: 'fi-line fi-sql', ...LINE }),
    path('M3 4v8c0 1.1 2.2 2 5 2s5-.9 5-2V4M3 8c0 1.1 2.2 2 5 2s5-.9 5-2', 'fi-line fi-sql')),
  // Anything else: a page with a folded corner.
  file: () => svg(path('M3.5 1.5h6l3 3v10h-9z', 'fi-line'), path('M9.5 1.5v3h3', 'fi-line')),
}
const ALIASES = { lock: 'lock', yaml: 'toml', yml: 'toml', cfg: 'toml', ini: 'toml', jsonl: 'json', htm: 'html', pyi: 'py' }

/** The icon for a file path, by extension. */
export function fileIcon(filePath) {
  const name = filePath.split('/').pop()
  const ext = name.includes('.') ? name.split('.').pop().toLowerCase() : ''
  const key = GLYPHS[ext] ? ext : ALIASES[ext]
  return (GLYPHS[key] ?? GLYPHS.file)()
}

/** A folder, drawn open while its contents show. */
export function folderIcon(open) {
  return svg(open
    ? path('M1.5 4V3a1 1 0 0 1 1-1h3.5l1.5 1.5h6a1 1 0 0 1 1 1V6H4.2a1 1 0 0 0-.95.68L1.5 12zM1.5 13l2-6h12l-2 6z', 'fi-folder')
    : path('M1.5 3a1 1 0 0 1 1-1h3.5l1.5 1.5h6a1 1 0 0 1 1 1V13a1 1 0 0 1-1 1h-11a1 1 0 0 1-1-1z', 'fi-folder'))
}
