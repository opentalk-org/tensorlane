// Syntax coloring: LSP semantic tokens (from the compiler) win over
// overlapping Tree-sitter captures, which cover SQL splices and anything the
// compiler skipped. Output is DOM, never HTML strings.
import { h } from './h.js'
import { syntax } from '../../syntax.js'
import { role } from './tokens.js'

/** Decode LSP delta-encoded semantic tokens into {line → [{start, length, kind}]}. */
export function semantic(data, legend) {
  const out = new Map()
  let line = 0, start = 0
  for (let i = 0; i + 4 < (data?.length ?? 0); i += 5) {
    line += data[i]
    start = (data[i] ? 0 : start) + data[i + 1]
    if (!out.has(line)) out.set(line, [])
    out.get(line).push({ start, length: data[i + 2], kind: legend[data[i + 3]] })
  }
  return out
}
/** The Tree-sitter language of a source path, or null when there is none. */
export function language(path) {
  return path.endsWith('.tlane') ? 'tlane' : path.endsWith('.py') ? 'python' : path.endsWith('.rs') ? 'rust'
    : /\.(toml|lock)$/.test(path) ? 'toml' : null
}
/** Tree-sitter captures by line; no language means no colors. */
export async function captures(text, lang = 'tlane') {
  const out = new Map()
  if (!lang) return out
  if (lang === 'toml') return toml(text)
  for (const t of await syntax(text, lang)) {
    if (!out.has(t.line)) out.set(t.line, [])
    out.get(t.line).push(t)
  }
  return out
}
/** One line as spans; `primary` tokens win over `secondary` ones. */
export function line(text, primary = [], secondary = []) {
  const tokens = [...primary]
  for (const t of secondary) if (!tokens.some(s => s.start < t.start + t.length && t.start < s.start + s.length)) tokens.push(t)
  tokens.sort((a, b) => a.start - b.start)
  const out = []
  let pos = 0
  // Leading spaces are their own span, so the view can widen indentation
  // (`indentWidth`) while the text, and so every offset, stays the source's.
  const lead = /^ +/.exec(text)?.[0].length ?? 0
  if (lead && !tokens.some(t => t.start < lead)) { out.push(h('span.ind', text.slice(0, lead))); pos = lead }
  for (const t of tokens) {
    if (t.start < pos) continue
    if (t.start > pos) out.push(text.slice(pos, t.start))
    pos = t.start + t.length
    // A kind without a colour (punctuation) stays a span so source links still find it.
    out.push(h('span.sx-' + (role(t.kind) ?? 'plain'), text.slice(t.start, pos)))
  }
  if (pos < text.length) out.push(text.slice(pos))
  return out
}

/**
 * Letter spacing that draws one indentation level of `text` as 4 columns, as
 * Python is written (a 2-space .tlane file reads cramped otherwise). The
 * level is the smallest indentation in the file; '0' when it is 4 or more.
 */
export function indentWidth(text) {
  let unit = 0
  for (const m of text.matchAll(/^( +)\S/gm)) if (!unit || m[1].length < unit) unit = m[1].length
  return unit && unit < 4 ? `${4 / unit - 1}ch` : '0'
}

// Manifests and lock files (tl.toml, tl.lock, uv.lock, Cargo.lock) are TOML,
// which has no Tree-sitter grammar here; a line scanner colours them.
const TOML = /(#.*$)|("(?:[^"\\]|\\.)*"|'[^']*')|^(\s*\[\[?[^\]]*\]\]?)|^(\s*[\w.\-"]+)(?=\s*=)|\b(true|false|\d[\d_.:\-TZ+]*)\b/g
function toml(text) {
  const out = new Map()
  text.split('\n').forEach((l, i) => {
    const tokens = [...l.matchAll(TOML)].map(m => ({ start: m.index, length: m[0].length,
      kind: m[1] ? 'comment' : m[2] ? 'string' : m[3] ? 'table' : m[4] ? 'property' : 'number' }))
    if (tokens.length) out.set(i, tokens)
  })
  return out
}
