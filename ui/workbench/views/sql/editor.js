// SQL editor: a transparent textarea over a highlighted copy of its text.
import { h } from '../../lib/h.js'
import { line as paint } from '../../lib/highlight.js'

// A line lexer is enough for coloring; the owner parses and validates.
const KEYWORDS = /^(select|from|where|group|by|order|limit|offset|having|join|left|right|inner|outer|full|cross|on|using|as|and|or|not|in|is|null|like|ilike|between|case|when|then|else|end|distinct|with|union|all|except|intersect|asc|desc|nulls|first|last|true|false|over|partition|cast|exists|filter|window|lateral|unnest|values)$/i
function lex(text) {
  const out = []
  const re = /(--.*$)|('(?:[^']|'')*'?)|("(?:[^"]|"")*"?)|(\b\d+(?:\.\d+)?(?:e[+-]?\d+)?\b)|([A-Za-z_][\w$]*)(\s*\()?|([<>=!]=?|[-+*/%|]+)/g
  for (let m; (m = re.exec(text));) {
    const kind = m[1] ? 'comment' : m[2] ? 'string' : m[3] ? 'table' : m[4] ? 'number'
      : m[5] ? (KEYWORDS.test(m[5]) ? 'sqlKeyword' : m[6] ? 'sqlFunction' : null) : m[7] ? 'operator' : null
    if (kind) out.push({ start: m.index, length: (m[5] ?? m[0]).length, kind })
  }
  return out
}

/** ⌘/Ctrl+Enter runs the selection (or everything); Esc calls `onEscape`. */
export function editor({ value = '', onRun, onEscape, onChange }) {
  const input = h('textarea.sqlin', { spellcheck: 'false', value, 'aria-label': 'SQL query' })
  const shade = h('pre.sqlshade', { 'aria-hidden': 'true' })
  const el = h('div.sqled', shade, input)
  // The editor is as tall as its text (the theme sets the least and the most).
  const repaint = () => {
    const lines = input.value.split('\n')
    shade.replaceChildren(...lines.flatMap(l => [...paint(l, lex(l)), '\n']))
    el.style.setProperty('--lines', String(lines.length))
    onChange?.(input.value)
  }
  input.addEventListener('input', repaint)
  input.addEventListener('scroll', () => { shade.scrollTop = input.scrollTop; shade.scrollLeft = input.scrollLeft })
  input.addEventListener('keydown', e => {
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') { e.preventDefault(); onRun() }
    else if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); onEscape?.() }
    else if (e.key === 'Tab' && !e.shiftKey) { e.preventDefault(); input.setRangeText('  ', input.selectionStart, input.selectionEnd, 'end'); repaint() }
  })
  repaint()
  return {
    el,
    /** The selected text when there is a selection, otherwise the whole query. */
    query: () => (input.selectionStart !== input.selectionEnd ? input.value.slice(input.selectionStart, input.selectionEnd) : input.value).trim(),
    text: () => input.value,
    set(text) { input.value = text; input.setSelectionRange(text.length, text.length); repaint() },
    insert(text) { input.setRangeText(text, input.selectionStart, input.selectionEnd, 'end'); input.focus(); repaint() },
    focus: () => input.focus(),
  }
}
