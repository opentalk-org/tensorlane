// The markdown subset the editor's hovers use: paragraphs, **bold**,
// `code`, fenced blocks, `---` rules and hard breaks. Output is DOM nodes,
// never HTML strings, so hover text cannot inject markup.
import { h } from '../../lib/h.js'

/** Inline spans: **bold**, `code`, and backslash escapes. */
function inline(text) {
  const out = []
  const re = /\*\*(.+?)\*\*|`([^`]+)`|\\(.)/g
  let pos = 0
  for (const m of text.matchAll(re)) {
    if (m.index > pos) out.push(text.slice(pos, m.index))
    if (m[1] != null) out.push(h('b', inline(m[1])))
    else if (m[2] != null) out.push(h('code', m[2]))
    else out.push(m[3])
    pos = m.index + m[0].length
  }
  if (pos < text.length) out.push(text.slice(pos))
  return out
}

/** Render one hover's markdown; `fence(code, lang)` renders a code block. */
export function markdown(source, fence) {
  const blocks = []
  const lines = source.split('\n')
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]
    const open = /^```(\w*)\s*$/.exec(line)
    if (open) {
      const body = []
      while (++i < lines.length && !/^```\s*$/.test(lines[i])) body.push(lines[i])
      blocks.push(fence(body.join('\n'), open[1]))
    } else if (/^---+\s*$/.test(line)) {
      blocks.push(h('hr'))
    } else if (line.trim()) {
      // Consecutive lines form a paragraph; two trailing spaces break it.
      const para = [line]
      while (i + 1 < lines.length && lines[i + 1].trim() && !/^(```|---)/.test(lines[i + 1])) para.push(lines[++i])
      blocks.push(h('p', para.flatMap((l, j) => [...inline(l.replace(/\s+$/, '')), j < para.length - 1 && h('br')])))
    }
  }
  return blocks
}
