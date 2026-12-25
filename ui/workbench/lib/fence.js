// Colors for code blocks inside editor hovers, in the token form the source
// view paints ({line → [{start, length, kind}]}). `tlane`, `python` and `rust`
// use the Tree-sitter grammars of source tabs; `typescript`
// is the editor's schema block (`interface name { field: type;  // op(…) }`,
// the Fieldgraph hover form), so only that shape is recognized.
import { h } from './h.js'
import { captures, line as paint } from './highlight.js'

function schema(code) {
  const out = new Map()
  code.split('\n').forEach((text, i) => {
    const tokens = []
    const comment = text.indexOf('//')
    if (comment >= 0) tokens.push({ start: comment, length: text.length - comment, kind: 'comment' })
    const body = comment >= 0 ? text.slice(0, comment) : text
    const head = /^(\s*)(interface)(\s+)([^\s{]+)/.exec(body)
    if (head) {
      tokens.push({ start: head[1].length, length: 9, kind: 'keyword' })
      tokens.push({ start: head[1].length + 9 + head[3].length, length: head[4].length, kind: 'table' })
    } else {
      const field = /^(\s*)(\w+)(\??:\s*)([^;]*)/.exec(body)
      if (field) {
        tokens.push({ start: field[1].length, length: field[2].length, kind: 'property' })
        const at = field[1].length + field[2].length + field[3].length
        for (const m of field[4].matchAll(/\w+/g)) tokens.push({ start: at + m.index, length: m[0].length, kind: 'type' })
      }
    }
    if (tokens.length) out.set(i, tokens)
  })
  return out
}

const GRAMMARS = new Set(['tlane', 'python', 'rust'])

/** A highlighted `<pre>` for one fenced block; Tree-sitter colors arrive when the grammar is ready. */
export function fence(code, lang) {
  const lines = code.split('\n')
  const draw = tokens => lines.map((l, i) => h('div', paint(l, tokens.get(i))))
  const pre = h('pre.hv-code', draw(lang === 'typescript' ? schema(code) : new Map()))
  if (GRAMMARS.has(lang)) captures(code, lang).then(found => pre.replaceChildren(...draw(found)), () => {})
  return pre
}
