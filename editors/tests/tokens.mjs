// One token vocabulary for both hosts: the language server's legend, the
// extension's custom semantic types, the Tree-sitter highlight captures and
// the Workbench's syntax classes all resolve through ui/workbench/lib/tokens.js.
// The keyword check compares the TextMate grammar's keyword alternations with
// the Tree-sitter keyword captures; it is a vocabulary check, not a full
// TextMate tokenizer run (that would need vscode-textmate and oniguruma).
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { TYPES, CAPTURES, role } from '../../ui/workbench/lib/tokens.js'

const read = path => readFileSync(new URL(path, import.meta.url), 'utf8')

const semantic = read('../../crates/lang/tl-lsp/src/semantic.rs')
const legend = [...semantic.match(/const LEGEND: &\[&str\] = &\[([^\]]*)\]/)[1].matchAll(/"([A-Za-z]+)"/g)].map(m => m[1])
assert(legend.length > 10, 'the LSP legend parses')
for (const kind of legend) assert(kind in TYPES, `LSP token ${kind} has a standard type`)

const contributes = JSON.parse(read('../vscode/package.json')).contributes
const scopes = contributes.semanticTokenScopes[0].scopes
for (const { id, superType } of contributes.semanticTokenTypes) {
  assert.equal(superType, TYPES[id], `${id} falls back to the type the Workbench uses`)
  assert(scopes[id]?.length, `${id} has a TextMate scope for themes without semantic colours`)
}
for (const kind of legend.filter(kind => TYPES[kind] !== kind))
  assert(contributes.semanticTokenTypes.some(t => t.id === kind), `custom LSP token ${kind} is declared`)

const highlights = read('../tree-sitter-tlane/queries/highlights.scm')
const heads = new Set([...highlights.matchAll(/@([a-z]+)/g)].map(m => m[1]))
for (const head of heads) assert(head === 'punctuation' || head in CAPTURES, `capture @${head} maps to a token type`)

const css = read('../../ui/workbench/theme/shell.css')
const roles = new Set([...Object.keys(TYPES), ...Object.values(CAPTURES)].map(role).filter(Boolean))
for (const name of roles) assert(css.includes(`.sx-${name}`), `the Workbench colours role ${name}`)

// Keywords: every TextMate keyword alternation word is a Tree-sitter keyword
// capture, and every Tree-sitter keyword is a TextMate keyword or a
// decorator name (`@batch`, `@order`, `@ranks`, which TextMate scopes as
// attributes after the `@`).
const grammar = JSON.parse(read('../vscode/syntax.json'))
const textmate = new Set(), decorators = new Set()
const visit = rule => {
  if (!rule || typeof rule !== 'object') return
  const names = [rule.name, ...Object.values({ ...rule.captures, ...rule.beginCaptures }).map(c => c.name)].filter(Boolean)
  const source = rule.match || rule.begin
  if (source && names.some(n => /^(keyword|storage\.type|constant\.language|support\.function\.builtin)/.test(n))) {
    const into = source.startsWith('(@)') ? decorators : textmate
    const words = source.replaceAll('\\b(?:co)?group', '\\b(?:group|cogroup)')
    for (const m of words.matchAll(/\\b\((?:\?:)?([a-z]+(?:\|[a-z]+)*)\)|\((?:\?:)?([a-z]+(?:\|[a-z]+)*)\)|\\b([a-z]+)\\b/g))
      for (const word of (m[1] ?? m[2] ?? m[3]).split('|')) into.add(word)
  }
  if (source?.startsWith('(@)')) for (const m of source.matchAll(/\(([a-z]+(?:\|[a-z]+)*)\)/g)) m[1].split('|').forEach(w => decorators.add(w))
  for (const value of Object.values(rule)) Array.isArray(value) ? value.forEach(visit) : visit(value)
}
visit(grammar)
const treeSitter = new Set()
for (const m of highlights.matchAll(/\[([^\]]*)\]\s*@(?:keyword|function\.builtin|constant\.builtin)/g))
  for (const word of m[1].matchAll(/"([a-z]+)"/g)) treeSitter.add(word[1])
for (const m of highlights.matchAll(/"([a-z]+)"\s*@(?:keyword|constant\.builtin)/g)) treeSitter.add(m[1])
// true, false and none are the (boolean) and (none) nodes captured as constants.
assert.match(highlights, /\[\(boolean\) \(none\)\] @constant\.builtin/)
for (const word of ['true', 'false', 'none']) treeSitter.add(word)
assert(textmate.size > 10 && treeSitter.size > 10, 'both keyword sets parse')
assert.deepEqual([...textmate].filter(w => !treeSitter.has(w)), [], 'TextMate keywords are Tree-sitter keywords')
assert.deepEqual([...treeSitter].filter(w => !textmate.has(w) && !decorators.has(w)), [],
  'Tree-sitter keywords are TextMate keywords or decorators')

console.log(`One token map: ${legend.length} LSP kinds, ${heads.size} captures, ${roles.size} Workbench roles, ${treeSitter.size} keywords agree`)
