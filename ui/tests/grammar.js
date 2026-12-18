// Load the shipped Workbench grammar independently of the server executable.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { Language, Parser, Query } from 'web-tree-sitter'

const file = name => new URL(name, import.meta.url)
await Parser.init({ wasmBinary: readFileSync(file('../assets/tree-sitter.wasm')) })
const language = await Language.load(readFileSync(file('../assets/tlane.wasm')))
const parser = new Parser()
parser.setLanguage(language)
const query = new Query(language, readFileSync(file('../../editors/tree-sitter-tlane/queries/highlights.scm'), 'utf8'))
const joined = parser.parse('let x = f(a,b cogroup by a.id == b.uid)')
assert.equal(joined.rootNode.hasError, false)
assert(query.captures(joined.rootNode).some(({ name, node }) => name === 'operator' && node.text === '=='))
joined.delete()
const vector = parser.parse('let x = f(t, batch=4, @batch<=10)')
assert.equal(vector.rootNode.hasError, false)
assert(query.captures(vector.rootNode).some(({ name, node }) => name === 'operator' && node.text === '<='))
vector.delete()
for (const option of ['@count=2', '@batch<2', '@batch>=3', '@ranks<=2']) {
  const tree = parser.parse('let x = f(t, ' + option + ')')
  assert(tree.rootNode.hasError, option)
  tree.delete()
}
for (const clause of ['a.id = b.uid', 'a.id == b.uid = c.id', 'a.id == b.uid and a.day = b.day']) {
  const tree = parser.parse('let x = f(a,b cogroup by ' + clause + ')')
  assert(tree.rootNode.hasError, clause)
  tree.delete()
}
for (const args of ['t all', 't by t.id', 'a,b where a.id == b.uid', 't group all group by t.id']) {
  const tree = parser.parse('let x = f(' + args + ')')
  assert(tree.rootNode.hasError, args)
  tree.delete()
}
const selection = parser.parse('let x = run[Score]')
assert(selection.rootNode.hasError)
selection.delete()
const ports = parser.parse('let (a: A, b: B) = f(t group all)')
assert.equal(ports.rootNode.hasError, false)
assert(query.captures(ports.rootNode).some(({ name, node }) => name === 'type' && node.text === 'B'))
ports.delete()
for (const pattern of ['(a: A, b)', '(a, b: B)']) {
  const tree = parser.parse('let ' + pattern + ' = f(t)')
  assert(tree.rootNode.hasError, pattern)
  tree.delete()
}
const builtins = new Set()
const keywords = new Set()
const snippets = [
  'external t: { key id: int } let u = t extend { v = f(t.id) }',
  'let x = f(t, broadcast(a), latest(b), secret("X"), @batch<=4)',
  'let y = f(t group all, @order="ready")',
  'let z = f(t, @ranks=3)',
  'let q = f(a,b cogroup by a.id == b.id and a.n == b.n)',
]
for (const source of snippets) {
  const tree = parser.parse(source)
  assert.equal(tree.rootNode.hasError, false, source)
  for (const { node, name: capture } of query.captures(tree.rootNode)) {
    if (capture === 'keyword') keywords.add(node.text)
    if (capture === 'function.builtin') builtins.add(node.text)
  }
  tree.delete()
}
for (const name of ['broadcast', 'latest', 'secret']) assert(builtins.has(name), name)
for (const name of ['external', 'extend', 'all', 'by', 'group', 'cogroup', 'and', 'batch', 'ranks', 'key', 'order']) assert(keywords.has(name), name)
console.log('Workbench grammar and highlights passed for', snippets.length, 'syntax samples')
