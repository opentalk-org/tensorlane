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
const projected = parser.parse('let x = t pick { a, b, } extend { c = f(t.a) } omit { b }')
assert.equal(projected.rootNode.hasError, false, projected.rootNode.toString())
const omit = projected.rootNode.firstNamedChild.childForFieldName('value')
assert.equal(omit.childForFieldName('operator').text, 'omit')
const extend = omit.childForFieldName('source')
assert.equal(extend.type, 'extend')
const pick = extend.childForFieldName('source')
assert.equal(pick.childForFieldName('operator').text, 'pick')
assert.deepEqual(pick.childrenForFieldName('column').map(n => n.text), ['a', 'b'])
projected.delete()
const spread = parser.parse('let x = [...a, ...b] pick { id, aug?, text, omit?, }')
assert.equal(spread.rootNode.hasError, false, spread.rootNode.toString())
const shared = spread.rootNode.firstNamedChild.childForFieldName('value')
assert.deepEqual(shared.childrenForFieldName('column').map(n => n.text), ['id', 'aug', 'text', 'omit'])
assert.deepEqual(shared.childrenForFieldName('optional').map(n => n.previousSibling.text), ['aug', 'omit'])
assert.deepEqual(query.captures(shared).filter(({name, node}) =>
  name === 'property' || (name === 'operator' && node.text === '?')).map(({node}) => node.text),
  ['id', 'aug', '?', 'text', 'omit', '?'])
spread.delete()
const renamed = parser.parse('let x = [...a, ...b] pick { a as b, c? as d }')
assert.equal(renamed.rootNode.hasError, false, renamed.rootNode.toString())
const rnode = renamed.rootNode.firstNamedChild.childForFieldName('value')
assert.deepEqual(rnode.childrenForFieldName('column').map(n => n.text), ['a', 'c'])
assert.deepEqual(rnode.childrenForFieldName('alias').map(n => n.text), ['b', 'd'])
assert.deepEqual(rnode.childrenForFieldName('optional').map(n => n.previousSibling.text), ['c'])
assert.deepEqual(query.captures(rnode).filter(({ name, node }) =>
  node.text === 'as' || name === 'property').map(({ name, node }) => [node.text, name]),
  [['a', 'property'], ['as', 'keyword'], ['b', 'property'], ['c', 'property'], ['as', 'keyword'], ['d', 'property']])
renamed.delete()
for (const op of ['pick', 'omit']) {
  for (const fields of ['', 'a b', ',a', 'a,,b', 't.a', 'a = b']) {
    const source = `let x = t ${op} { ${fields} }`
    const tree = parser.parse(source)
    assert(tree.rootNode.hasError, source)
    tree.delete()
  }
}
const contextual = parser.parse('let x=t extend { a=f(t) pick=omit(t) omit=pick(t) } pick { pick, omit }')
assert.equal(contextual.rootNode.hasError, false, contextual.rootNode.toString())
const captures = query.captures(contextual.rootNode)
for (const [kind, words] of [['keyword', ['pick']], ['function', ['omit', 'pick']],
  ['property', ['pick', 'omit', 'pick', 'omit']]]) {
  assert.deepEqual(captures.filter(({name, node}) => name === kind && /^(pick|omit)$/.test(node.text))
    .map(({node}) => node.text), words, kind)
}
contextual.delete()
const invalid = JSON.parse(readFileSync(file('../../editors/tree-sitter-tlane/test/invalid.json'), 'utf8'))
const accepted = invalid.filter(source => {
  const tree = parser.parse(source)
  const valid = !tree.rootNode.hasError
  tree.delete()
  return valid
})
assert.deepEqual(accepted, [], 'invalid syntax accepted by the shipped parser')
const grammar = file('../../editors/tree-sitter-tlane/')
const injections = new Query(language, readFileSync(new URL('queries/injections.scm', grammar), 'utf8') +
  '\n(interpolation) @expr')
const misplaced = []
for (const parts of JSON.parse(readFileSync(new URL('test/sql.json', grammar), 'utf8'))) {
  const tree = parser.parse('let view=sql`' + parts.join('') + '`')
  const got = injections.captures(tree.rootNode).map(({ name, node }) => [name, node.text])
  const want = parts.map((s, i) => [i % 2 ? 'expr' : 'injection.content', s])
  if (tree.rootNode.hasError || JSON.stringify(got) !== JSON.stringify(want)) misplaced.push({ got, want })
  tree.delete()
}
injections.delete()
assert.deepEqual(misplaced, [], 'incorrect SQL injection ranges')
const builtins = new Set()
const keywords = new Set()
const snippets = [
  'let x = t extend { score = 1+2*3 omit: int = -1 pick = f(t) }',
  'let pick = omit(t) let omit = pick(t) let other = pick.omit',
  'let combined = [...train pick { id, value }, ...test omit { label, }]',
  'let x = rows omit { a } pick { b, c } omit { c } extend { d = f(rows.b) }',
  'let token = secret("KEY",)',
  'let r = f(a.x, b.c, group=2, by=3, @batch=4,)',
  'let z = f(scale=1, other=warm.v,)',
  'let bound = loop(max_iters=8,) until high.value > 7 { let high=f(t) return high }',
  'let bounded = loop until p.done {let p=f(t)}',
  'let y = f(t, latest(a.b.c), broadcast(t.x))',
  'type Named { vectors:list[tensor[f32,2,3]?]? other:Type? }',
  'let prior = pipeline.rows@main@"branch/name"',
  'let x = f(t, @order="\\u0069nput")',
  'let y = f(t, @order="re\\u0061dy")',
  'let delay = 1.0e-3s',
  'tune f { timeout = 2E+2ms }',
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
for (const name of ['external', 'extend', 'pick', 'omit', 'all', 'by', 'group', 'cogroup', 'and', 'batch', 'ranks', 'key', 'order']) assert(keywords.has(name), name)
console.log('Workbench grammar and highlights passed for', snippets.length, 'syntax samples')
