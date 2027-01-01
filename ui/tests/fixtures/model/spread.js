// What the Workbench makes of a call over a union spread (graph/spreads.js) and of the steps of a `fn` on the line of its
// table: the cards and lines (graph-model.js), and what a browser draws and selects (graph-layout.js). In spread.json
// `takes` runs `describe` for each of the three writers of `clips`, one of them through a view that casts it.
import { strict as assert } from 'node:assert'
import { readFileSync } from 'node:fs'
import { applyLive, applyPlan } from '../../../workbench/modes.js'
import { fnSocket, lineage, model } from '../../../workbench/graph/model.js'
import { fnLines, sockets } from '../../../workbench/graph/layout.js'
import { expand } from '../../../workbench/graph/loops.js'
import { anchorsOf } from '../../../workbench/views/code/text.js'

const FILE = 'synthesis.tlane', CALLS = ['describe_1', 'describe_2', 'describe_3']
const read = () => JSON.parse(readFileSync(new URL('spread.json', import.meta.url), 'utf8'))

/**
 * The fixture with `takes` making two columns and two tables in other files that extend it: `alpha`, listed before it, and
 * `features`. Of their operations `mix` reads both columns of `takes` and one of `features`, the others only `clips`.
 */
function extended() {
  const data = read(), takes = data.tables.find(t => t.name === FILE + ':takes'), field = name => ({ name, displayType: 'float', key: false })
  const input = (id, column, slot, ordinal = 0) => ({ id, port: '', column, ordinal: column && ordinal, slot }), row = input('takes', null, 'row')
  for (const n of data.nodes) if (n.id === 'takes' || CALLS.includes(n.id)) Object.assign(n, { ports: { '': [field('score'), field('pitch')] }, outputs: ['score', 'pitch'] })
  Object.assign(takes, { schema: [field('score'), field('pitch')], producers: { ...takes.producers, pitch: { node: 'takes', port: null, column: 1 } } })
  const extend = (name, ops) => {
    const file = name + '.tlane'
    for (const [id, inputs] of Object.entries(ops)) data.nodes.push({ id, name: id, kind: 'Compute', runtime: 'Python', path: file, line: 1, tables: [file + ':' + name], ports: { '': [field('value')] }, inputs: [...inputs, row] })
    return { ...takes, name: file + ':' + name, file, schema: [...takes.schema, ...Object.keys(ops).map(field)],
      producers: { ...takes.producers, ...Object.fromEntries(Object.keys(ops).map(id => [id, { node: id, port: null, column: 0 }])) } }
  }
  const clip = input('clips', 'audio', 'pos:0')
  data.tables = [extend('alpha', { loud: [clip] }), ...data.tables,
    extend('features', { voiced: [clip], phones: [clip], mix: [input('takes', 'score', 'pos:0'), input('takes', 'pitch', 'pos:1', 1), input('voiced', 'value', 'pos:2')] })]
  return data
}

/** Whatever extends a table takes its rows from that table, never from another extension of it or itself. */
function checkExtended() {
  const graph = data => {
    const { cards, wires } = model(expand(data)), title = id => cards.find(c => c.id === id).title
    return { card: name => cards.find(c => c.title === name), into: name => wires.filter(w => title(w.to.card) === name && w.to.column == null).map(w => [title(w.from.card), w.from.column, w.kind]),
      reads: name => wires.filter(w => title(w.to.card) === name && w.to.column != null).map(w => [title(w.from.card), w.from.column].join('.')).sort(), cards,
      from: name => wires.filter(w => title(w.from.card) === name).map(w => title(w.to.card)) }
  }
  const data = extended()
  for (const tables of [data.tables, data.tables.toReversed()]) {
    const { card, into, from } = graph({ ...data, tables })
    for (const [name, ops] of [['alpha', ['loud']], ['features', ['voiced', 'phones', 'mix']]]) {
      assert.deepEqual(into(name), [['takes', null, 'row']], name)
      assert.deepEqual(from(name), [], name)
      assert.deepEqual(fnLines(card(name), false), ops, 'no socket for the call of the base')
      assert.deepEqual([...card(name).wired.in].filter(Boolean), ops.map(fnSocket))
      assert.ok(sockets(card(name), false).has(fnSocket('takes')))
    }
    assert.deepEqual(fnLines(card('takes'), false), ['takes'])
  }
  // Without a card for the base, its operation feeds both, once each, and neither has its rows from the other.
  const { into } = graph({ ...data, tables: data.tables.filter(t => t.name !== FILE + ':takes') })
  for (const name of ['alpha', 'features']) assert.deepEqual(into(name), [['takes', name, 'feed']])
  // A narrower view of the base is another base: what extends it has its columns only.
  const takes = data.tables.find(t => t.name === FILE + ':takes'), alpha = data.tables[0], narrow = t => {
    const { pitch: _, ...producers } = t.producers
    return { ...t, schema: t.schema.filter(f => f.name !== 'pitch'), producers }
  }
  // Neither has the operation in it then, which gets a card of its own that feeds the two and not what extends them.
  const brief = { ...narrow(takes), name: FILE + ':brief' }, [, ...others] = data.tables, columns = ['clips.audio', 'clips.audio', 'takes.pitch', 'takes.score']
  const fed = name => [['takes', name, 'feed']], row = name => [[name, null, 'row']]
  for (const [first, base] of [[alpha, 'takes'], [narrow(alpha), 'brief']]) for (const tables of [[first, brief, ...others], [first, ...others, brief]]) {
    const views = graph({ ...data, tables })
    assert.deepEqual(['alpha', 'features', 'brief', 'takes'].map(views.into), [row(base), row('takes'), fed('brief'), fed('takes')])
    assert.deepEqual([views.reads('features'), views.from('alpha')], [columns, []], 'read from the base')
    assert.deepEqual(views.cards.find(c => c.id === 'o:takes').columns.map(c => c.name).sort(), ['brief', 'takes'])
    // Where every operation reads a column of the base, those are the wires.
    const score = { id: 'takes', port: '', column: 'score', ordinal: 0, slot: 'pos:9' }
    const named = graph({ ...data, tables, nodes: data.nodes.map(n => ['voiced', 'phones'].includes(n.id) ? { ...n, inputs: [score, ...n.inputs] } : n) })
    assert.deepEqual([named.into('features'), named.reads('features')], [[], [...columns, 'takes.score', 'takes.score'].sort()])
  }
  // An operation with tables on two outputs is in neither, even where one output has a base and the other only what extends it.
  const second = t => ({ ...t, row: { ...t.row, port: 'b' }, producers: Object.fromEntries(Object.entries(t.producers).map(([k, p]) => [k, p.node === 'takes' ? { ...p, port: 'b' } : p])) })
  for (const source of [false, true]) {
    const two = graph({ ...data, tables: [second(alpha), ...others.filter(t => t.name !== 'features.tlane:features')], nodes: data.nodes.map(n => n.id === 'loud' ? { ...n, inputs: n.inputs.map(e => e.slot === 'row' ? { ...e, port: 'b' } : e) }
      : n.id === 'takes' ? { ...n, ports: { '': n.ports[''], b: n.ports[''] }, ...(source ? { inputs: [], spread: undefined } : {}) } : n) })
    assert.deepEqual([two.cards.filter(c => c.id === 'o:takes').length, two.into('takes'), two.into('alpha')], [1, ...['takes', 'alpha'].map(name => [['(alpha, takes)', name, 'feed']])], source ? 'without inputs' : 'with inputs')
  }
  // A stored input has no operation, so its section takes no wire on a table that extends it.
  const stored = data.tables.find(t => t.name === FILE + ':a'), loud = data.nodes.find(n => n.id === 'loud')
  const wide = { ...stored, name: FILE + ':wide', schema: [...stored.schema, { name: 'long', displayType: 'float', key: false }], producers: { ...stored.producers, long: { node: 'long', port: null, column: 0 } } }
  const inputs = graph({ ...data, tables: [wide, ...data.tables], nodes: [...data.nodes, { ...loud, id: 'long', name: 'long', path: FILE, inputs: [{ id: 'a', port: '', column: null, ordinal: null, slot: 'row' }] }] })
  assert.deepEqual([inputs.into('wide'), fnLines(inputs.card('wide'), false)], [row('a'), ['long']])
  assert.ok(sockets(inputs.card('wide'), false).has(fnSocket('a')))
}

/**
 * The fixture with what makes rows out of nothing. `feed` makes `base`, that `graded` extends; `long` extends the literal `a`.
 * `joined` queries what a `fn` made of `a` with a column of `local` and did not return. `split` fills four tables.
 */
const SPLIT = ['us_impressions', 'us_conversions', 'us_alerts', 'us_state']
function sources() {
  const data = read(), field = name => ({ name, displayType: 'float', key: false }), from = (id, column, slot) => ({ id, port: '', column, ordinal: column && 0, slot })
  const op = (id, inputs, more) => data.nodes.push({ id, name: id, kind: 'Compute', runtime: 'Python', path: FILE, line: 1, tables: [FILE + ':' + id], ports: { '': [field('value')] }, inputs, ...more })
  const table = (name, node, columns, port = null) => data.tables.push({ name: FILE + ':' + name, file: FILE, schema: Object.keys(columns).map(field), row: { node, port, column: null },
    producers: Object.fromEntries(Object.entries(columns).map(([column, node]) => [column, { node, port, column: 0 }])), temp: false })
  op('feed', [])
  op('grade', [from('clips', 'audio', 'pos:0'), from('feed', null, 'row')])
  op('length', [from('clips', 'audio', 'pos:0'), from('a', null, 'row')])
  op('local', [from('a', 'audio', 'pos:0'), from('a', null, 'row')], { tables: [] })
  op('joined', [from('a', null, '$in0'), from('a', 'audio', '$in0.0'), from('local', 'value', '$in0.1')], { name: 'SQL', kind: 'Sql', runtime: undefined })
  op('split', [from('clips', 'audio', 'pos:0')], { ports: Object.fromEntries(SPLIT.map((_, i) => [i, [field('value')]])) })
  table('graded', 'feed', { value: 'feed', grade: 'grade' })
  table('base', 'feed', { value: 'feed' })
  table('long', 'a', { audio: 'a', length: 'length' })
  table('joined', 'joined', { value: 'joined' })
  for (const [i, name] of SPLIT.entries()) table(name, 'split', { value: 'split' }, String(i))
  return data
}

/** An operation without inputs is in the table it makes, and a query of a table without a card reads all that made it. */
function checkSources() {
  const { cards, wires } = model(expand(sources())), card = title => cards.find(c => c.title === title), title = id => cards.find(c => c.id === id).title
  const into = name => wires.filter(w => w.to.card === card(name).id).map(w => [title(w.from.card), w.from.column, w.to.column, w.kind]).sort()
  assert.deepEqual(['base', 'graded', 'a', 'long'].map(name => [card(name).op?.id, card(name).opLine]), [['feed', true], [undefined, false], ['a', false], ['a', false]])
  assert.deepEqual([into('base'), into('graded')], [[], [['base', null, null, 'row'], ['clips', 'audio', fnSocket('grade'), 'column']]])
  assert.deepEqual(into('joined'), [['a', null, fnSocket('joined'), 'row'], ['local', 'value', fnSocket('joined'), 'column']])
  // A table that has a card with every column is read from there alone.
  const shown = sources()
  shown.tables.push({ ...shown.tables.find(t => t.name === FILE + ':long'), name: FILE + ':result', schema: ['audio', 'value'].map(name => ({ name, displayType: 'float', key: false })),
    producers: { audio: { node: 'a', port: null, column: 0 }, value: { node: 'local', port: null, column: 0 } } })
  const graph = model(expand(shown)), id = name => graph.cards.find(c => c.title === name).id
  assert.deepEqual(graph.wires.filter(w => w.to.card === id('joined')).map(w => [w.from, w.kind]), [[{ card: id('result'), column: null }, 'row']])
}

/** What extends the rows of an operation with a card of its own has them from that card, whichever of its columns it reads. */
function checkSiblings() {
  const field = name => ({ name, displayType: 'float', key: false }), read = (id, column, slot, ordinal = 0) => ({ id, port: '', column, ordinal: column && ordinal, slot })
  const op = (id, inputs, more) => ({ id, name: id, kind: 'Compute', runtime: 'Python', path: FILE, line: 1, tables: [], ports: { '': [field('value')] }, inputs, ...more })
  const table = (name, node, producers) => ({ name: FILE + ':' + name, file: FILE, schema: Object.keys(producers).map(field), row: { node, port: null, column: null }, temp: false,
    producers: Object.fromEntries(Object.entries(producers).map(([column, [node, at]]) => [column, { node, port: null, column: at }])) })
  const drawn = (nodes, tables) => {
    const { cards, wires } = model(expand({ nodes, tables, files: [] })), title = id => cards.find(c => c.id === id).title
    return { titles: cards.map(c => c.title).sort(), wires: wires.map(w => [title(w.from.card), w.from.column, title(w.to.card), w.to.column, w.kind].join(' ')).sort() }
  }
  const src = op('src', [], { ports: { '': [field('v'), field('w')] } }), step = id => op(id, [read('src', 'v', 'pos:0'), read('src', null, 'row')])
  const v = ['src', 0], w = ['src', 1], nodes = [src, step('f'), step('g')], x = table('x', 'src', { v, w, a: ['f', 0] }), y = table('y', 'src', { v, w, b: ['g', 0] })
  const feeds = ['src x x  feed', 'src y y  feed']
  for (const tables of [[x, y], [y, x]]) assert.deepEqual(drawn(nodes, tables).wires, feeds, 'neither reads the other')
  // Nor where each passes its whole record, which is read from a base that has all of it, else from the widest one.
  const record = id => op(id, [read('src', null, 'pos:0'), read('src', 'v', 'pos:0.0'), read('src', 'w', 'pos:0.1', 1), read('src', null, 'row')]), whole = [src, record('f'), record('g')]
  const base = table('base', 'src', { v, w }), narrow = [table('p', 'src', { v }), table('q', 'src', { v, copy: v })], to = (from, kind) => [`${from}  x §f ${kind}`, `${from}  y §g ${kind}`]
  for (const tables of [[x, y], [y, x]]) {
    assert.deepEqual(drawn(whole, tables).wires, feeds, 'neither reads the other whole')
    assert.deepEqual(drawn(whole, [...tables, base]).wires.filter(w => w.includes('§')), to('base', 'row'))
    assert.deepEqual(drawn(whole, [...tables, ...narrow]).wires.filter(w => w.includes('§')), to('q', 'row'))
  }
  // A table with rows of its own reads the column from one of them.
  assert.deepEqual(drawn([...nodes, op('h', [read('src', 'v', 'pos:0')])], [x, y, table('z', 'h', { value: ['h', 0] })]).wires, [...feeds, `x v z ${fnSocket('h')} column`])
  // Two views of the rows are bases, without all columns: what reads another column still has a wire from its base.
  const other = op('f', [read('src', 'w', 'pos:0', 1), read('src', null, 'row')])
  assert.deepEqual(drawn([src, other, step('g')], [...narrow, x, y]).wires, ['q  x §f column', 'q v y §g column', 'src p p  feed', 'src q q  feed'])

  // A query of what a `fn` made reads every operation that made a column once, also where the rows have no card.
  const query = (rows, ...parts) => op('sql', [read(rows, null, '$in0'), ...parts.map((id, i) => read(id, 'value', '$in0.' + i))], { name: 'SQL', kind: 'Sql' })
  const from = id => `${id} value out ${fnSocket('sql')} column`, made = [op('one', [read('rows', 'value', 'pos:0')]), op('two', [read('rows', 'value', 'pos:0')])]
  const out = table('out', 'sql', { value: ['sql', 0] }), rows = table('rows', 'rows', { value: ['rows', 0] }), result = (...given) => drawn(...given).wires.filter(w => w.includes(' out '))
  assert.deepEqual(result([op('rows', []), ...made, query('rows', 'rows', 'one', 'two', 'one')], [rows, out]), [from('one'), `rows  out ${fnSocket('sql')} row`, from('two')])
  assert.deepEqual(result([op('rows', [], { path: undefined }), ...made, query('rows', 'rows', 'one', 'two')], [out]), [from('one'), from('two')])

  // An operation without a table is titled by its name in the `fn`.
  assert.deepEqual(['moving', undefined].map(binding => drawn([op('ema', [], { binding })], []).titles), [['moving'], ['ema']])
}

export function checkModel() {
  checkExtended()
  checkSources()
  checkSiblings()
  const data = read(), flat = expand(data), { cards, wires } = model(flat), card = title => cards.find(c => c.title === title), takes = card('takes')
  assert.deepEqual(cards.map(c => c.title).sort(), ['SanoTTSAmySynthesis', 'a', 'b', 'best', 'clips', 'sanotts_amy_clips', 'takes'])
  assert.deepEqual([takes.op.id, takes.op.name, takes.kind, takes.op.spreadCount, takes.op.source.file], ['takes', 'describe', 'python', 3, 'ops.py'])
  assert.deepEqual(wires.filter(w => w.to.card === takes.id).map(w => [w.from.card, w.from.column]), [[card('clips').id, 'audio']])
  assert.ok(wires.some(w => w.from.card === takes.id && w.to.card === card('best').id))
  assert.deepEqual([...flat.folded], CALLS.map(id => [id, 'takes']))
  assert.equal(expand(data), flat, 'folded once')
  assert.deepEqual([4, 2].map(line => anchorsOf(flat, FILE, model(flat)).get(line).map(a => a.card.title)), [['takes'], ['sanotts_amy_clips']])

  // Of all calls the worst state counts, with every reason once. What a run made of them adds up.
  const planned = read(), entry = (name, state, reasons = []) => ({ name, state, reasons, outputs: [] })
  applyPlan(planned, [{ summary: { nodes: [entry('describe_1', 'cached'), entry('describe_2', 'stale', ['code changed']), entry('describe_3', 'cached'), entry(FILE + ':takes', 'cached')] } }])
  const shown = data => model(expand(data)).cards.find(c => c.title === 'takes')
  assert.deepEqual([shown(planned).status, shown(planned).op.plan], ['recompute', { state: 'Stale', reasons: ['OpCodeChanged'], pending: false }])
  const live = { ...planned, nodes: planned.nodes.map(n => ({ ...n })) }
  applyLive(live, { ops: { describe_1: { state: 'Done', calls: 2, rows_sealed: 5 }, describe_2: { state: 'Running', calls: 1, rows_sealed: 3 } } })
  assert.deepEqual([shown(live).status, shown(live).op.live, shown(live).rows], ['running', { calls: 3, rows: 8, active: true }, 8])
  // The live count wins over what an earlier commit stored. A writer that is spread twice has one call, whose work counts once.
  const twice = { ...live, nodes: live.nodes.map(n => n.id === 'takes' ? { ...n, rows: 0, spread: { ...n.spread, calls: [...CALLS, 'describe_1'] } } : n) }
  assert.deepEqual([shown(twice).op.spreadCount, shown(twice).op.live, shown(twice).rows], [4, { calls: 3, rows: 8, active: true }, 8])

  // A call or view that something else reads stays, and only that one.
  const with_ = change => { const data = read(); change(data); return expand(data).nodes.map(n => n.id) }, node = (data, id) => data.nodes.find(n => n.id === id)
  const base = flat.nodes.map(n => n.id), plus = (...ids) => [...base, ...ids].sort()
  assert.deepEqual(with_(d => node(d, 'best').inputs.push({ id: 'describe_2', port: '', column: null, ordinal: null, slot: 'x' })).sort(), plus('describe_2', 'view_b'))
  assert.deepEqual(with_(d => node(d, 'best').inputs.push({ id: 'view_b', port: '', column: null, ordinal: null, slot: 'x' })).sort(), plus('view_b'))
  assert.deepEqual(with_(d => d.tables.push({ ...d.tables[4], name: FILE + ':one', row: { node: 'describe_1' }, producers: {} })).sort(), plus('describe_1'))
  // Two spreads that share a writer share its call; the one over the other's calls reads the other.
  const ids = with_(d => d.nodes.push({ ...node(d, 'takes'), id: 'again', tables: [], spread: { calls: ['describe_1'], views: [], inputs: [{ id: 'describe_3', port: '', column: 'score', ordinal: 0, slot: 'pos:0' }] } }))
  assert.deepEqual(ids.sort(), plus('again'))

  // In the body of a loop too, where the calls are never stored and a previous iteration is no wire of the call.
  const loop = read(), inner = CALLS.map(id => node(loop, id)), union = node(loop, 'takes')
  union.spread.inputs.push({ id: 'takes', port: '', column: 'score', ordinal: 0, slot: 'pos:1', previous: true })
  const body = { tables: [{ name: FILE + ':(takes).t', local: 't', port: '0', exports: [FILE + ':takes'], row: { node: 'takes', port: null }, columns: {} }], nodes: [node(loop, 'view_b'), ...inner, union] }
  loop.nodes = [...loop.nodes.filter(n => !body.nodes.includes(n)), { id: 'loop', kind: 'Loop', name: 'loop', inputs: [], tables: [FILE + ':takes'], ports: {}, body }]
  Object.assign(loop.tables[4], { row: { node: 'loop', port: '0' }, producers: {}, stored: true })
  applyPlan(loop, [{ summary: { nodes: [entry(FILE + ':takes', 'cached')] } }])
  const inlined = expand(loop), t = inlined.nodes.find(n => n.id === 'takes')
  assert.deepEqual([inlined.nodes.some(n => CALLS.includes(n.id)), t.status, t.inputs.map(e => e.id), inlined.previous], [false, 'reuse', ['clips', 'clips'], [{ id: 'takes', port: '', slot: 'pos:1', reader: 'takes' }]])
  // What no plan says anything of is not planned, although its calls are stored nowhere.
  const unplanned = { ...read(), nodes: read().nodes.map(n => ({ ...n, status: CALLS.includes(n.id) ? 'unstored' : null })) }
  assert.equal(expand(unplanned).nodes.find(n => n.id === 'takes').status, null)
}

/** The pointer on a line of a card lights the wires of that line and their cards; where it has none, and on the header, the card's lineage. */
async function checkHover(page, card) {
  const data = extended(), { cards, wires } = model(expand(data))
  const related = lineage(wires).of(cards.find(c => c.title === 'features').id), inside = wires.filter(w => related.has(w.from.card) && related.has(w.to.card)).length
  await page.evaluate(data => window.set({ data: { ...data, can_run: false }, sel: {} }), data)
  await card('features').waitFor()
  await page.locator('.viewport').press('f')
  const seen = () => page.evaluate(() => ({
    cards: [...document.querySelectorAll('.card:not(.dim)')].map(e => e.dataset.card.split(':').at(-1)).sort(), hot: document.querySelectorAll('.wire.hot').length,
    plain: document.querySelectorAll('.wire:not(.hot, .dim)').length, wrong: document.querySelectorAll('.wire.hot.dim').length,
    split: [...document.querySelectorAll('.wires g:has(> .wire.hot):not(:has(.badge))')].map(g => [...g.children].map(e => e.classList.contains('hot'))),
    reads: [...document.querySelectorAll('.reads')].map(e => e.dataset.column ?? e.dataset.fn) }))
  const hover = async (name, line = '.hd') => {
    await card(name).locator(line).hover({ position: { x: 60, y: 8 } })
    return seen()
  }
  const column = name => `.col[data-column="${name}"]`, line = fn => `:is(.sec, .opline)[data-fn="${fn}"]`, lit = { plain: 0, wrong: 0, split: [], reads: [] }
  const quiet = await seen()
  assert.equal(quiet.hot, 0)
  assert.deepEqual(quiet.cards, cards.map(c => c.id.split(':').at(-1)).sort())
  assert.deepEqual(await hover('takes', column('pitch')), { ...lit, cards: ['features', 'takes'], hot: 1, split: [[false, true]] })
  assert.deepEqual(await hover('takes', column('score')), { ...lit, cards: ['best', 'features', 'takes'], hot: 2, split: [[true, false]] })
  assert.deepEqual(await hover('takes', line('takes')), { ...lit, cards: ['clips', 'takes'], hot: 1 })
  assert.deepEqual(await hover('features', line('phones')), { ...lit, cards: ['clips', 'features'], hot: 1 })
  assert.deepEqual(await hover('features', line('mix')), { ...lit, cards: ['features', 'takes'], hot: 2, split: [[true, true]], reads: ['score', 'pitch', 'voiced'] })
  assert.notEqual(await card('features').locator('.col.reads').first().evaluate(el => getComputedStyle(el).boxShadow), 'none')
  const whole = await hover('features')
  assert.deepEqual([whole.cards, whole.hot, whole.reads], [[...related].map(id => id.split(':').at(-1)).sort(), inside, []])
  assert.deepEqual(await hover('features', column('phones')), whole, 'nothing reads it')
  assert.deepEqual(await hover('features', line('takes')), whole, 'its wires are at the base')
  assert.deepEqual(await hover('features', column('voiced')), { ...whole, reads: ['mix'] })
  // A selected column is no port: its card's lineage is lit.
  await page.locator('.viewport').dispatchEvent('pointerleave')
  assert.equal((await seen()).hot, 0)
  await page.evaluate(table => window.set({ sel: { table, column: 'pitch' } }), FILE + ':takes')
  assert.ok((await seen()).cards.includes('clips'))
  await page.evaluate(() => window.set({ sel: {} }))
}

/** A name is on one line until it is zoomed out, and nothing but the graph itself moves what is in view. */
async function checkView(page, card) {
  await page.evaluate(data => window.set({ data: { ...data, can_run: false }, sel: {} }), sources())
  await card('graded').waitFor()
  await page.locator('.viewport').press('f')
  const name = page.locator('.card[data-card="o:split"] .name'), seen = () => name.evaluate(el => ({ text: el.textContent, breaks: el.querySelectorAll('wbr').length, height: el.offsetHeight }))
  const zoom = async (title, far) => {
    for (let i = 0; i < 12 && await page.locator('.viewport.far').count() !== Number(far); i++) await page.locator(`.gtools [title^="${title}"]`).click()
    assert.equal(await page.locator('.viewport.far').count(), Number(far))
  }
  const text = `(${SPLIT.join(', ')})`
  await zoom('Zoom in', false)
  const near = await seen()
  assert.deepEqual([near.text, near.breaks], [text, 0])
  assert.ok(near.height <= 24, `one line, not ${near.height}px`)
  await zoom('Zoom out', true)
  const far = await seen()
  assert.deepEqual([far.text, far.breaks], [text, 4])
  assert.ok(far.height > near.height, 'wrapped')

  await page.locator('.gtools .zoom').click()
  await card('graded').waitFor()
  const at = await page.evaluate(async selector => {
    const viewport = document.querySelector('.viewport'), box = viewport.getBoundingClientRect(), card = () => document.querySelector(selector)
    // Just below what is in view, where a card is still mounted.
    const { top, left } = card().getBoundingClientRect()
    viewport.dispatchEvent(new WheelEvent('wheel', { deltaX: left - box.left - 100, deltaY: top - box.bottom - 40, cancelable: true }))
    await new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))
    const before = card().getBoundingClientRect().top
    card().focus()
    card().scrollIntoView()
    return { below: before > box.bottom, moved: card().getBoundingClientRect().top - before, scroll: [viewport.scrollTop, viewport.scrollLeft, viewport.parentElement.scrollTop], overflow: getComputedStyle(viewport).overflow }
  }, `.card[data-card$=":graded"]`)
  assert.deepEqual(at, { below: true, moved: 0, scroll: [0, 0, 0], overflow: 'clip' })
}

/** `page` shows the graph of `window.state`; `card` finds a card by its table. */
export async function checkDrawn(page, card) {
  await page.evaluate(data => window.set({ data: { ...data, can_run: false }, sel: {} }), read())
  await card('takes').waitFor()
  await page.locator('.gtools .zoom').click()   // zoomed out, a card has no operation line
  await page.evaluate(() => window.set({ sel: { node: 'describe_3' } }))
  await page.locator('.card.selected[data-card$=":takes"]').waitFor()
  assert.equal(await page.locator('.card.selected').count(), 1)
  assert.equal(await card('takes').locator('.opline').innerText().then(text => text.split(/\s*\n\s*/).join('|')), 'describe|1 → 1, per row|×3')
  assert.equal(await card('takes').locator('.copies').getAttribute('title'), 'Runs independently on 3 union writers')
  const seen = await page.evaluate(async FILE => {
    const { facets } = await import('/workbench/lib/entity.js'), { render } = await import('/workbench/views/code/view.js'), { state } = window
    const { marks } = await import('/workbench/views/changes/map.js'), { model } = await import('/workbench/graph/model.js'), { expand } = await import('/workbench/graph/loops.js')
    const op = (id, rows) => ({ id, name: 'describe', reasons: [], inPlan: true, live: { status: 'running', rows } })
    const mark = marks({ summary: {}, after: state.data, tables: [], ops: [op('describe_1', 3), op('describe_2', 4)] })(model(expand(state.data)).cards.find(c => c.title === 'takes'))
    const root = document.createElement('div'), close = render({ ref: FILE, id: 'src:' + FILE, tools: document.createElement('div') }, root)
    document.body.append(root)
    while (!root.querySelector('.ln')) await new Promise(done => setTimeout(done, 20))
    const badges = [4, 2].map(line => root.querySelectorAll(`.ln[data-line="${line}"] .eol-item`).length), chosen = [...root.querySelectorAll('.ln.sel')].map(e => e.dataset.line)
    close()
    root.remove()
    const lineage = node => facets({ node }).lineage.sel
    return { union: facets({ node: state.data.nodes.find(n => n.id === 'takes') }).impl?.file, byId: lineage('describe_3'), byNode: lineage(state.data.nodes.find(n => n.id === 'describe_2')), mark: mark.word, badges, chosen }
  }, FILE)
  const sel = { table: FILE + ':takes', node: 'takes' }
  assert.deepEqual(seen, { union: 'ops.py', byId: sel, byNode: sel, mark: 'running, 7', badges: [1, 1], chosen: ['4'] })

  // Where the calls make a column of a table, that table has the card, in Lineage and in Changes.
  const extended = read(), clips = extended.tables.find(t => t.name === FILE + ':clips'), takes = extended.tables.find(t => t.name === FILE + ':takes')
  Object.assign(takes, { name: FILE + ':wide', schema: [...clips.schema, ...takes.schema], row: clips.row, producers: { ...clips.producers, ...takes.producers } })
  await page.evaluate(data => window.set({ data: { ...data, can_run: false }, sel: { node: 'describe_2' } }), extended)
  await page.locator('.card.selected[data-card$=":wide"]').waitFor()
  assert.deepEqual(await page.evaluate(async () => {
    const { changeMap } = await import('/workbench/views/changes/map.js'), root = Object.assign(document.createElement('div'), { style: 'position:fixed;inset:0' })
    document.body.append(root)
    const map = changeMap({ after: window.state.data, ops: [], tables: [] }, root, { selected: () => ({ kind: 'op', id: 'describe_2' }), pick() {} })
    for (let i = 0; i < 200 && !root.querySelector('.card.selected'); i++) await new Promise(done => setTimeout(done, 20))
    const selected = [...root.querySelectorAll('.card.selected')].map(e => e.dataset.card)
    map.dispose()
    root.remove()
    return selected
  }), ['t:' + FILE + ':wide'])
  await checkHover(page, card)
  await checkView(page, card)
  await page.evaluate(() => window.set({ data: window.data, sel: {} }))
  await card('graded').waitFor({ state: 'detached' })
}
