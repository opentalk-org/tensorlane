// Regression test for the lineage graph model (ui/workbench/graph/model.js).
// Run: node ui/tests/graph-model.js
//
// The fixture is demo_rl's editor graph (`state.data` tables and nodes).
import { readFileSync } from 'node:fs'
import { strict as assert } from 'node:assert'
import { model } from '../workbench/graph/model.js'
import { anchorsOf } from '../workbench/views/code/text.js'

const data = JSON.parse(readFileSync(new URL('fixtures/model/demo_rl.json', import.meta.url)))
const g = model(data)
const card = title => g.cards.find(c => c.title === title)?.id
const into = (from, to) => g.wires.filter(w => w.from.card === card(from) && w.to.card === card(to))

// A call that groups a table and reads it as a record draws column wires
// only: the grouping domain adds no second, table-level wire from the header.
for (const [from, to, key] of [['audio_clips', 'curated_clips', 'speaker_id'], ['ckpts', 'final_ckpt', null]]) {
  const wires = into(from, to)
  assert.ok(wires.length > 0, `${from} feeds ${to}`)
  assert.deepEqual(wires.filter(w => w.from.column == null), [], `${from} -> ${to} has no header wire`)
  if (key) assert.ok(wires.some(w => w.from.column === key), `${from}.${key} (the group key) is wired into ${to}`)
}

// A table that extends another is marked where it is declared, not on the
// line of the table whose rows it keeps.
const lineOf = name => data.tables.find(t => t.name === name).range.start.line
const marks = anchorsOf(data, 'data.tlane', g)
const on = name => marks.get(lineOf(name)).map(a => a.card.title)
assert.deepEqual(on('data.tlane:recordings'), ['recordings'])
assert.deepEqual(on('data.tlane:gold_eval'), ['gold_eval'])
console.log('ok graph model')
