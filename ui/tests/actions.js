import assert from 'node:assert/strict'
import { actionBlocker } from '../actions.js'

const op = { kind: 'Compute', shape: 'Map1To1', tables: ['main.tlane:x'], keep: 'ops.py:f' }
for (const shape of ['Once', 'Source', 'Map1To1', 'Expand1ToN', 'ManyToMany']) {
  assert.equal(actionBlocker({ ...op, shape }, 'keep', false), null)
}
for (const change of [{ kind: 'Sql' }, { kind: 'Loop' }, { kind: 'Union' }, { kind: 'Input' },
  { shape: 'Reduce' }, { shape: undefined }, { keep: null }]) {
  const node = { ...op, ...change }
  assert.ok(actionBlocker(node, 'keep', false))
  assert.equal(actionBlocker(node, 'slice', false), null)
}
for (const action of ['keep', 'slice']) {
  assert.ok(actionBlocker(op, action, true))
  assert.ok(actionBlocker({ ...op, tables: [] }, action, false))
}
