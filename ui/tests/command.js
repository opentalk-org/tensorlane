// Commands that a tab gets from `tl ui`. Run: node ui/tests/command.js
import { strict as assert } from 'node:assert'
import { command } from '../workbench/screen/command.js'

const done = []
const commands = { state: ask => { done.push(['state', ask.full]); return 'told' }, show: ask => { done.push(['show', ask.target]) } }
assert.equal(await command(commands, { kind: 'state', full: true }), 'told')
await command(commands, { kind: 'show', target: 'clips' })
for (const ask of [{ target: 'clips' }, { kind: 'go', project: 'other' }, { kind: 'toString' }, { kind: ['show'] }, { kind: null }, null]) {
  await assert.rejects(command(commands, ask), /does not know the command/, JSON.stringify(ask))
}
assert.deepEqual(done, [['state', true], ['show', 'clips']])
console.log('commands: ok')
