// What the Workbench makes of the server's answers: plan states and reasons,
// stored tables, operation labels, times and impact. Run: node ui/tests/contracts.js
import { strict as assert } from 'node:assert'
import { registerHooks } from 'node:module'
import { applyPlan, badge, causes, nodeIds } from '../workbench/modes.js'
import { annotate } from '../workbench/program.js'
import { clip, plain, redacted } from '../workbench/lib/screen.js'
import { useFetch } from '../session.js'
import { ago, clock, toEpochSeconds, when } from '../workbench/lib/format.js'

// The server serves the SDK below the Workbench.
registerHooks({ resolve: (spec, context, next) => next(spec.endsWith('/sdk/index.js') ? new URL('../../sdks/js/index.js', import.meta.url).href : spec, context) })

// Two columns with producers of their own, in a table that `tables` lists once, under its row producer.
const tables = () => [
  { name: 'a.tlane:clips', row: { node: 'rows', port: null }, producers: { audio: { node: 'rows' }, snr: { node: 'snr' }, text: { node: 'teacher' } } },
  { name: 'a.tlane:later', row: { node: 'later' }, producers: {} },
  { name: 'a.tlane:scratch', row: { node: 'scratch' }, temp: true, producers: {} }]
const nodes = () => [{ id: 'rows', tables: ['a.tlane:clips'], inputs: [] }, { id: 'snr', tables: ['a.tlane:clips'], inputs: [{ id: 'rows' }] },
  { id: 'teacher', tables: [], inputs: [{ id: 'rows' }] }, { id: 'later', tables: ['a.tlane:later'], inputs: [{ id: 'snr' }] }, { id: 'scratch', tables: ['a.tlane:scratch'], inputs: [] }]
{
  const t = tables(), n = nodes()
  annotate(t, n, [{ name: 'a.tlane:clips', node: 'rows', port: null, rows: 16 }])
  assert.deepEqual(t.map(x => [x.stored, x.rows]), [[true, 16], [false, undefined], [false, undefined]])
  assert.deepEqual(n.map(x => [x.id, x.status, x.rows]), [['rows', 'stored', 16], ['snr', 'stored', 16], ['teacher', 'stored', 16], ['later', 'unstored', undefined], ['scratch', undefined, undefined]])
  assert.equal(n[1].slice_target, 'a.tlane:clips.snr')
}
{
  // A table that is not listed is not stored, also when it shares its row producer with a stored one.
  const t = [...tables(), { name: 'a.tlane:extended', row: { node: 'rows', port: null }, producers: { loud: { node: 'loud' } } }]
  const n = [...nodes(), { id: 'loud', tables: ['a.tlane:extended'], inputs: [{ id: 'rows' }] }]
  annotate(t, n, [{ name: 'a.tlane:clips', node: 'rows', port: null, rows: 16 }])
  assert.deepEqual([t.at(-1).stored, t.at(-1).rows, n.at(-1).status], [false, undefined, 'unstored'])
}
{
  // The planner says states in lowercase and reasons in words. `outputs` are ports, which name no operation.
  const data = { tables: tables(), nodes: nodes() }
  applyPlan(data, [{ file: 'a.tlane', summary: { stages: [], nodes: [
    { name: 'a.tlane:clips', state: 'cached', reasons: [], outputs: ['audio'] },
    { name: 'a.tlane:clips.snr', state: 'stale', reasons: ['code changed'], outputs: ['snr'] },
    { name: 'a.tlane:clips.text', state: 'completed', reasons: [], outputs: [] },
    { name: 'a.tlane:later', state: 'stale', reasons: ['upstream changed'], outputs: [] },
    { name: 'scratch', state: 'partial', reasons: ['new input'], outputs: [] }] } }])
  assert.deepEqual(data.nodes.map(n => n.status), ['reuse', 'recompute', 'reuse', 'recompute', 'partial'])
  assert.equal(badge(data.nodes[1]), '⟳ recompute (op changed)')
  assert.deepEqual(causes([data.nodes[3]], data.nodes).map(c => [c.node.id, c.reasons]), [['snr', ['operation code changed']]])
}
{
  const idOf = nodeIds(tables())
  assert.deepEqual(['a.tlane:clips', 'a.tlane:clips.snr', 'rows', 'unknown'].map(idOf), ['rows', 'snr', 'rows', 'unknown'])
}

// SQL says times as ISO 8601, in UTC when no zone is given; the API and logs in seconds.
const at = Date.UTC(2026, 11, 29, 10, 0, 1) / 1000
for (const time of [at, String(at), '2026-12-29T10:00:01Z', '2026-12-29T10:00:01', '2026-12-29 10:00:01', '2026-12-29T12:00:01+02:00'])
  assert.equal(toEpochSeconds(time), at, String(time))
assert.equal(toEpochSeconds('2026-12-29T10:00:01.250000'), at + 0.25)
for (const none of [null, undefined, '', 'soon']) assert.deepEqual([toEpochSeconds(none), ago(none), when(none), clock(none)], [null, '', '', ''])
assert.equal(when('2026-12-29T10:00:01'), when(at))
assert.equal(ago(new Date().toISOString()), 'just now')
assert.equal(ago(0), when(0), 'the epoch is a time')

{
  // What leaves the page has no token: not in names, not cut in half, and not where the page itself had cut it.
  const token = 'tl_' + 'k'.repeat(40)
  assert.deepEqual(redacted({ [token]: [`a ${token} b`, 1, null], kept: 'tl_run' }), { '(hidden)': ['a (hidden) b', 1, null], kept: 'tl_run' })
  assert.doesNotMatch(clip('x'.repeat(10) + ' ' + token, 16), /tl_/)
  assert.doesNotMatch(JSON.stringify(plain({ note: 'x'.repeat(10) + ' ' + token }, 24)), /tl_/)
  assert.equal(redacted('shown as tl_kkk…'), 'shown as (hidden)…')
}

{
  // Views need a page to load, but not to add plans up.
  Object.assign(globalThis, { document: { addEventListener() {}, documentElement: { dataset: {} } }, location: { href: 'http://localhost/', search: '', hash: '', pathname: '/' },
    localStorage: { getItem: () => null, setItem() {} }, sessionStorage: { getItem: () => null, setItem() {} }, history: { replaceState() {} }, addEventListener() {} })
  const { inspectWhole, queryWhole } = await import('../workbench/inspect.js')
  // Metadata comes whole, or as an error long before all of it is in memory.
  let made = 0
  const listing = count => ({ columns: [{ name: 'name', type: 'String' }], async *batches() { for (; made < count; made += 1000) yield Array.from({ length: 1000 }, () => ({ name: 'a' })) } })
  const reads = count => (made = 0, { sql: () => listing(count), inspect: () => listing(count) })
  assert.equal((await queryWhole(reads(100_000), '')).rows.length, 100_000)
  await assert.rejects(queryWhole(reads(1e9), ''), /more than 100,000 rows of metadata/)
  await assert.rejects(inspectWhole(reads(1e9), '', { commit: 'c' }), /more than 100,000 rows of metadata/)
  assert.equal(made, 100_000)

  // The frozen checkout is read once, until its fingerprint or the branch changes. A plan shows the source it was made of.
  const { CHECKOUT, LOCAL, catchUp, connect, sourceSnapshot, versionOf } = await import('../workbench/host.js')
  const { set } = await import('../workbench/lib/store.js')
  let edits = 1, asked = 0
  useFetch(async url => {
    const operation = url.split('/').at(-1), fingerprint = 'f' + edits
    if (operation === 'PlanFiles') asked++
    const answer = { PlanFiles: { source: { frozen: edits }, fingerprint, plans: [] }, PlanFingerprint: { local: true, head: 'h', fingerprint } }[operation]
    return new Response(`${JSON.stringify({ [operation]: answer })}\n"Done"\n`)
  })
  connect(null, 'demo')
  set({ branch: 'main', commit: 'h', data: { branch: 'main', commit: 'h', head: 'h' } })
  assert.deepEqual([await versionOf(LOCAL), await versionOf(LOCAL), asked], [{ frozen: 1 }, { frozen: 1 }, 1])
  edits = 2
  await catchUp()
  assert.deepEqual([await versionOf(LOCAL), asked], [{ frozen: 2 }, 2])
  await catchUp()
  await versionOf(LOCAL)
  assert.equal(asked, 2, 'nothing changed since')
  set({ branch: 'dev' })
  await versionOf(LOCAL)
  assert.equal(asked, 3, 'another branch has its own plan')
  set({ branch: 'main', commit: LOCAL, data: { branch: 'main', commit: 'h', head: 'h', checkout: true, source: { frozen: 1 }, fingerprint: 'f1' } })
  assert.deepEqual(sourceSnapshot().at, { frozen: 1 })
  assert.notDeepEqual(sourceSnapshot().at, CHECKOUT)

  const { totals } = await import('../workbench/views/deps/impact.js')
  const plan = { stages: [{ volume: { Exact: { rows_upper_bound: 5 } } }, { volume: { Dynamic: { blocked_by: [] } } }], est_worker_s: 2,
    nodes: [{ state: 'cached' }, { state: 'completed' }, { state: 'stale' }, { state: 'New' }, { state: 'stale', pruned: true }] }
  const sum = { nodes: 4, recompute: 2, rows: 5, dynamic: 1, worker_s: 2, errors: [] }
  assert.deepEqual(totals([plan]), sum, 'a bare summary')
  assert.deepEqual(totals([{ file: 'a.tlane', summary: plan }, { file: 'b.tlane', error: 'no table x' }]), { ...sum, errors: ['b.tlane: no table x'] })
}
console.log('Workbench contracts passed')
