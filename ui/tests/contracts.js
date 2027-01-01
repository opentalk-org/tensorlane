// What the Workbench makes of the server's answers: plan states and reasons,
// stored tables, operation labels, times and impact. Run: node ui/tests/contracts.js
import { strict as assert } from 'node:assert'
import { registerHooks } from 'node:module'
import { applyPlan, badge, causes, nodeIds } from '../workbench/modes.js'
import { annotate, joined, program } from '../workbench/program.js'
import { retried } from '../workbench/retry.js'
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
{
  // Every pipeline file names the project's presets; a dependency's are its own.
  const graph = presets => ({ result: { tables: [], nodes: [], deps: {}, presets } })
  assert.deepEqual(joined(['a.tlane', 'b.tlane', '@dep/c.tlane', 'broken.tlane'], [graph(['sft', 'demo']), graph(['demo', 'sft']), graph(['theirs']), { error: 'no' }]).presets, ['sft', 'demo'])
}
{
  // A retry is followed only through a run that says it repeats this one, whatever else runs on the branch.
  const run = (id, retry_of) => ({ id, info: { retry_of, progress: { run: id, state: 'Running' } } })
  let settle, asked = 0
  const project = newest => ({ runs: { retry: () => new Promise((resolve, reject) => { settle = { resolve, reject } }), latest: async () => (asked++, newest) } })
  assert.equal((await retried(project(run('mine', 'old')), 'old')).progress.run, 'mine')
  const other = retried(project(run('other')), 'old')
  setTimeout(() => settle.resolve(run('late', 'old')), 700)
  assert.equal((await other).progress.run, 'late', 'an unrelated run is not the retry')
  const refused = retried(project(run('other', 'older')), 'old')
  setTimeout(() => settle.reject(Error('the plan is stale')), 400)
  await assert.rejects(refused, /the plan is stale/)
  // Once the page is elsewhere, or the retry is over, nobody asks any more.
  asked = 0
  const away = retried(project(run('other')), 'old', () => false)
  await new Promise(done => setTimeout(done, 700))
  settle.reject(Error('refused after all'))
  await assert.rejects(away, /refused after all/)
  await new Promise(done => setTimeout(done, 400))
  assert.equal(asked, 0)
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
  const { CHECKOUT, LOCAL, catchUp, connect, ownRun, renew, sourceSnapshot, versionOf } = await import('../workbench/host.js')
  const { set, state } = await import('../workbench/lib/store.js')
  let edits = 1, asked = 0, broken = false
  useFetch(async (url, init) => {
    const operation = url.split('/').at(-1), fingerprint = 'f' + edits
    if (operation === 'PlanFiles') asked += JSON.parse(init.body).source_only ? 1 : 100   // nobody looks at the plans
    if (broken) throw Error('the disk is gone')
    const answer = { PlanFiles: { source: { frozen: edits }, fingerprint, plans: [] }, PlanFingerprint: { local: true, head: 'h', fingerprint } }[operation]
    return new Response(`${JSON.stringify({ [operation]: answer })}\n"Done"\n`)
  })
  connect(null, 'demo')
  set({ branch: 'main', commit: 'h', data: { branch: 'main', commit: 'h', head: 'h' } })
  assert.deepEqual([...await Promise.all([versionOf(LOCAL), versionOf(LOCAL)]), await versionOf(LOCAL), asked], [{ frozen: 1 }, { frozen: 1 }, { frozen: 1 }, 1])
  edits = 2
  await catchUp()
  assert.deepEqual([await versionOf(LOCAL), asked], [{ frozen: 2 }, 2])
  await catchUp()
  await versionOf(LOCAL)
  assert.equal(asked, 2, 'nothing changed since')
  // After a stale plan a checkout that cannot be read is an error, never the last one again. Without data the answer still counts.
  broken = true
  await assert.rejects(renew(), /the disk is gone/)
  broken = false
  const { data } = state
  edits = 3
  set({ data: null })
  await renew()
  assert.deepEqual([state.local.fingerprint, await versionOf(LOCAL)], ['f3', { frozen: 3 }])
  set({ data })
  asked = 2
  set({ branch: 'dev' })
  await versionOf(LOCAL)
  assert.equal(asked, 3, 'another branch has its own plan')
  set({ branch: 'main', commit: LOCAL, data: { branch: 'main', commit: 'h', head: 'h', checkout: true, source: { frozen: 1 }, fingerprint: 'f1' } })
  assert.deepEqual(sourceSnapshot().at, { frozen: 1 })
  assert.notDeepEqual(sourceSnapshot().at, CHECKOUT)

  // A start is followed only by the page of the branch it was made on. Old code never goes into a branch that exists.
  const { startRun, retryRun, cancelRun, startContinuousRun, stopContinuousRun, watched } = await import('../workbench/launch.js')
  let slow = Promise.resolve()   // how long the owner takes to list the branches
  const calls = [], info = (run, state = 'Running') => ({ branch: 'main', progress: { run, state, completed_rows: 0 } })
  let meanwhile = () => {}
  useFetch(async (url, init) => {
    const operation = url.split('/').at(-1)
    calls.push([operation, init?.body ? JSON.parse(init.body) : null])
    if (['Run', 'RunContinuous', 'Retry'].includes(operation)) meanwhile()
    if (operation === 'Branches') await slow
    const lines = operation === 'Branches' ? ['main', 'dev'].map(name => ({ Branch: { name, commit: 'h' } })) : [operation === 'CancelRun' ? { Cancelled: true } : { Run: info('r1') }]
    return new Response([...lines, 'Done'].map(line => JSON.stringify(line)).join('\n') + '\n')
  })
  const fresh = (branch = 'main', commit = 'h') => { connect(null, 'demo'); calls.length = 0; meanwhile = () => {}; set({ branch, commit: commit === 'h' ? null : commit, run: null, data: { branch, commit, head: 'h' } }) }
  fresh('main', 'old')
  await assert.rejects(startRun({ target: 'a.tlane', to: 'dev' }), { message: 'Branch dev already exists. Pick a new branch name' })
  set({ branch: 'dev', commit: 'old', data: { branch: 'dev', commit: 'old', head: 'h' } })
  await assert.rejects(startRun({ target: 'a.tlane', to: 'main' }), { message: 'Branch main already exists. Pick a new branch name' })
  assert.equal(calls.some(([operation]) => operation === 'Run'), false)
  // What was pressed for one page never starts once it shows another project, branch, version or target.
  for (const leave of [() => set({ branch: 'dev' }), () => connect(null, 'other'), () => set({ commit: 'older' }), () => set({ data: null }), () => { shows = false }]) {
    var shows = true
    let answer
    fresh('main', 'old')
    slow = new Promise(done => { answer = done })
    const pressed = startRun({ target: 'a.tlane', to: 'new', plan: 'p1', still: () => shows })
    leave()
    answer()
    await assert.rejects(pressed, /^Error: Not started because the page has changed$/)
    assert.deepEqual([calls.some(([operation]) => operation === 'Run'), state.run], [false, null])
  }
  fresh()
  assert.equal(await startRun({ target: 'a.tlane', plan: 'p1' }), 'r1')
  assert.equal(calls.at(-1)[1].expected_plan_hash, 'p1')
  assert.equal(state.run.progress.run, 'r1')
  // A run is the shown branch's on it, on its try, or when it was started here into another branch.
  const owned = (run, branch) => ownRun({ ...info(run), branch })
  assert.deepEqual([owned('r1', 'new'), owned('r2', 'new'), owned('r2', undefined), owned('r2', 'main'), owned('r2', 'try/main'), ownRun(null)], [true, false, false, true, true, false])
  set({ branch: 'dev' })
  assert.deepEqual([owned('r1', 'new'), owned('r1', 'main')], [false, false])
  for (const leave of [() => set({ branch: 'dev' }), () => connect(null, 'other')]) {
    fresh()
    meanwhile = leave
    await startRun({ target: 'a.tlane' })
    assert.equal(state.run, null, 'the run belongs to the page that was left')
    fresh()
    meanwhile = leave
    await assert.rejects(startContinuousRun({ target: 'a.tlane' }), /Stopped watching a\.tlane/)
    assert.deepEqual([state.run, state.continuous, calls.some(([operation]) => operation === 'CancelRun')], [null, {}, true])
  }
  // What is watched belongs to its branch and project, and only its own answer ends it.
  fresh()
  const { started_at, ...watching } = await startContinuousRun({ target: 'a.tlane', debounce_ms: 20 })
  assert.deepEqual(watching, { project: 'demo', branch: 'main', run_id: 'r1', target: 'a.tlane', debounce_ms: 20 })
  assert.equal(watched().run_id, 'r1')
  // One at a time on a branch, also while the first is only asked for, and never of an earlier version.
  const begun = () => calls.filter(([operation]) => operation === 'RunContinuous').length
  await assert.rejects(startContinuousRun({ target: 'b.tlane' }), { message: 'Already watching a.tlane' })
  assert.equal(begun(), 1)
  set({ branch: 'dev' })
  assert.deepEqual([watched(), await stopContinuousRun()], [null, false])
  // Watching a second branch keeps the first one's, with its Stop.
  set({ data: { branch: 'dev', commit: 'h', head: 'h' } })
  const twice = await Promise.allSettled([1, 2].map(() => startContinuousRun({ target: 'b.tlane', debounce_ms: 20 })))
  assert.deepEqual([twice.map(t => t.status), begun()], [['fulfilled', 'rejected'], 2])
  assert.equal(watched().target, 'b.tlane')
  assert.equal(await stopContinuousRun(), true)
  assert.equal(watched(), null)
  set({ branch: 'main', data: { branch: 'main', commit: 'h', head: 'h' } })
  assert.equal(watched().target, 'a.tlane')
  const later = { ...watching, started_at, run_id: 'r2' }, slot = Object.keys(state.continuous)[0], stopping = stopContinuousRun()
  set({ continuous: { [slot]: later } })
  assert.equal(await stopping, true)
  assert.equal(watched(), later, 'another one began meanwhile')
  assert.equal(await stopContinuousRun(), true)
  assert.deepEqual(state.continuous, {})
  set({ continuous: { [slot]: later } })
  connect(null, 'other')
  assert.deepEqual(state.continuous, {})
  fresh('main', 'old')
  await assert.rejects(startContinuousRun({ target: 'a.tlane' }), { message: 'Only the branch head can be watched' })
  assert.deepEqual(calls, [])
  // Without the permission, or while another branch loads, nothing is sent.
  fresh()
  set({ data: { ...state.data, can_run: false } })
  for (const act of [() => startRun({ target: 'a.tlane' }), () => retryRun('r1'), () => cancelRun('r1'), () => startContinuousRun({ target: 'a.tlane' })])
    await assert.rejects(act(), { message: 'This access may not start or stop runs' })
  set({ branch: 'dev', data: { branch: 'main', commit: 'h', head: 'h' } })
  await assert.rejects(startRun({ target: 'a.tlane' }), /dev is still loading/)
  assert.deepEqual(calls, [])
  // A retry whose branch was left is not followed either.
  fresh()
  meanwhile = () => set({ branch: 'dev' })
  await retryRun('old')
  assert.equal(state.run, null)

  const { totals } = await import('../workbench/views/deps/impact.js')
  const plan = { stages: [{ volume: { Exact: { rows_upper_bound: 5 } } }, { volume: { Dynamic: { blocked_by: [] } } }], est_worker_s: 2,
    nodes: [{ state: 'cached' }, { state: 'completed' }, { state: 'stale' }, { state: 'New' }, { state: 'stale', pruned: true }] }
  const sum = { nodes: 4, recompute: 2, rows: 5, dynamic: 1, worker_s: 2, errors: [] }
  assert.deepEqual(totals([plan]), sum, 'a bare summary')
  assert.deepEqual(totals([{ file: 'a.tlane', summary: plan }, { file: 'b.tlane', error: 'no table x' }]), { ...sum, errors: ['b.tlane: no table x'] })
}
{
  // A page opens with the project's graph and the text of its pipelines, and reads more of a file once it shows it.
  const { ensureFile, ensureFiles } = await import('../workbench/program.js')
  // The graph says where its functions are. An older server is asked for that, loop bodies included.
  const load = async (source, symbols, { apart = false, broken = false } = {}) => {
    const batches = []
    const compute = (id, more) => ({ id, kind: 'Compute', name: id, inputs: [], ...source && { source }, ...more })
    const graph = { tables: [], nodes: [compute('top', { path: 'a.tlane' }), { id: 'loop', kind: 'Loop', inputs: [], body: { nodes: [compute('inner')], tables: [] } }] }
    const answers = { initialize: { capabilities: { semanticTokensProvider: { legend: { tokenTypes: [] } } } }, 'tensorlane/files': ['a.tlane', 'ops.py', 'rows.py'],
      'tensorlane/source': '', 'tensorlane/graph': graph, 'textDocument/semanticTokens/full': { data: [1] }, 'textDocument/documentSymbol': symbols,
      'textDocument/definition': { uri: 'file:///workspace/ops.py', range: { start: { line: 4 } } } }
    const loaded = await program(async asked => {
      batches.push(asked.map(r => r.method + (r.path && ' ' + r.path)))
      return asked.map(r => r.params.path === 'rows.py' ? { error: 'expected a source' } : apart && r.method === 'tensorlane/graph' && (broken || !r.path) ? { error: 'missing ' + r.path }
        : structuredClone({ result: r.method === 'tensorlane/operation' ? { definition: { file: 'ops.py', line: r.params.node.length } } : answers[r.method] }))
    }, async () => ({ rows: [] }))
    const { nodes, files } = loaded
    return { first: batches.splice(0, 2), asked: batches, sources: nodes.length ? [nodes[0].source, nodes[1].body.nodes[0].source] : [], files, loaded }
  }
  const known = { file: 'ops.py', line: 1, end: 2 }, f = { name: 'f', kind: 12, selectionRange: { start: { line: 0, character: 0 } } }
  const start = ['initialize', 'tensorlane/files', 'tensorlane/graph']
  const now = await load(known, [f])
  assert.deepEqual([now.first, now.asked, now.sources], [[start, ['tensorlane/source a.tlane']], [], [known, known]], 'nothing left to ask is no request')
  assert.deepEqual(now.files.map(f => [f.path, f.text]), [['a.tlane', ''], ['ops.py', null], ['rows.py', null]])
  // A file is read once, whoever asks and however often, also by a later snapshot of the same program.
  const [file, same] = await Promise.all([ensureFile(now.loaded, 'a.tlane'), ensureFile({ ...now.loaded }, 'a.tlane')])
  assert.equal(file, same)
  assert.deepEqual([file.semantic, file.symbols[0].definition], [[1], { file: 'ops.py', line: 4 }])
  const outline = [['textDocument/semanticTokens/full a.tlane', 'textDocument/documentSymbol a.tlane'], ['textDocument/definition a.tlane']]
  assert.deepEqual(now.asked, outline)
  assert.equal((await ensureFile(now.loaded, 'ops.py')).text, '')
  assert.deepEqual(now.asked.slice(2), [['tensorlane/source ops.py']], 'code in another language has no outline')
  assert.deepEqual(await ensureFiles(now.loaded, ['rows.py', 'absent.py']), [null, null], 'refused data is never shown as source')
  // An older server says where functions are when asked, and has a graph for each file only.
  const old = await load(null, [f])
  assert.deepEqual(old.asked, [['tensorlane/operation a.tlane', 'tensorlane/operation a.tlane']])
  assert.deepEqual(old.sources, [{ file: 'ops.py', line: 3 }, { file: 'ops.py', line: 5 }])
  const each = await load(known, [f], { apart: true })
  assert.deepEqual([each.first, each.asked, each.sources], [[start, ['tensorlane/source a.tlane', 'tensorlane/graph a.tlane']], [], [known, known]])
  const none = await load(known, [], { apart: true, broken: true })
  assert.deepEqual([none.loaded.nodes, none.files.length], [[], 3], 'code that does not compile still shows its files')
  // What failed is asked again.
  const flaky = await load(known, [])
  let refuse = true
  const again = await program(async asked => {
    if (asked[0].method === 'textDocument/semanticTokens/full' && refuse) throw Error('lost')
    return asked.map(r => ({ result: r.method === 'initialize' ? { capabilities: { semanticTokensProvider: { legend: { tokenTypes: [] } } } }
      : r.method === 'tensorlane/files' ? ['a.tlane'] : r.method === 'tensorlane/graph' ? flaky.loaded : r.method === 'tensorlane/source' ? '' : r.method.endsWith('full') ? { data: [] } : [] }))
  }, async () => ({ rows: [] }))
  await assert.rejects(ensureFile(again, 'a.tlane'), /lost/)
  refuse = false
  assert.deepEqual((await ensureFile(again, 'a.tlane')).symbols, [])

  // A server that answers `answer(request)`, or nothing much. `asked` has its batches since the page opened.
  const serve = async (paths, answer) => {
    const asked = [], graph = { tables: [], nodes: [{ id: 'n', kind: 'Value', inputs: [] }] }
    const usual = { initialize: { capabilities: { semanticTokensProvider: { legend: { tokenTypes: [] } } } }, 'tensorlane/files': paths, 'tensorlane/graph': graph,
      'tensorlane/source': 'text', 'textDocument/semanticTokens/full': { data: [1] }, 'textDocument/documentSymbol': [] }
    const data = await program(async batch => {
      asked.push(batch)
      return batch.map((r, i) => answer(r, i) ?? structuredClone({ result: usual[r.method] ?? null }))
    }, async () => ({ rows: [] }))
    return { data, opened: asked.splice(0), asked }
  }
  const FULL = 'one batch has up to 16 MiB of text, ask for less at once'
  // One request that failed is no empty outline or missing text, and leaves the other files of its batch alone.
  for (const method of ['textDocument/documentSymbol', 'textDocument/semanticTokens/full', 'textDocument/definition', 'tensorlane/source']) {
    const path = method === 'tensorlane/source' ? 'c.py' : 'a.tlane'
    let fails = false
    const { data, asked } = await serve(['a.tlane', 'b.tlane', 'c.py'], r => fails && r.method === method && (r.params.path ?? r.path) === path ? { error: FULL }
      : r.method === 'textDocument/documentSymbol' ? { result: [structuredClone(f)] } : null)
    fails = true
    const [failed, ...others] = await Promise.allSettled([path, ...data.files.map(f => f.path).filter(p => p !== path)].map(p => ensureFile(data, p)))
    assert.match(String(failed.reason), /16 MiB/, method)
    assert(others.every(o => o.status === 'fulfilled' && o.value.text === 'text'), method)
    fails = false
    asked.length = 0
    const file = await ensureFile(data, path)
    assert.deepEqual([file.text, file.symbols?.length, file.semantic], path === 'c.py' ? ['text', undefined, undefined] : ['text', 1, [1]], method)
    assert(asked.length > 0, 'asked again')
  }
  // A file named twice is asked for once, and what is refused is not asked for again.
  {
    const { data, asked } = await serve(['a.py', 'rows.py'], r => r.params.path === 'rows.py' ? { error: 'expected a source, view, manifest or lock file' } : null)
    const [one, two, no] = await ensureFiles(data, ['a.py', 'a.py', 'rows.py', 'rows.py'])
    assert.deepEqual([one === two, one.text, no], [true, 'text', null])
    assert.equal(await ensureFile(data, 'rows.py'), null)
    assert.deepEqual(asked.map(batch => batch.map(r => r.params.path)), [['a.py', 'rows.py']])
  }
  // Many files are asked for within the limits of a batch.
  {
    const names = Array.from({ length: 150 }, (_, i) => `f${i}.tlane`), symbols = Array.from({ length: 10 }, () => f)
    const { data, opened, asked } = await serve(names, r => r.method === 'textDocument/documentSymbol' ? { result: structuredClone(symbols) } : null)
    assert.deepEqual(opened.slice(1).map(batch => batch.length), [64, 64, 22])
    assert.equal((await ensureFiles(data, names)).filter(file => file.symbols.length === 10).length, 150)
    const sizes = kind => asked.filter(batch => batch[0].method.endsWith(kind)).map(batch => batch.length).sort((a, b) => b - a)
    assert.deepEqual([sizes('full'), sizes('definition')], [[128, 128, 44], [512, 512, 220, 128, 128]])
  }
  // Files that fit alone and not together are asked for in smaller batches; one that never fits is an error.
  {
    const sizes = { 'a.tlane': 6, 'b.tlane': 6, 'c.tlane': 6, 'd.py': 9, 'e.py': 9, 'f.py': 17 }
    let left = 16
    const { data, opened, asked } = await serve(Object.keys(sizes), (r, i) => {
      if (!i) left = 16   // MiB of each batch
      if (r.method !== 'tensorlane/source') return null
      if (sizes[r.params.path] > left) return { error: FULL }
      left -= sizes[r.params.path]
      return { result: r.params.path }
    })
    const paths = batches => batches.splice(0).map(batch => batch.map(r => r.params.path))
    assert.deepEqual(data.files.slice(0, 3).map(file => file.text), ['a.tlane', 'b.tlane', 'c.tlane'])
    assert.deepEqual(paths(opened).slice(1), [['a.tlane', 'b.tlane', 'c.tlane'], ['c.tlane']], 'what fitted is not sent again')
    assert.deepEqual((await ensureFiles(data, ['d.py', 'e.py'])).map(file => file.text), ['d.py', 'e.py'])
    assert.deepEqual(paths(asked), [['d.py', 'e.py'], ['e.py']])
    await assert.rejects(ensureFile(data, 'f.py'), /16 MiB/)
    assert.deepEqual(paths(asked), [['f.py']], 'one request alone is not split')
  }
  // A graph that does not fit beside the first answers is asked for alone. One that is too large, or failed, is an error: those of single files would be incomplete.
  for (const [error, asks, fits] of /** @type {const} */ ([[FULL, 2, true], [FULL, 2, false], ['git failed', 1, false]])) {
    const graphs = [], opening = serve(['a.tlane'], (r, i) => r.method === 'tensorlane/graph' ? (graphs.push(r.path), fits && !i ? null : { error }) : null)
    await (fits ? opening.then(({ data }) => assert.equal(data.nodes.length, 1)) : assert.rejects(opening, { message: `graph: ${error}` }))
    assert.deepEqual(graphs, Array(asks).fill(''))
  }
  // Code that does not compile, or is too much to, has no graph and still shows its files.
  for (const answer of [{ result: { file: '', diagnostic: { file: 'a.tlane' }, errorCount: 1 } }, { error: 'this project has too much source to check it here' }]) {
    const { data } = await serve(['a.tlane'], r => r.method === 'tensorlane/graph' || answer.error && r.method.startsWith('textDocument/') ? answer : null)
    assert.deepEqual([data.nodes, (await ensureFile(data, 'a.tlane')).text], [[], 'text'])
  }
}
{
  // A layout worker that crashed is replaced by the next layout.
  const { place, elk } = await import('../workbench/graph/layout.js')
  const workers = []
  globalThis.Worker = /** @type {any} */ (class {
    constructor() { workers.push(this) }
    terminate() { this.ended = true }
    postMessage({ id }) { queueMicrotask(() => workers.length % 2 ? this.onerror({ message: 'crashed' }) : this.onmessage({ data: { id, error: 'answered' } })) }
  })
  for (const layout of [() => place([], []), () => elk({})]) {
    workers.length = 0
    await assert.rejects(layout(), /crashed/)
    await assert.rejects(layout(), /answered/)
    assert.deepEqual(workers.map(w => Boolean(w.ended)), [true, false])
  }
}
console.log('Workbench contracts passed')
process.exit(0)   // the page's polling would go on
