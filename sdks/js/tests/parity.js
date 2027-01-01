// What the client sends and how it reads the answer, against a server that only
// records requests. Run: node --test sdks/js/tests/parity.js
import assert from 'node:assert/strict'
import { getEventListeners } from 'node:events'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import http from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { after, before, beforeEach, test } from 'node:test'
import * as sdk from '../index.js'

const COMMIT = 'a'.repeat(64), ORIGIN = '17293822569102704641'
const RUN = { branch: 'dev', progress: { run: 'r1', state: { Succeeded: COMMIT } } }
const TRANSFERRED = `{"Transferred":{"origin":${ORIGIN},"commit":"${COMMIT}","git":"","objects_copied":2}}`
const ANSWERS = {
  // As the server sends it: without what is empty.
  share: { Share: { share_id: 's1', source_commit: COMMIT, target: { path: 'a.tlane', name: 'x' }, share_commit: COMMIT, created_ms: 1 } }, revoke_share: { Revoked: false }, fetch: TRANSFERRED, pull: TRANSFERRED, push: TRANSFERRED,
  migrate_refs: { Migrated: { from: 'object', to: 'postgres', refs_copied: 1, commits_mirrored: 0 } },
  Schema: { Schema: {} }, Observe: { Run: RUN }, Run: { Run: RUN }, Retry: { Run: RUN }, CancelRun: { Cancelled: true }, Plan: { Plan: { plan_hash: 'h' } },
  SnapshotTables: { SnapshotTables: { run_id: 'r1', names: ['a.tlane:x'], next: null } },
  Tags: ({ after }) => ({ Tags: { version: 'v1', entries: after?.[1] === 'z' ? [] : [{ name: after ? 'z' : 'a', commit: COMMIT }] } }),
  ChangeTag: [], Maintenance: ({ Gc: gc }) => gc ? [{ Change: { Collection: { stamp: 5, reclaimable_bytes: 7 } } }, ...gc.brief ? [] : [{ Change: { Candidate: { port: 'x', selected: true } } }]]
    : { Change: { Pin: { id: 'p1' } } }, Program: { Program: { port: null } }, Permissions: { Permissions: ['edit'] },
  BlobSign: { SignedMedia: { ticket: 't', length: 4 } },
  Edit: { Edited: { commit_id: COMMIT, rows: 1 } },
  OpenActor: [{ Actor: { methods: { add: { params: [['n', 0, 0], ['by', 0, 0]] } } } }, { Continue: 'c1' }],
  Continue: [{ Returned: 3 }, { Continue: 'c2' }],
}
// What two tokens of a hosted server see: each its own project, and both the one they share.
const PROJECT = { 'Bearer a': 'one', 'Bearer b': 'two', 'Bearer c': 'three', 'Bearer d': 'four' }
const sees = token => [...'Bearer a,Bearer b'.includes(token) ? ['shared'] : [], PROJECT[token]].map(name => ({ name }))
const edge = (from, to) => ({ from, alias: 'up', to })
const SPANNING = {
  '': (_, token) => ({ projects: sees(token) }),
  // An answer lists only the best of `many`.
  search: ({ query }, token) => ({ results: sees(token), failed: [], matches: query === 'many' ? 80 : sees(token).length, projects: sees(token).length, pending: 0 }),
  dependencies: (_, token) => ({ projects: sees(token), edges: [edge('shared', token === 'Bearer b' ? 'two' : null)] }),
  impact: ({ project }, token) => project === 'shared' ? { upstream: project, projects: [{ project: 'down', ...token === 'Bearer b' ? { error: 'may not see its code' } : { plans: [] } }] }
    : project === PROJECT[token] ? { upstream: project, projects: [{ project: 'shared', plans: [] }] }
    : { Failed: { code: 'NotFound', message: 'no such project' } },
}
let host, address, seen, windowed, pipelines, answered

before(async () => {
  host = http.createServer(async (request, response) => {
    let text = ''
    for await (const part of request) text += part
    const [, root, , operation = ''] = request.url.split('/')
    if (root === 'screen') {
      seen.push({ route: request.url, type: request.headers['content-type'], text, token: request.headers.authorization })
      return response.writeHead(windowed.status, windowed.headers).end(windowed.text)
    }
    if (operation === 'File') return response.writeHead(206, { 'content-type': 'audio/wav' }).end('wave')
    const [first] = text.split('\n'), body = first ? JSON.parse(first) : null
    seen.push({ operation, body, key: request.headers['idempotency-key'], token: request.headers.authorization, method: request.method })
    const answer = ANSWERS[operation], given = operation === 'Editor' ? editorAnswer(body) : SPANNING[operation] ? SPANNING[operation](body, request.headers.authorization)
      : typeof answer === 'function' ? answer(body) : answer
    const lines = [given].flat().map(line => typeof line === 'string' ? line : JSON.stringify(line))
    if (!lines.at(-1)?.includes('"Continue"')) lines.push('"Done"')
    response.writeHead(200, { 'tl-upload': 'inline' }).end(lines.join('\n') + '\n')
  })
  await new Promise(done => host.listen(0, '127.0.0.1', done))
  address = `http://127.0.0.1:${host.address().port}`
})
beforeEach(() => { seen = []; for (const name of ['TL_URL', 'TL_TOKEN', 'TL_PROJECT', 'TL_BRANCH']) delete process.env[name] })
after(() => { host.closeAllConnections(); host.close() })
const open = options => sdk.connect(`${address}/demo`, { branch: 'dev', ...options })
const sent = () => seen.map(({ operation, body }) => [operation, body])

/** `answered` limits how many requests an answer has records for. */
const editorAnswer = ({ requests }) => ({ Editor: requests.slice(0, answered).map(({ path, method }) =>
  ({ result: method === 'tensorlane/files' ? pipelines : { items: path === 'p600.tlane' ? [{ message: 'wrong' }] : [] } })) })

test('a check asks for at most 512 files at once and never leaves one out', async () => {
  const db = open()
  pipelines = Array.from({ length: 700 }, (_, i) => `p${i}.tlane`); answered = Infinity
  assert.deepEqual(await db.code.check(), [{ path: 'p600.tlane', diagnostics: [{ message: 'wrong' }] }])
  assert.deepEqual(seen.map(({ body }) => body.requests.length), [1, 512, 188])
  answered = 187
  await assert.rejects(db.code.check(), { name: 'SchemaError', message: 'the server answered 187 of 512 editor requests' })
})

test('the checkout is no branch, also as the source of a plan', async () => {
  const db = open()
  pipelines = []; answered = Infinity
  for (const at of ['Checkout', { checkout: true }, 'exp/x', COMMIT]) await db.code.files({ at })
  assert.deepEqual(seen.map(({ body }) => [body.branch, body.at]), [['dev', 'Checkout'], ['dev', 'Checkout'], ['exp/x', 'Head'], ['dev', { Commit: COMMIT }]])
})

test('what spans projects asks every token', async () => {
  const both = sdk.server(address, { tokens: ['a', 'b'] }), names = list => list.map(({ name }) => name)
  const found = await both.search('x')
  assert.deepEqual([names(found.results), found.matches, found.projects], [['shared', 'one', 'two'], 3, 3])
  const { projects, edges } = await both.dependencies()
  assert.deepEqual([names(projects), edges], [['shared', 'one', 'two'], [edge('shared', 'two')]])
  assert.deepEqual(await both.impact('two'), { upstream: 'two', projects: [{ project: 'shared', plans: [] }] })
  await assert.rejects(both.impact('absent'), sdk.NotFound)
})

test('what several tokens see is counted once', async () => {
  const counts = async (tokens, query) => { const { matches, projects } = await sdk.server(address, { tokens }).search(query); return [matches, projects] }
  assert.deepEqual(await counts(['a', 'a'], 'x'), [2, 2])
  assert.deepEqual(await counts(['a', 'b'], 'many'), [80, 3], 'at least those of one answer')
  assert.deepEqual(await counts(['c', 'd'], 'many'), [160, 2], 'nothing is shared')
})

test('a token that fails on a project never hides the answer of another', async () => {
  for (const tokens of [['a', 'b'], ['b', 'a']])
    assert.deepEqual((await sdk.server(address, { tokens }).impact('shared')).projects, [{ project: 'down', plans: [] }])
})

test('no tokens are the default one', async () => {
  process.env.TL_TOKEN = 'a'
  assert.equal((await sdk.server(address, { tokens: [] }).impact('one')).upstream, 'one')
  assert.equal(seen[0].token, 'Bearer a')
})

test('a dry run keeps its candidates beside what it found', async () => {
  const { storage } = open()
  assert.deepEqual(await storage.collect({ dryRun: true, candidates: true }), { stamp: 5, reclaimable_bytes: 7, candidates: [{ port: 'x', selected: true }] })
  assert.deepEqual(await storage.collect({ dryRun: true }), { stamp: 5, reclaimable_bytes: 7 })
  assert.deepEqual(await storage.candidates(), [{ port: 'x', selected: true }])
  assert.deepEqual(seen.map(({ body }) => body.Gc.brief), [false, true, false])
  await storage.collect({ dryRun: true, mode: 'full' })
  assert.deepEqual(seen.map(({ body }) => body.Gc.mode), ['manual', 'manual', 'manual', 'full'])
})

test('shares carry every field and a key', async () => {
  const db = open()
  const { share_id, columns, filter_sql } = await db.share('a.tlane:x')
  assert.deepEqual([share_id, columns, filter_sql], ['s1', [], null])
  await db.share('a.tlane:x', { at: 'v1', columns: ['id'], filter: 'id > 1' })
  await sdk.connect(`${address}/demo`).share('a.tlane:x')
  assert.equal(await db.revokeShare('s1'), false)
  assert.deepEqual(sent(), [
    ['share', { at: 'dev', table: 'a.tlane:x', columns: [], filter: null }],
    ['share', { at: 'v1', table: 'a.tlane:x', columns: ['id'], filter: 'id > 1' }],
    ['share', { at: 'main', table: 'a.tlane:x', columns: [], filter: null }],
    ['revoke_share', { share_id: 's1' }],
  ])
  assert(seen.every(({ key, method }) => key?.length === 32 && method === 'POST'))
})

test('transfers name the other store, whose ID stays exact', async () => {
  const db = open()
  for (const name of ['fetch', 'pull', 'push']) assert.equal((await db[name]('team', 'r2://b/p', 'main', { slice: 'SELECT 1' })).origin, BigInt(ORIGIN))
  await db.pull('team', 'r2://b/p', 'main')
  const body = { remote: 'team', url: 'r2://b/p', branch: 'main', slice: 'SELECT 1' }
  assert.deepEqual(sent(), [['fetch', body], ['pull', body], ['push', body], ['pull', { ...body, slice: null }]])
  assert(seen.every(({ key }) => key))
})

test('refs move to another backend', async () => {
  assert.equal((await open().migrateRefs('postgres')).refs_copied, 1)
  assert.deepEqual(sent(), [['migrate_refs', { to: 'postgres' }]])
})

test('runs are waited for, cancelled and retried by ID', async () => {
  const { runs } = open()
  assert.equal((await runs.wait(null, { timeoutMs: 5 })).info.state, 'succeeded')
  assert.equal(await runs.cancel('r1'), true)
  assert.equal((await runs.retry()).id, 'r1')
  await runs.of({ ...RUN, branch: 'other' }).retry({ onlyErrors: true, workers: 2 })
  assert.deepEqual(sent(), [
    ['Observe', { branch: 'dev', run: null, mode: { Wait: { timeout_ms: 5 } } }],
    ['CancelRun', 'r1'],
    ['Retry', { branch: 'dev', run: null, workers: null, only_errors: false, filter: null }],
    ['Retry', { branch: 'other', run: 'r1', workers: 2, only_errors: true, filter: null }],
  ])
})

test('the server chooses the branch of a preset that nobody named', async () => {
  const target = { File: { path: 'odd:name.tlane', names: ['x'] } }
  await sdk.connect(`${address}/demo`).plan('nightly')
  await open().run(target)
  await open().on('exp/x').plan('nightly', { commit: COMMIT })
  const [plan, run, other] = seen.map(({ body }) => body)
  assert.deepEqual([plan.branch, run.plan.branch, other.branch], [null, 'dev', 'exp/x'])
  assert.deepEqual([run.plan.selection.target, other.source], [target, { Recorded: COMMIT }])
})

test('tags are found on later pages, and versions list their tables', async () => {
  const db = open()
  await db.untag('z')
  assert.deepEqual(seen.at(-1).body, { name: 'z', commit: COMMIT, change: { Remove: { version: 'v1' } } })
  assert.deepEqual(seen[1].body, { after: ['v1', 'a'] })
  await assert.rejects(db.untag('absent'), sdk.NotFound)
  await assert.rejects(db.tag('t', { id: 'r1', info: { commit: null } }), sdk.DefinitionError)
  assert.deepEqual((await db.snapshotTables(COMMIT, { after: 'a' })).names, ['a.tlane:x'])
  assert.deepEqual(seen.at(-1).body, { branch: 'dev', commit: COMMIT, after: 'a' })
  assert.deepEqual(await db.pins(), [{ id: 'p1' }])
})

test('actors take named arguments and the version of the client', async () => {
  const echo = open({ commit: COMMIT }).actor('a.tlane:echo')
  assert.equal(await echo.method('add', [1], { named: { by: 2 } }).result(), 3)
  assert.deepEqual(seen[0].body.source, { Recorded: COMMIT })
  await assert.rejects(echo.method('absent', [(async function* () {})()]).result(), sdk.NotFound)
  assert.equal(await echo.call('add', 1), 3)
})

test('an app without a page is an error, and edits name their table', async () => {
  const db = open()
  await assert.rejects(db.apps.start('a'), { name: 'ExecutionError', message: 'the app has no page' })
  await db.table('dir/a.tlane:x').edit('UpsertId', { _id: 1 })
  await db.table('x').append({ id: 1 })
  const edits = seen.filter(({ operation }) => operation === 'Edit').map(({ body }) => [body.path, body.name, body.action])
  assert.deepEqual(edits, [['dir/a.tlane', 'x', 'UpsertId'], ['', 'x', 'Append']])
})

test('a window is asked without a token and says why it refused', async () => {
  process.env.TL_TOKEN = 'secret'
  const { screen } = sdk.anonymous(address)
  windowed = { status: 200, text: '{"ok":true}' }
  assert.deepEqual(await screen.window('page', '<p>'), { ok: true })
  assert.deepEqual([seen[0].route, seen[0].type, seen[0].text, seen[0].token], ['/screen/page', 'text/html; charset=utf-8', '<p>', undefined])
  windowed = { status: 429, headers: { 'Retry-After': '2' }, text: '{"error":"slow down"}' }
  await assert.rejects(screen.tabs(), { name: 'RateLimited', message: 'slow down', retryAfterMs: 2000 })
  windowed = { status: 404, text: '' }
  await assert.rejects(screen.tabs(), { name: 'NotFound', message: 'only `tl ui` has open tabs' })
  const closed = http.createServer()
  await new Promise(done => closed.listen(0, '127.0.0.1', done))
  const { port } = closed.address()
  await new Promise(done => closed.close(done))
  await assert.rejects(sdk.anonymous(`http://127.0.0.1:${port}`).screen.tabs(), { name: 'ConnectionLost', mayHaveHappened: false })
})

test('a folder answers on a socket with the token that `tl` says', async () => {
  const folder = mkdtempSync(join(tmpdir(), 'tl-')), socket = join(folder, 'api.sock'), here = http.createServer((...given) => host.emit('request', ...given))
  await new Promise(done => here.listen(socket, done))
  const said = JSON.stringify({ url: `unix:${socket}`, project: 'demo', token: 'saved', branch: 'main' })
  writeFileSync(join(folder, 'tl'), `#!/bin/sh\necho '${said}'\n`, { mode: 0o755 })
  process.env.TL_BIN = join(folder, 'tl')
  try {
    const db = sdk.connect(folder)
    assert.deepEqual(await db.permissions(), ['edit'])
    await sdk.connect(folder, { token: 'mine' }).permissions()
    assert.deepEqual(seen.map(({ token }) => token), ['Bearer saved', 'Bearer mine'])
    await assert.rejects(db.files.url(sdk.FileRef.from('0'.repeat(104))), sdk.DefinitionError)
  } finally {
    delete process.env.TL_BIN
    here.closeAllConnections(); here.close(); rmSync(folder, { recursive: true })
  }
})

test('a view gets the same client as one classic script', async () => {
  const root = new URL('../../../ui/workbench/views/custom/', import.meta.url), fetched = globalThis.fetch
  globalThis.fetch = async path => new Response(readFileSync(path.startsWith('/workbench/sdk/')
    ? new URL(`../${path.slice(15)}`, import.meta.url) : new URL(path.split('/').at(-1), root)))
  try {
    const { viewClient } = await import(new URL('bundle.js', root))
    const script = await viewClient({ project: 'demo', branch: 'dev' })
    globalThis.addEventListener ??= () => {}
    new Function(script)()
    assert.equal(typeof globalThis.tl.connect().share, 'function')
  } finally { globalThis.fetch = fetched; delete globalThis.tl }
})

/** `use(tl)` in a view that shows `commit`, whose page passes every request on. */
async function inView(commit, use) {
  const root = new URL('../../../ui/workbench/views/custom/', import.meta.url), { fetch, window, addEventListener } = globalThis
  globalThis.fetch = async path => new Response(readFileSync(path.startsWith('/workbench/sdk/')
    ? new URL(`../${path.slice(15)}`, import.meta.url) : new URL(path.split('/').at(-1), root)))
  let hear
  const answer = data => hear({ source: globalThis.window.parent, data: { __tl: true, ...data } })
  const postMessage = async ({ type, id, path, method, headers, body }) => {
    if (type !== 'fetch') return
    const response = await fetch(address + path, { method, headers, body })
    answer({ id, answer: { status: response.status, headers: [...response.headers] } })
    answer({ id, chunk: new Uint8Array(await response.arrayBuffer()) })
    answer({ id, end: true })
  }
  try {
    const script = await (await import(new URL('bundle.js', root))).viewClient({ project: 'demo', branch: 'dev', commit })
    globalThis.fetch = () => { throw Error('an opaque page reaches nothing itself') }
    globalThis.window = { parent: { postMessage } }
    globalThis.addEventListener = (type, listen) => { if (type === 'message') hear = listen }
    new Function(script)()
    await use(globalThis.tl, fetch)
  } finally { Object.assign(globalThis, { fetch, window, addEventListener }); delete globalThis.tl }
}

test('a view opens other branches and versions of its project', () => inView(COMMIT, async tl => {
  const other = 'b'.repeat(64)
  for (const db of [tl.connect(), tl.connect({ branch: 'exp/x' }), tl.connect(undefined, { commit: other }), tl.connect().on('exp/y')]) await db.schema()
  assert.deepEqual(sent(), [['Schema', { branch: 'dev', commit: COMMIT }], ['Schema', { branch: 'exp/x' }],
    ['Schema', { branch: 'dev', commit: other }], ['Schema', { branch: 'exp/y' }]])
}))

test('a view links files on any branch and edits without asking how', () => inView(null, async (tl, fetch) => {
  const link = await tl.connect().on('dev').files.url('0'.repeat(104))
  assert.match(link, /^blob:/)
  assert.equal(await (await fetch(link)).text(), 'wave')
  URL.revokeObjectURL(link)
  assert.deepEqual(await tl.connect().table('a.tlane:x').append({ id: 1 }), { commit: COMMIT, rows: 1 })
  assert.deepEqual(seen.map(({ operation }) => operation), ['BlobSign', 'Edit'])
}))

test('a view forgets the signal of a request that ended', () => inView(null, async tl => {
  const { signal } = new AbortController()
  await tl.connect().runs.wait(null, { signal })
  assert.equal(getEventListeners(signal, 'abort').length, 0)
  await assert.rejects(tl.connect().runs.wait(null, { signal: AbortSignal.abort() }), { name: 'AbortError' })
}))

test('an address without a project is refused, also with a private root', async () => {
  for (const ca of [undefined, 'PEM']) await assert.rejects(sdk.connect('https://host.invalid/', { ca }).health(), TypeError)
})

test('an input may be followed by an argument named like a method of objects', async () => {
  const echo = open().actor('a.tlane:echo'), input = () => (async function* () {})()
  assert.equal(await echo.method('add', [input()], { named: { toString: 1 } }).result(), 3)
  await assert.rejects(echo.method('add', [input(), 1], { named: { by: 2 } }).result(), TypeError)
})
