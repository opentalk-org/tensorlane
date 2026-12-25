// Every call of the SDK against a real project, the same in Node and in a
// page. `sdk` is the module; `db` is a client with all permissions on a
// branch of its own, whose code is `sdk.tlane` and `sdk_calls.py` below.
export const FLOW = `type Note { word: str, count: int? }
from "sdk_calls.py" import double, Echo
external clips: { key id: int, text: str, size: int, sound: blob? }
external hard: { key id: int, f: float?, raw: bytes, big: int }
let lengths = sql\`SELECT id, big FROM \${hard}\`
let sent = [7]
let seed = [31, 32]
let result = double(seed.value)
actor echo = Echo()
`
export const OPS = `from typing import AsyncIterator, Iterator

def double(value: int) -> int:
    print("doubling", value)
    return value * 2

class Echo:
    def __init__(self):
        self.seen = 0

    def add(self, n: int) -> int:
        self.seen += n
        return self.seen

    def count(self, n: int) -> Iterator[int]:
        for value in range(n):
            yield value

    def fail(self) -> int:
        raise ValueError("three")

    async def twice(self, values: AsyncIterator[int], plus: int = 0) -> AsyncIterator[int]:
        async for value in values:
            yield value * 2 + plus
`

function same(got, expected, what) {
  const text = value => JSON.stringify(value, (_, one) => typeof one === 'bigint' ? `${one}n` : one)
  if (text(got) !== text(expected)) throw Error(`${what}: got ${text(got)}, expected ${text(expected)}`)
}
async function fails(call, type, what) {
  try { await call() } catch (error) {
    if (error instanceof type) return error
    throw error
  }
  throw Error(`${what}: expected ${type.name}`)
}
const collect = async values => { const all = []; for await (const value of values) all.push(value); return all }

const cases = {
  async 'rows, types and parameters'({ sdk, db }) {
    const rows = db.sql(`SELECT 9007199254740993 AS big, CAST('NaN' AS DOUBLE) AS nan, make_array(9007199254740993) AS list, arrow_cast(make_array(9007199254740993), 'FixedSizeList(1, Int64)') AS tensor, :word AS word`, { word: 'é' })
    const [row] = await rows.all()
    same([row.big, Number.isNaN(row.nan), row.list, row.tensor, row.word], [9007199254740993n, true, [9007199254740993n], [9007199254740993n], 'é'], 'values')
    same(rows.columns.map(column => column.type), ['Int64', 'Float64', { List: 'Int64' }, { List: 'Int64' }, 'Utf8'], 'types')
    same(await db.sql('SELECT ? AS n', [2]).first(), { n: 2 }, 'a list of parameters')
    await fails(() => db.sql('SELECT * FROM nothing').all(), sdk.SchemaError, 'an unknown table')
    if (globalThis.process) same((await db.sql('SELECT 1 AS n').arrow().catch(error => error.code)), 'ERR_MODULE_NOT_FOUND', 'without apache-arrow')
  },
  async 'runs'({ db, sdk }) {
    const plan = await db.plan('sdk.tlane:result')
    const run = await db.run('sdk.tlane:result', { plan, message: 'from the SDK' })
    const states = await collect(run.watch())
    same(states.at(-1).state, 'succeeded', 'the last state')
    const done = await run.wait({ timeoutMs: 1000 })
    same([done.run_message, done.commit.length], ['from the SDK', 64], 'a finished run')
    same(await db.sql('SELECT value FROM "sdk.tlane:result" ORDER BY value').all(), [{ value: 62 }, { value: 64 }], 'its rows')
    same([(await db.runs.latest()).id, (await db.runs.get(run.id)).info.state], [run.id, 'succeeded'], 'finding a run')
    same((await run.logs().all()).filter(row => row.line.includes('doubling')).length, 2, 'what it printed')
    same(await run.errors(), {}, 'errors')
    same(await run.cancel(), false, 'stopping a finished run')
    same((await db.runs.failed()).entries, [], 'failed runs')
    await fails(() => db.run('sdk.tlane:absent'), sdk.TensorlaneError, 'an unknown target')
    same(typeof (await db.planFingerprint()).fixed, 'boolean', 'whether a plan is current')
    const tried = await db.run('sdk.tlane:result', { tryRows: 1 })
    same([tried.branch.startsWith('try/'), (await tried.wait()).completed_rows <= 1], [true, true], 'a try on its own branch')
    await fails(() => db.run('sdk.tlane', { tryRows: 1 }), sdk.TensorlaneError, 'a try without a table')
    const copy = await db.run('sdk.tlane:result', { commit: done.commit, from: done.commit, branch: 'exp/sdk-copy' })
    same([copy.branch, (await copy.wait()).state], ['exp/sdk-copy', 'succeeded'], 'the code and data of a version on another branch')
    await db.branch('exp/sdk-copy').delete()
    await db.branch(tried.branch).delete()
    same((await db.permissions()).includes('run'), true, 'what this token may do')
    const again = await db.run('sdk.tlane:result', { continuous: true, debounceMs: 50 })
    same((await again.status()).state, 'running', 'the state of a continuous run')
    same(await again.cancel(), true, 'stopping a continuous run')
  },
  async 'edits and pages'({ db, sdk }) {
    const clips = db.table('sdk.tlane:clips'), row = (id, text) => ({ id, text, size: 1, sound: null })
    same((await clips.append([row(1, 'a'), row(2, 'b'), row(9007199254740993n, 'big')])).rows, 3, 'appended')
    await clips.upsert(row(2, 'B'))
    await clips.delete({ id: 1 })
    same(await db.sql('SELECT id, text FROM "sdk.tlane:clips" ORDER BY id').all(), [{ id: 2, text: 'B' }, { id: 9007199254740993n, text: 'big' }], 'edited rows')
    await clips.append([3, 4, 5].map(id => row(id, 'x')))
    const pages = []
    for (let after; after !== null;) {
      const page = await clips.rows({ sort: '-id', columns: ['id'], where: 'id < :most', params: { most: 100 }, limit: 2, after })
      pages.push(page.rows.map(one => one.id))
      after = page.next
    }
    same(pages, [[5, 4], [3, 2], []], 'sorted pages')
    const first = await clips.rows({ limit: 3 })
    same((await clips.rows({ limit: 3, after: first.next })).rows.length, 2, 'pages in stored order')
    await fails(() => clips.append({ id: 3, text: 'again', size: 1, sound: null }), sdk.TensorlaneError, 'a duplicate key')
  },
  async 'files'({ db, sdk }) {
    const bytes = Uint8Array.from({ length: 2_500_000 }, (_, i) => i * 7), clips = db.table('sdk.tlane:clips')
    const file = await db.files.put(bytes)
    await clips.append([{ id: 50, text: 'stored', size: 1, sound: file }, { id: 51, text: 'inline', size: 1, sound: Uint8Array.of(1, 2, 3) }])
    const [stored, inline] = await db.sql('SELECT sound FROM "sdk.tlane:clips" WHERE id >= 50 AND id < 60 ORDER BY id').all()
    same(await db.files.read(inline.sound), Uint8Array.of(1, 2, 3), 'bytes sent in the row')
    same(stored.sound.length, bytes.length, 'the size of a stored file')
    await fails(() => db.sql('SELECT octet_length(sound) AS n FROM "sdk.tlane:clips"').all(), sdk.SchemaError, 'the size of a stored file in SQL')
    const absent = String(stored.sound).replace(/^......../, '00000000')
    await fails(() => clips.append({ id: 52, text: 'absent', size: 1, sound: sdk.FileRef.from(absent) }), sdk.NotFound, 'a file that nobody stored')
    const whole = await db.files.read(stored.sound)
    same([whole.length, whole.every((byte, i) => byte === bytes[i])], [bytes.length, true], 'an uploaded file')
    same(await db.files.read(String(stored.sound), { start: 5, end: 8 }), bytes.slice(5, 8), 'a range, by its text')
  },
  async 'watching'({ db }) {
    const clips = db.table('sdk.tlane:clips')
    same((await clips.watch().next()).value.rows_added, 3, 'the first change of the table')
    const [{ commit: before }] = await db.log({ limit: 1 }), one = clips.watch({ since: before }), two = clips.watch({ since: before })
    const { commit } = await clips.append({ id: 70, text: 'seen', size: 1, sound: null })
    const [first, second] = await Promise.all([one.next(), two.next()])
    same([first.value.commit_id, second.value.commit_id, first.value.rows_added], [commit, commit, 1], 'both see the change')
    await one.return()
    const { commit: later } = await clips.append({ id: 71, text: 'later', size: 1, sound: null })
    same((await two.next()).value.commit_id, later, 'the other goes on')
    await two.return()
    const resumed = clips.watch({ since: before })
    same([(await resumed.next()).value.commit_id, (await resumed.next()).value.commit_id], [commit, later], 'resuming catches up')
    await resumed.return()
  },
  async 'actors'({ db, sdk }) {
    const echo = db.actor('sdk.tlane:echo')
    same(await Promise.all([echo.call('add', 1), echo.call('add', 2)]), [1, 3], 'calls keep their order')
    same(await collect(echo.stream('count', 3)), [0, 1, 2], 'yielded values')
    same((await fails(() => echo.call('fail'), sdk.ActorError, 'a method that raises')).type, 'ValueError', 'what it raised')
    same(await echo.call('add', 1), 4, 'the session goes on')
    async function* input() { for (const value of [4, 5, 6]) yield value }
    same(await collect(echo.stream('twice', input(), 1)), [9, 11, 13], 'streamed both ways')
    async function* broken() { yield 1; throw Error('no more') }
    const lost = await fails(() => collect(echo.stream('twice', broken())), Error, 'input that fails')
    same(lost.message, 'no more', 'why it failed')
    await echo.close()
    const other = db.actor('sdk.tlane:echo')
    await fails(() => other.call('absent'), sdk.NotFound, 'a method that does not exist')
    await fails(() => other.call('add', new Uint8Array(1)), TypeError, 'a value JSON would change')
    same(await other.call('add', 1), 1, 'a first call that was refused leaves the actor usable')
    await other.close()
    other.next = '0'.repeat(32)
    same(await other.call('add', 1), 2, 'a session that ended while idle is taken over')
    await other.close()
  },
  async 'versions'({ db }) {
    const [head, before] = await db.log({ limit: 2 })
    same((await db.log({ at: before.commit, limit: 1 }))[0].commit, before.commit, 'history from a commit')
    same((await db.sql('SELECT count(*) AS n FROM "sdk.tlane:clips"', null, { at: before.commit }).first()).n > 0, true, 'an older version')
    same(Array.isArray(await db.diff(before.commit, head.commit)), true, 'a diff')
    same(typeof await db.changes(before.commit, head.commit), 'object', 'changes')
    const block = db.inspect('SELECT count(*) AS n FROM "sdk.tlane:clips"', { commit: head.commit, block: 0 })
    same([typeof (await block.first()).n, block.snapshot.commit], ['number', head.commit], 'one block of a version')
    const planned = await db.planFiles(), [first] = planned.plans, path = first.file
    same([await db.code.read(path, { at: planned.source }), (await db.planFiles({ commit: head.commit })).fingerprint],
      [await db.code.read(path), null], 'what each file would run, and the code it planned')
    // A hosted project has no checkout that could differ from its newest version.
    const compare = () => db.changes(head.commit, planned.source)
    if (planned.hosted) await fails(compare, Error, 'comparing a checkout that a hosted project does not have')
    else same(Array.isArray((await compare()).files), true, 'changes of the planned code')
    same((await db.branches()).some(branch => branch.name === db.at), true, 'branches')
    same(Array.isArray(await db.branches({ compare: db.at })), true, 'compared branches')
    const run = await db.run('sdk.tlane:result')
    await run.wait()
    await db.tag('sdk-tag', run)
    same((await db.tags()).entries.map(tag => tag.name), ['sdk-tag'], 'tags')
    same((await db.sql('SELECT count(*) AS n FROM "sdk.tlane:result"', null, { at: 'sdk-tag' }).first()).n, 2, 'a query at a tag')
    same([(await db.log({ at: 'sdk-tag', limit: 1 }))[0].commit, (await db.schema({ at: 'sdk-tag' })).commit], [run.info.commit, run.info.commit], 'history and schema at a tag')
    same((await db.code.read('sdk_calls.py', { at: 'sdk-tag' })).includes('def double'), true, 'source at a tag')
    await db.untag('sdk-tag')
    same((await db.tags()).entries, [], 'no tags')
    const pin = await db.pin('sdk.tlane:result', { at: head.commit })
    same((await db.pins()).map(one => one.Pin.id), [pin.id], 'pins')
    await db.unpin(pin.id)
    same(await db.pins(), [], 'no pins')
    same(await db.branch(db.at).reset(before.commit), before.commit, 'moving a branch back')
    const ahead = await db.run('sdk.tlane:result', { branch: 'exp/ahead', from: db.at })
    const { commit } = await ahead.wait()
    same(await db.branch(db.at).fastForward('exp/ahead'), commit, 'and forward')
    await db.branch('exp/ahead').delete()
    const old = await db.run('sdk.tlane:result', { branch: 'exp/old', from: before.commit })
    same((await old.wait()).state, 'succeeded', 'a branch from an older version')
    await db.branch('exp/old').delete()
    const trace = await db.table('sdk.tlane:result').trace(0, { column: 'value' })
    same(trace.lineage.some(row => row.table === 'sdk.tlane:seed'), true, 'what made a value')
  },
  async 'code'({ db }) {
    same((await db.code.files()).includes('sdk.tlane'), true, 'files')
    same((await db.code.read('sdk_calls.py')).includes('def double'), true, 'source')
    same(await db.code.check(), [], 'no diagnostics')
    same((await db.code.read('sdk.tlane', { at: db.at })).includes('external clips'), true, 'source of a branch')
    same(Array.isArray(await db.code.format('sdk.tlane')) , true, 'formatting')
    for (const [language, field] of Object.entries({ python: 'count: int | None', typescript: 'count: number | bigint | null', rust: 'pub count: Option<i64>' })) same((await db.code.types(language)).includes(field), true, `types for ${language}`)
  },
  async 'the project'({ db, sdk, server }) {
    const { tables, actors } = await db.schema()
    same([tables.some(table => table.target === 'sdk.tlane:clips'), actors.length > 0], [true, true], 'schema')
    for (const call of ['health', 'resources', 'telemetry', 'services', 'doctor']) same(typeof await db[call](), 'object', call)
    same([typeof await db.storage.usage(), typeof await db.storage.evicted(), typeof await db.storage.policy()], ['object', 'object', 'object'], 'storage')
    await db.storage.setPolicy(await db.storage.policy())
    const preview = await db.storage.collect({ dryRun: true, policy: { mode: 'ttl', ttl: 86400 } })
    same([preview.dry_run, Array.isArray(await db.storage.candidates())], [true, true], 'what a cleanup would do')
    await fails(() => db.storage.collect({ stamp: preview.stamp - 1 }), Error, 'a cleanup of a store that changed')
    await fails(() => db.service('absent').scale(2), sdk.NotFound, 'an unknown service')
    same([await db.apps.list(), await db.apps.views()], [[], []], 'apps and views')
    same(await db.apps.list({ at: { checkout: true } }), [], 'apps of the checkout')
    // What runs apps and removes projects is the window or server around them.
    await fails(() => db.apps.start('page'), sdk.TensorlaneError, 'an app without a window')
    if (server) {
      const [listed] = await server.projects()
      same((await server.project(listed.name, { branch: db.at }).schema()).tables.length > 0, true, 'a listed project')
      const gone = await db.delete()
      same([gone.project, gone.token.length > 0], [listed.name, true], 'what a removal deletes')
      await fails(() => db.delete({ confirm: 'other', preview: gone }), Error, 'a removal under another name')
    } else await fails(() => db.delete(), sdk.TensorlaneError, 'removal without a window')
    await db.secrets.set('SDK_WORD', 'hidden')
    same([(await db.secrets.list()).includes('SDK_WORD'), await db.secrets.get('SDK_WORD')], [true, 'hidden'], 'a secret')
    await db.secrets.remove('SDK_WORD')
    same((await db.secrets.list()).includes('SDK_WORD'), false, 'a removed secret')
  },
  async 'pages that end on hard values'({ db }) {
    const hard = db.table('sdk.tlane:hard')
    await hard.append([NaN, -Infinity, Infinity, null, 1.5, 0, -0, 0.1, 0, -0, 0.1].map((f, id) =>
      ({ id, f, raw: Uint8Array.of(id, 255), big: 9007199254740993n + BigInt(id) })))
    for (const column of ['f', 'raw', 'big']) for (const sort of [column, '-' + column]) {
      const whole = (await hard.rows({ sort, limit: 100 })).rows.map(row => row.id), pages = []
      for (let after; after !== null;) {
        const page = await hard.rows({ sort, columns: ['id'], limit: 1, after })
        pages.push(...page.rows.map(row => row.id))
        after = page.next
      }
      same([whole.length, pages], [11, whole], `pages by ${sort}`)
    }
    const echo = db.actor('sdk.tlane:echo')
    same([await echo.call('add', 9007199254740993n), await db.sql('SELECT CAST(? AS BIGINT) AS n', [9007199254740993n]).first()],
      [9007199254740993n, { n: 9007199254740993n }], 'a large integer as an argument')
    await echo.close()
    const left = db.actor('sdk.tlane:echo')
    for await (const value of left.stream('count', 1_000_000)) { same(value, 0, 'the first value'); break }
    same(await left.call('add', 1), 1, 'values left early leave the actor usable')
    await left.close()
    const idle = Array.from({ length: (await db.resources()).execution_slots + 1 }, () => db.actor('sdk.tlane:echo'))
    for (const one of idle) same(await one.call('add', 1), 1, 'an idle handle makes room')
    for (const one of idle) await one.close()
  },
  async 'what is refused'({ db, sdk, connect }) {
    await fails(() => db.untag('absent'), sdk.NotFound, 'a tag that does not exist')
    await fails(() => db.table('sdk.tlane:result').trace(99), sdk.NotFound, 'a row that does not exist')
    const { secret } = await db.tokens.create('sdk editor', { allow: { edit: ['sdk.tlane:clips'] } }), clips = 'sdk.tlane:clips'
    same((await connect(secret).table(clips).append({ id: 90, text: 'edited', size: 1, sound: null })).rows, 1, 'a token that only edits')
    const { secret: viewer } = await db.tokens.create('sdk viewer', { preset: 'viewer' })
    await fails(() => connect(viewer).files.put(new Uint8Array(30_000_000)), sdk.PermissionDenied, 'a large upload that is not allowed')
    const [good, bad] = [db.table(clips).watch(), db.table('sdk.tlane:absent').watch()]
    const [seen, refused] = await Promise.allSettled([good.next(), bad.next()])
    same([seen.value?.value?.rows_added, refused.status], [3, 'rejected'], 'a refused watcher leaves the others')
    await good.return()
  },
  async 'a window over several projects'({ db, sdk, window }) {
    if (!window) return
    const server = sdk.server(window), [{ name }] = await server.projects(), { screen } = server
    // The token that the project takes opens it, also a narrow one, which lists no project.
    const { token, secret } = await db.tokens.create('sdk narrow', { allow: { read: ['sdk.tlane:result'] } })
    const narrow = sdk.server(window, { tokens: ['tl_wrong', secret] }).project(name)
    same(await narrow.permissions(), ['read'], 'the token of a project')
    await db.tokens.revoke(token.id)
    let found
    do { found = await server.search('clips') } while (found.pending)
    same([Array.isArray(found.results), found.failed], [true, []], 'a search')
    same([typeof await server.dependencies(), typeof await server.impact(name)], ['object', 'object'], 'who uses whom')
    // Only the run in a page has a Workbench tab.
    if ((await screen.tabs()).length) same(typeof await screen.state(), 'object', 'what a tab shows')
    else await fails(() => screen.state(), sdk.NotFound, 'no open tab')
  },
  async 'tokens'({ db, sdk, connect }) {
    const { token, secret } = await db.tokens.create('sdk reader', { allow: { read: ['sdk.tlane:result'] }, expires: '1h' })
    const reader = connect(secret)
    same((await reader.table('sdk.tlane:result').rows()).rows.length, 2, 'what it may read')
    await fails(() => reader.sql('SELECT * FROM "sdk.tlane:clips"').all(), sdk.PermissionDenied, 'another table')
    await fails(() => reader.run('sdk.tlane:result'), sdk.PermissionDenied, 'a run')
    same((await db.tokens.list()).some(one => one.id === token.id), true, 'tokens')
    await db.tokens.revoke(token.id)
    await fails(() => reader.schema(), sdk.PermissionDenied, 'a revoked token')
  },
}

/** Runs them in order, since later ones use what earlier ones made. Returns how many failed. */
export async function calls(context, report = console.log) {
  let failed = 0
  for (const [name, one] of Object.entries(cases)) {
    try { await one(context); report(`ok ${name}`) } catch (error) {
      failed++
      report(`FAILED ${name}: ${error.name}: ${error.message}\n${error.stack?.split('\n').filter(line => line.includes('calls.js')).join('\n')}`)
    }
  }
  return failed
}
