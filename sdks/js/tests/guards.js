// What the client and the page around a view refuse to send. Run: node --test sdks/js/tests/guards.js
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import * as sdk from '../index.js'
import { admit } from '../../../ui/workbench/views/custom/access.js'

const page = { project: 'demo', historical: false, origin: 'https://tl.test' }
const denied = (path, method = 'POST', more = {}) => {
  const answer = admit({ path, method, ...more }, page)
  assert.equal(answer.route, undefined, path)
  return answer.denied
}

test('a view reaches only its own project, by the path that is fetched', () => {
  assert.deepEqual(admit({ path: '/v1/demo/Sql', method: 'POST' }, page), { route: '/v1/demo/Sql' })
  assert.deepEqual(admit({ path: '/v1/x/../demo/Sql', method: 'POST' }, page), { route: '/v1/demo/Sql' })
  assert.deepEqual(admit({ path: '/v1/demo/File/a-B_1', method: 'GET' }, page), { route: '/v1/demo/File/a-B_1' })
  for (const path of [
    '/v1/demo/../other/Sql', '/v1/demo/%2e%2e/other/Sql', '/v1/demo/.%2E/other/Sql', '/v1/demo\\..\\other/Sql', '/v1/demo/\t../other/Sql',
    'https://evil.test/v1/demo/Sql', '//evil.test/v1/demo/Sql', '\\\\evil.test/v1/demo/Sql', 'http://tl.test/v1/demo/Sql', 'blob:https://tl.test/v1/demo/Sql',
    '/v1/demo/Sql?x=1', '/v1/demo/Sql#x', '/v1/demo/Sql?', '/v1/demo/Sql#', '/v1/demo/Sql?#', '/v1/demo/Sql/../../../screen/ask', 'https://', undefined, null, ['/v1/demo/Sql'],
  ]) assert.equal(denied(path), 'a view reaches only its own project', String(path))
  // Two names for one place: what is checked is what is sent.
  for (const path of ['/v1/demo/File/..', '/v1/demo/File/%2e%2e/Tokens', '/v1/demo/Sql/../Secrets']) assert(denied(path))
  assert(denied('/v1/demo/File/../../other/File/t', 'GET'))
})

test('a file link needs its ticket', () => {
  for (const path of ['/v1/demo/File', '/v1/demo/File/', '/v1/demo/File/a%2Fb']) assert.equal(denied(path, 'GET'), 'unknown file link')
  assert.equal(denied('/v1/demo/File/t'), 'unknown file link')
})

test('a view may use only some operations', () => {
  assert.equal(denied('/v1/demo/Secrets'), 'a view may not use Secrets')
  assert.equal(denied('/v1/demo/Watch', 'POST', { body: '[{"Health":{}}]' }), 'a view watches only runs and tables')
  assert.equal(admit({ path: '/v1/demo/Edit', method: 'POST' }, { ...page, historical: true }).denied, 'an older version is read-only')
})

test('the page fetches the admitted path and not the one it was given', () => {
  const bridge = readFileSync(new URL('../../../ui/workbench/views/custom/bridge.js', import.meta.url), 'utf8')
  assert.match(bridge, /fetch\(route,/)
  assert.doesNotMatch(bridge, /fetch\(path/)
})

test('a token never crosses a network in plain text', async () => {
  const fetched = globalThis.fetch, asked = []
  const answer = '{"Permissions":["read"],"projects":[],"tabs":[]}\n"Done"\n'
  globalThis.fetch = async (url, { headers }) => { asked.push([url, headers.Authorization]); return new Response(url.includes('/screen/') ? '{"tabs":[]}' : answer) }
  try {
    const refused = { name: 'DefinitionError', message: /plain http/ }
    for (const host of ['example.com', 'localhost.example.com', 'localhost@example.com', '127.0.0.1.example.com']) {
      await assert.rejects(sdk.connect(`http://${host}/demo`, { token: 't' }).permissions(), refused)
      await assert.rejects(sdk.server(`http://${host}`, { token: 't' }).projects(), refused)
      await assert.rejects(sdk.server(`http://${host}`, { token: 't' }).project('demo').permissions(), refused)
      await assert.rejects(sdk.server(`http://${host}`, { token: 't' }).screen.tabs(), refused)
    }
    process.env.TL_TOKEN = 'secret'
    await assert.rejects(sdk.connect('http://example.com/demo').permissions(), refused)
    assert.deepEqual(asked, [])
    await sdk.anonymous('http://example.com').projects()
    for (const address of ['https://example.com', 'http://localhost:1', 'http://127.0.0.1:1', 'http://[::1]:1']) await sdk.connect(`${address}/demo`).permissions()
    assert.deepEqual(asked.map(([, token]) => token), [undefined, ...Array(4).fill('Bearer secret')])
  } finally { globalThis.fetch = fetched; delete process.env.TL_TOKEN }
})

test('a lifetime is a whole number with its unit', async () => {
  const db = sdk.connect('http://127.0.0.1:1/demo'), sent = []
  db.one = async (...given) => { sent.push(given) }
  for (const expires of ['-30d', '30.5d', '30foo_d', '30', 'd', ' 30d', '30d\n', 30, '', false, 0, ['30d']]) assert.throws(() => db.tokens.create('t', { expires }), TypeError, String(expires))
  for (const expires of ['0d', '9007199254740991s', '999999999999999d', `${'9'.repeat(400)}s`]) assert.throws(() => db.tokens.create('t', { expires }), RangeError, expires)
  assert.deepEqual(sent, [])
  await db.tokens.create('t', { expires: '30d' })
  for (const expires of [undefined, null]) await db.tokens.create('t', { expires })
  assert(sent.slice(1).every(([, , { Create }]) => !('expires_at_s' in Create.access)))
  assert(Math.abs(sent[0][2].Create.access.expires_at_s - Date.now() / 1000 - 30 * 86400) < 5)
})

test('input that is no longer wanted is not sent', { timeout: 5000 }, async () => {
  const sent = []
  const all = async (_, body) => {
    sent.push(JSON.parse(body))
    await new Promise(done => setTimeout(done, 20))
    return [{ Fed: false }]
  }
  await new sdk.Actor({ wire: { all } }, 'a.tlane:echo').feed('f', (async function* () { yield 1; yield 2; yield 3 })())
  assert.deepEqual(sent, [{ feed: 'f', values: [1], end: false }])
})

test('a request that cannot be made is answered and forgotten', async () => {
  const source = readFileSync(new URL('../../../ui/workbench/views/custom/bridge.js', import.meta.url), 'utf8')
  const load = new Function('sessionToken', 'projectName', 'admit', 'location', 'Map', `${source.replace(/^import .*$/gm, '').replace('export ', '')}\nreturn bridge`)
  const running = new Map(), said = []
  const bridge = load(() => 't', () => 'demo', admit, { origin: page.origin }, function () { return running })
  const { fetch } = bridge(message => said.push(message), false)
  for (const [id, headers] of [[1, null], [2, { Accept: 'a\nb' }]]) await fetch({ id, path: '/v1/demo/Sql', method: 'POST', headers })
  assert.deepEqual(said.map(({ id, error }) => [id, typeof error]), [[1, 'string'], [2, 'string']])
  assert.equal(running.size, 0)
})

test('closing an actor takes a turn', { timeout: 5000 }, async () => {
  const log = [], pause = () => new Promise(done => setTimeout(done, 10))
  const stream = async function* (operation, body) {
    const what = operation === 'OpenActor' ? 'open' : body.includes('"Close"') ? 'close' : 'call'
    log.push(what)
    await pause()
    log.push(`${what} ended`)
    if (what === 'open') yield { Actor: { methods: {} } }
    if (what === 'call') yield { Returned: 1 }
    if (what !== 'close') yield { Continue: 'c' }
  }
  const actor = new sdk.Actor({ at: 'dev', wire: { stream, text: async body => JSON.stringify(body) } }, 'a.tlane:echo')
  const call = ['open', 'open ended', 'call', 'call ended'], close = ['close', 'close ended']
  assert.deepEqual(await Promise.all([actor.call('add'), actor.close(), actor.close(), actor.call('add')]), [1, undefined, undefined, 1])
  assert.deepEqual(log, [...call, ...close, ...call])
})

test('a project opens after a failure that passed', async () => {
  const server = sdk.server('http://127.0.0.1:1', { tokens: ['a', 'b'] })
  let asked = 0
  server.opens = async () => { if (!asked++) throw new sdk.ConnectionLost('gone'); return 'b' }
  const { wire } = server.project('demo')
  await assert.rejects(wire.where(), sdk.ConnectionLost)
  assert.equal((await wire.where()).token, 'b')
  assert.equal((await wire.where()).token, 'b')
  assert.equal(asked, 2)
})

test('what the types name can be imported', () => {
  for (const name of ['Run', 'Wire', 'FileRef', 'ActorError']) assert.equal(typeof sdk[name], 'function', name)
})

test('upload grants that do not cover the rows are rejected', async () => {
  const db = sdk.connect('http://127.0.0.1:1/demo', { token: 't', branch: 'dev' })
  db.wire.direct = true
  for (const lengths of [[10], [3, 6], [-1, 9], [3, 4], []]) {
    db.wire.all = async () => [{ Grants: lengths.map(len => ({ len, url: 'https://storage.test/x', headers: {} })) }, { Continue: 's' }]
    await assert.rejects(() => db.table('a.tlane:x').append({ a: 1 }), /upload grant/)
  }
})
