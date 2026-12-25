// The embedded Workbench's extension side without VS Code: request checks,
// the owner forwarder (round trip, media ranges, aborts, bounds, the `tl ui`
// grant), webview message handling, the CSP, command routing and the
// cursor/definition mapping. editors/tests/embedded.mjs runs the page itself.
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { once } from 'node:events'
import { mkdtemp, writeFile, chmod, readFile, rm } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { definitionAt } from '../vscode/media/definition.js'

const require = createRequire(import.meta.url)
const { check, owner } = require('../vscode/src/owner.js')
const { policy, receive, workbenches } = require('../vscode/src/workbench.js')

// ---- request checks: the webview names a route, never a URL or credential
const post = (url, body = '{}') => ({ url, method: 'POST', headers: { 'content-type': 'application/json' }, body })
assert.deepEqual(check(post('/v1/p/Sql')), { route: '/v1/p/Sql', project: 'p', stream: false, method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' })
assert.equal(check({ url: '/v1/p/File/0a1b', method: 'GET', headers: { Range: 'bytes=0-9' } }).headers.range, 'bytes=0-9')
assert.equal(check({ url: '/mode.json', method: 'GET' }).route, null)
assert.equal(check(post('/v1/p/Watch')).stream, true)
assert.equal(check(post('/v1/my%20team.v2/Sql')).project, 'my%20team.v2')
for (const bad of [post('/v1/p/../Sql'), post('/v1/../Sql'), post('/v1/%2e%2e/Sql'), post('/v1/./Sql'), post('/v1/p/Sql/extra'), post('/v1/p/Sql?x=1'), post('/v1/p/Sql#x'),
  post('http://evil/v1/p/Sql'), post('/projects'), post('/api/state'), post('/v1/p/ui/state'), post('/v1/p/sql'), { url: '/v1/p/Sql', method: 'GET' },
  { url: '/v1/p/File/x', method: 'POST' }, { url: '/v1/p/File/x', method: 'GET', body: 'x' }, { url: '/v1/p/File/../x', method: 'GET' },
  post('/v1/p/Sql', 'x'.repeat((1 << 20) + 1)), post('/v1/p/File/a.b')])
  assert.throws(() => check(bad), /route|method|body|exceeds/, JSON.stringify(bad).slice(0, 80))
const stripped = check({ ...post('/v1/team/Log'), headers: { Authorization: 'Bearer stolen', Cookie: 'x', Accept: 'application/json' } })
assert.deepEqual(stripped.headers, { accept: 'application/json' })

// ---- the forwarder against a stand-in owner grant
let concurrent = 0, peak = 0
let expectedAuth = 'Bearer secret'
const seen = []
const server = createServer(async (req, res) => {
  const chunks = []
  for await (const c of req) chunks.push(c)
  seen.push({ url: req.url, method: req.method, auth: req.headers.authorization, range: req.headers.range, body: Buffer.concat(chunks).toString() })
  if (req.url === '/mode.json') return res.writeHead(200, { 'content-type': 'application/json' }).end('{"branch":"main","hosted":false}')
  if (req.headers.authorization !== expectedAuth) return res.writeHead(403).end('denied')
  if (req.url.startsWith('/v1/team/File/')) {
    const [, a, b] = /bytes=(\d+)-(\d+)/.exec(req.headers.range)
    const bytes = Buffer.from(Array.from({ length: b - a + 1 }, (_, i) => (+a + i) % 256))
    return res.writeHead(206, { 'content-type': 'audio/wav', 'content-range': `bytes ${a}-${b}/4096`, 'set-cookie': 'x=1' }).end(bytes)
  }
  if (req.url === '/v1/team/Slow') {
    concurrent++; peak = Math.max(peak, concurrent)
    await new Promise(r => setTimeout(r, 40))
    concurrent--
  }
  // Integers beyond 2^53 must reach the page as the owner wrote them.
  res.writeHead(200, { 'content-type': 'application/json' }).end('{"rows":[[9007199254740993]]}')
})
server.listen(0, '127.0.0.1')
await once(server, 'listening')
const origin = `http://127.0.0.1:${server.address().port}`
const hosted = owner({ origin, token: 'secret', prefix: '/v1/team/ui/' })
const state = await hosted.forward(post('/v1/team/Log', '{"branch":"main"}'))
assert.equal(state.status, 200)
assert.equal(Buffer.from(state.body).toString(), '{"rows":[[9007199254740993]]}')
assert.deepEqual(seen.at(-1), { url: '/v1/team/Log', method: 'POST', auth: 'Bearer secret', range: undefined, body: '{"branch":"main"}' })
const mode = await hosted.forward({ url: '/mode.json', method: 'GET' })
assert.equal(seen.at(-1).auth, undefined, 'public routes carry no credential')
assert.match(Buffer.from(mode.body).toString(), /"branch":"main"/)
const range = await hosted.forward({ url: '/v1/team/File/0a1b', method: 'GET', headers: { range: 'bytes=100-163' } })
assert.equal(range.status, 206)
assert.deepEqual(range.headers, { 'content-type': 'audio/wav', 'content-range': 'bytes 100-163/4096' })
assert.deepEqual([...range.body.slice(0, 3)], [100, 101, 102])
// Requests are bounded below the owner's 16 connections and all complete.
await Promise.all(Array.from({ length: 30 }, () => hosted.forward(post('/v1/team/Slow'))))
assert.equal(peak, 8)
const aborted = new AbortController()
const pendingSlow = hosted.forward(post('/v1/team/Slow'), aborted.signal)
aborted.abort()
await assert.rejects(pendingSlow, { name: 'AbortError' })
const prefixed = owner({ origin, token: 'secret', prefix: '/v1/team/ui/' })
await prefixed.forward(post('/v1/team/Sql'))
assert.equal(seen.at(-1).url, '/v1/team/Sql')
const before = seen.length
await assert.rejects(prefixed.forward(post('/v1/other/Sql')), /project/)
assert.equal(seen.length, before, 'the token never leaves for another project')
assert.equal(await prefixed.address('?branch=main&view=views%2Fa.html'), origin + '/?branch=main&view=views%2Fa.html&project=team')
hosted.close()
await assert.rejects(hosted.forward(post('/v1/team/Log')), /closed/)

// ---- the local grant: `tl [--store S] [--branch B] ui --port 0 --json` in the checkout
const dir = await mkdtemp(join(tmpdir(), 'tensorlane-webview-'))
try {
  const fake = join(dir, 'tl')
  await writeFile(fake, `#!/bin/sh\necho "$PWD $*" > "${dir}/args"\necho '{"url":"${origin}/"}'\nexec sleep 30\n`)
  await chmod(fake, 0o755)
  expectedAuth = undefined
  const local = owner({ binary: fake, cwd: dir, args: ['--store', '/s', '--branch', 'b'] })
  assert.equal((await local.forward(post('/v1/team/Log'))).status, 200)
  assert.equal(seen.at(-1).auth, undefined)
  assert.equal((await readFile(join(dir, 'args'), 'utf8')).trim(), `${dir} --store /s --branch b ui --port 0 --json`)
  local.close()
  const refused = join(dir, 'refused')
  await writeFile(refused, '#!/bin/sh\necho \'{"code":"Definition","error":"the store owner runs another build"}\'\nexit 1\n')
  await chmod(refused, 0o755)
  await assert.rejects(owner({ binary: refused, cwd: dir, args: [] }).forward(post('/v1/team/Log')), /runs another build/)
  const broken = join(dir, 'broken')
  await writeFile(broken, '#!/bin/sh\necho "no owner for this store" >&2\nexit 3\n')
  await chmod(broken, 0o755)
  await assert.rejects(owner({ binary: broken, cwd: dir, args: [] }).forward(post('/v1/team/Log')), /no owner for this store/)
  // A tl from before `tl ui`, and one that still printed a token, both say what to do.
  for (const [name, script] of [['none', `echo "error: unrecognized subcommand 'ui'" >&2\nexit 2`],
    ['token', `echo '{"url":"${origin}/#token=abc"}'\nexec sleep 30`]]) {
    const old = join(dir, name)
    await writeFile(old, '#!/bin/sh\n' + script + '\n')
    await chmod(old, 0o755)
    await assert.rejects(owner({ binary: old, cwd: dir, args: [] }).forward(post('/v1/team/Log')), /older than this extension.*tensorlane\.executable/)
  }
} finally { await rm(dir, { recursive: true, force: true }) }
server.close()

// ---- webview messages: fetch round trip, abort by id, editor requests
{
  const sent = [], opened = [], inflight = new Map()
  let release
  const forward = (m, signal) => m.url === '/v1/team/Hang'
    ? new Promise((_, reject) => { release = reject; signal.addEventListener('abort', () => reject(signal.reason)) })
    : Promise.resolve({ status: 200, headers: {}, body: new Uint8Array([1, 2]) })
  const ctx = { forward, inflight, send: m => sent.push(m), editor: { open: (...a) => opened.push(['open', ...a]) } }
  await receive({ type: 'fetch', id: 1, url: '/v1/team/Log', method: 'POST' }, ctx)
  assert.deepEqual(sent.shift(), { type: 'response', id: 1, status: 200, headers: {}, body: new Uint8Array([1, 2]) })
  const hanging = receive({ type: 'fetch', id: 2, url: '/v1/team/Hang', method: 'POST' }, ctx)
  await receive({ type: 'fetch', id: 2, url: '/v1/team/Log', method: 'POST' }, ctx)  // a reused id is ignored
  await receive({ type: 'abort', id: 2 }, ctx)
  await hanging
  assert.deepEqual(sent, [], 'an aborted request is not answered')
  assert.equal(inflight.size, 0)
  await receive({ type: 'fetch', id: 3, url: '/v1/team/Fail', method: 'POST' }, { ...ctx, forward: () => Promise.reject(Error('owner gone')) })
  assert.deepEqual(sent.shift(), { type: 'response', id: 3, error: 'owner gone' })
  await receive({ type: 'open', path: 'data.tlane', line: 4 }, ctx)
  assert.deepEqual(opened.map(o => o.slice(0, 2)), [['open', 'data.tlane']])
  await receive({ type: 'view', query: '?view=a' }, { ...ctx, editor: { view: q => opened.push(['view', q]) } })
  assert.deepEqual(opened.at(-1), ['view', '?view=a'])
  void release
  // Events reach the page as they come, and stop with the request.
  await receive({ type: 'fetch', id: 4, url: '/v1/team/Watch', method: 'POST' }, { ...ctx,
    forward: async () => ({ status: 200, headers: {}, stream: (async function* () { yield 'a'; yield 'b' })() }) })
  assert.deepEqual(sent.splice(0), [{ type: 'response', id: 4, status: 200, headers: {}, streaming: true },
    { type: 'chunk', id: 4, body: 'a' }, { type: 'chunk', id: 4, body: 'b' }, { type: 'end', id: 4 }])
}

// ---- CSP: packaged scripts only, no eval, workers from blobs, no network
const csp = Object.fromEntries(policy('https://res.example').split('; ').map(d => { const [k, ...v] = d.split(' '); return [k, v] }))
assert.deepEqual(csp['default-src'], ["'none'"])
assert.deepEqual(csp['script-src'], ['https://res.example', "'wasm-unsafe-eval'", 'blob:'])
assert.deepEqual(csp['worker-src'], ['blob:'])
assert.deepEqual(csp['connect-src'], ['https://res.example'])
assert(!policy('x').includes("'unsafe-eval'") && !/script-src[^;]*'unsafe-inline'/.test(policy('x')))

// ---- command routing and the webview's options, with a stand-in VS Code
{
  const panels = []
  const event = () => ({ dispose() {} })
  const v = {
    Uri: { joinPath: (base, ...parts) => ({ fsPath: join(base.fsPath, ...parts), toString() { return this.fsPath } }) },
    ViewColumn: { Beside: -2 }, TextEditorSelectionChangeKind: { Keyboard: 1, Mouse: 2 },
    workspace: { isTrusted: true, onDidSaveTextDocument: event },
    window: {
      onDidChangeTextEditorSelection: event, setStatusBarMessage() {},
      createWebviewPanel(type, title, column, options) {
        const panel = { type, title, column, options, posted: [], visible: true, revealed: 0,
          webview: { cspSource: 'res:', asWebviewUri: u => u.fsPath, onDidReceiveMessage: event,
            postMessage: m => { panel.posted.push(m); return Promise.resolve(true) } },
          reveal() { panel.revealed++ }, onDidDispose(fn) { panel.dispose = fn } }
        panels.push(panel)
        return panel
      },
    },
  }
  const extensionUri = { fsPath: new URL('../vscode/', import.meta.url).pathname }
  const project = { name: 'demo', root: { fsPath: '/work/demo' }, store: undefined, branch: 'main', onChange: event,
    dirty: () => false, reader: { status: async id => id === 'r1' ? { progress: { state: { Succeeded: 'c1' } } } : { progress: { state: 'Failed' } } },
    ide: { bindingName: k => k.split(':').pop() } }
  const wb = workbenches(v, { extensionUri }, project, '/bin/tl', e => { throw e })
  const navigation = () => JSON.parse(panels[0].webview.html.match(/data-navigation="([^"]*)"/)[1].replace(/&#(\d+);/g, (_, c) => String.fromCharCode(c)))
  wb.graph('t.tlane:a', 'n7')
  assert.equal(panels.length, 1)
  const { localResourceRoots, ...options } = panels[0].options
  assert.deepEqual(options, { enableScripts: true, retainContextWhenHidden: true })
  assert.deepEqual(localResourceRoots.map(u => u.fsPath), [join(extensionUri.fsPath, 'media')], 'only the packaged media')
  assert.deepEqual(navigation(), { tab: 'lineage', table: 't.tlane:a', node: 'n7' })
  assert.match(panels[0].webview.html, /<meta http-equiv="Content-Security-Policy" content="default-src 'none'/)
  assert(!/<script(?![^>]*src=)/.test(panels[0].webview.html), 'no inline scripts')
  const routed = []
  for (const run of [() => wb.plan('t.tlane:a.x'), () => wb.inspect('t.tlane:a'), () => wb.inspect(undefined, 'c9'),
    () => wb.failures(), () => wb.execution('r1'), () => wb.execution('r2')]) {
    await run()
    routed.push(JSON.parse(JSON.stringify(panels[0].posted.at(-1).navigation)))  // as postMessage delivers it
  }
  assert.equal(panels.length, 1, 'commands reuse the project Workbench')
  assert.deepEqual(routed, [
    { plan: true, tab: 'lineage', table: 't.tlane:a.x' }, { tab: 'data', table: 't.tlane:a' },
    { tab: 'lineage', commit: 'c9' }, { view: 'history' },
    { commit: 'c1', tab: 'lineage' }, { view: 'history' }])
  panels[0].dispose()
  wb.graph(v.Uri.joinPath(extensionUri, 'data.tlane'), { groupId: 0 })
  assert.equal(panels.length, 2, 'a closed Workbench reopens')
  assert.match(panels[1].webview.html, /data-navigation="\{&#34;tab&#34;:&#34;lineage&#34;\}"/, 'a title button names no table')
  await assert.rejects(Promise.resolve().then(() => workbenches({ ...v, workspace: { ...v.workspace, isTrusted: false } },
    { extensionUri }, project, '/bin/tl', () => {}).show()), /Trust/)
}

// ---- cursor and selection mapping
{
  const r = (a, b, c, d) => ({ start: { line: a, character: b }, end: { line: c, character: d } })
  const data = {
    tables: [{ name: 'p.tlane:clips', file: 'p.tlane', range: r(2, 0, 9, 1), row: { node: 'n1' } },
      { name: 'p.tlane:inner', file: 'p.tlane', range: r(4, 2, 5, 3), row: { node: 'n2' } }],
    nodes: [{ id: 'n3', path: 'p.tlane', range: r(12, 0, 12, 40) }],
  }
  assert.deepEqual(definitionAt(data, 'p.tlane', 4, 5), { table: 'p.tlane:inner', node: 'n2' })
  assert.deepEqual(definitionAt(data, 'p.tlane', 3, 0), { table: 'p.tlane:clips', node: 'n1' })
  assert.deepEqual(definitionAt(data, 'p.tlane', 12, 7), { node: 'n3' })
  assert.equal(definitionAt(data, 'other.tlane', 4, 5), null)
  assert.equal(definitionAt(data, 'p.tlane', 20, 0), null)
}
console.log('Webview transport, media ranges, grant, CSP, command routing and editor selection passed')
