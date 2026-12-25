// The embedded Workbench reaches a project's owner exactly as `tl ui` does.
// The extension host runs `tl ui --port 0 --json` in the checkout. That
// process attaches to the store's live owner over its local socket, or
// becomes the owner, and holds a loopback Workbench grant while it runs.
// The origin and any hosted credentials stay in this process. The webview sends
// fetch-shaped requests and receives the owner's raw answer, so large
// integers and media bytes arrive untouched. A hosted connection (Connect
// Workbench) forwards the same way to its HTTPS origin and project prefix.
const { spawn } = require('node:child_process')
const { createInterface } = require('node:readline')

// An operation of the shared API (docs/sdk.md) on this project.
const OPERATION = /^\/v1\/(?!(?:\.|%2[eE]){1,2}\/)([\w.%-]{1,384})\/([A-Z][A-Za-z]{1,40})$/
// A link to one stored file, which the owner made for this page.
const FILE = /^\/v1\/(?!(?:\.|%2[eE]){1,2}\/)([\w.%-]{1,384})\/File\/[A-Za-z0-9_-]{1,128}$/
// Follow live: events for as long as the page listens, passed on as they come.
const STREAM = 'Watch'
// Request headers the owner's routes read. The credential is added here.
const SENT = ['content-type', 'range', 'accept', 'idempotency-key']
// Answer headers the Workbench reads. The body arrives whole, so no length.
const ANSWERED = ['content-type', 'content-range', 'accept-ranges', 'tl-upload']
// The owner reads at most 1 MiB per request. The answer bound is the server's (forward.rs).
const BODY = 1 << 20, ANSWER = 64 << 20
// The owner serves 16 connections. Leave room for `tl` commands and hovers.
const PARALLEL = 8, QUEUED = 256

/** Validate one webview request. Returns `{route, method, headers, body}` or throws. */
function check(request) {
  const { url, method, headers = {}, body = null } = request || {}
  if (url === '/mode.json' && method === 'GET') return { route: null, method, headers: {}, body: null }
  const file = typeof url === 'string' && FILE.exec(url)
  const [route, project, name] = file || typeof url === 'string' && OPERATION.exec(url) || []
  const read = Boolean(file)
  if (!route) throw Error('Unknown Workbench route')
  if (method !== (read ? 'GET' : 'POST')) throw Error('Unexpected method for ' + (name ?? 'a file'))
  if (body !== null && (typeof body !== 'string' || read)) throw Error('Unexpected request body')
  if (body !== null && Buffer.byteLength(body) > BODY) throw Error('Request exceeds 1 MiB')
  const sent = {}
  for (const [name, value] of Object.entries(headers))
    if (SENT.includes(name.toLowerCase()) && typeof value === 'string') sent[name.toLowerCase()] = value
  return { route, project, stream: name === STREAM, method, headers: sent, body }
}

/** The configured `tl` predates `tl ui`, or its unauthenticated loopback address. */
const outdated = binary => Error(`${binary} is older than this extension. Update tl, or set tensorlane.executable to a current one.`)

/** Start `tl ui` and read its loopback address. */
function launch(binary, cwd, args, closed) {
  return new Promise((resolve, reject) => {
    const child = spawn(binary, [...args, 'ui', '--port', '0', '--json'], { cwd, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] })
    let error = ''
    child.stderr.on('data', data => { error = (error + data).slice(-2000) })
    const timer = setTimeout(() => {
      child.kill()
      reject(Error('tl ui did not print its Workbench address within 30 seconds'))
    }, 30000)
    createInterface({ input: child.stdout }).once('line', line => {
      clearTimeout(timer)
      try {
        const printed = JSON.parse(line)
        // `tl --json` reports a failure (busy owner of another build, no store) as {error}.
        if (typeof printed.error === 'string') throw Error(printed.error)
        const url = new URL(printed.url)
        if (url.protocol !== 'http:' || url.hostname !== '127.0.0.1' || url.href !== url.origin + '/')
          throw outdated(binary)
        resolve({ origin: url.origin, prefix: '/api/', child })
      } catch (e) {
        child.kill()
        reject(e)
      }
    })
    child.on('error', e => { clearTimeout(timer); reject(e) })
    child.on('close', () => {
      clearTimeout(timer)
      closed(child)
      reject(/unrecognized subcommand 'ui'/.test(error) ? outdated(binary) : Error(error.trim() || 'tl ui exited before serving the Workbench'))
    })
  })
}

/** Read at most ANSWER bytes of `response`. */
async function collect(response) {
  const parts = []
  let size = 0
  for await (const part of response.body || []) {
    size += part.length
    if (size > ANSWER) throw Error("The store owner's answer exceeds the Workbench limit")
    parts.push(part)
  }
  const body = new Uint8Array(size)
  let at = 0
  for (const part of parts) { body.set(part, at); at += part.length }
  return body
}

/**
 * A forwarder for one project. `source` is `{binary, cwd, args}` for a
 * local checkout, or `{origin, token, prefix}` for a hosted connection.
 */
exports.owner = function (source) {
  let grant, closed = false, active = 0
  const waiting = []
  function open() {
    if (closed) return Promise.reject(Error('Workbench closed'))
    if (source.origin) return Promise.resolve(source)
    grant ??= launch(source.binary, source.cwd, source.args, child => {
      // A lost grant (owner exit, CLI upgrade) is replaced on the next request.
      grant?.then(g => { if (g.child === child) grant = undefined }, () => { grant = undefined })
    }).catch(e => { grant = undefined; throw e })
    return grant
  }
  async function slot(work) {
    if (active >= PARALLEL) {
      if (waiting.length >= QUEUED) throw Error('Too many pending Workbench requests')
      await new Promise(resolve => waiting.push(resolve))
    }
    active++
    try { return await work() } finally { active--; waiting.shift()?.() }
  }
  async function send({ route, project, method, headers, body }, signal) {
    const g = await open()
    // A hosted token may reach other projects. This page belongs to one.
    if (project && g.token && !g.prefix.startsWith(`/v1/${project}/`)) throw Error('Unknown Workbench project')
    const url = g.origin + (route ?? '/mode.json')
    const auth = route === null || !g.token ? {} : { authorization: 'Bearer ' + g.token }
    return fetch(url, { method, headers: { ...headers, ...auth }, body, signal, redirect: 'error' })
  }
  /** Forward one webview request; resolves to `{status, headers, body}`, or `stream` instead of `body` for events. */
  async function forward(request, signal) {
    const checked = check(request)
    // Events last: they must not hold a slot other requests wait for.
    return (checked.stream ? work => work() : slot)(async () => {
      let response
      try {
        response = await send(checked, signal)
      } catch (e) {
        // Nothing reached the owner when the grant's listener is gone, so
        // a fresh grant may take the request. Never replay a sent request.
        if (signal?.aborted || source.origin || e.cause?.code !== 'ECONNREFUSED') throw e
        grant = undefined
        response = await send(checked, signal)
      }
      const headers = {}
      for (const name of ANSWERED) if (response.headers.has(name)) headers[name] = response.headers.get(name)
      if (checked.stream && response.ok) return { status: response.status, headers, stream: response.body }
      return { status: response.status, headers, body: await collect(response) }
    })
  }
  /** The browser address of a page `query` names, such as a view. */
  async function address(query) {
    const g = await open()
    const url = new URL('/', g.origin)
    url.search = query
    const project = /^\/v1\/([^/]+)\/ui\/$/.exec(g.prefix)?.[1]
    if (project) url.searchParams.set('project', decodeURIComponent(project))
    return url.href
  }
  function close() {
    closed = true
    grant?.then(g => g.child?.kill(), () => {})
    grant = undefined
  }
  return { forward, address, close }
}
exports.check = check
