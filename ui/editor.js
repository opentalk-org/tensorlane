// Portable client for trusted IDE hosts, over the SDK. Webviews only receive the graph projection.
import { NotFound, Project, TensorlaneError, Wire } from '../sdks/js/index.js'
import { quote } from './ide/plan.js'
import { annotate, joined } from './workbench/program.js'

const HISTORY = 20, FRESH_MS = 5000, REFRESH_MS = 4000, PREVIEW_MS = 750, PREVIEW_BYTES = 64 << 10
/** What one answer about a version may hold. A part of its tables would mark the rest as not stored. */
const METADATA_ROWS = 100_000, METADATA_BYTES = 64 << 20

/** `fetch` that ends with `signal`, never follows a redirect with the token and reads at most `limit` bytes. */
const bounded = (signal, limit = METADATA_BYTES) => async (url, init) => {
  const answer = await fetch(url, { ...init, redirect: 'error', signal: init?.signal ? AbortSignal.any([signal, init.signal]) : signal })
  if (!answer.ok || !answer.body) return answer
  let size = 0
  return new Response(answer.body.pipeThrough(new TransformStream({ transform(chunk, out) {
    size += chunk.length
    if (size > limit) out.error(new TensorlaneError('Open the inspector for large values or reduce the projection'))
    else out.enqueue(chunk)
  } })), answer)
}

/** Every row of `found`, or an error when there are more than fit. */
async function whole(found) {
  const rows = []
  for await (const batch of found.batches()) {
    if (rows.length + batch.length > METADATA_ROWS) throw new TensorlaneError(`This version lists more than ${METADATA_ROWS} tables, which the editor cannot hold`)
    for (const row of batch) rows.push(row)
  }
  return rows
}

/** The code and stored tables of one version: what `verified` compares an editor's text with. */
async function versionOf(db, commit) {
  const ask = requests => db.code.editor(requests, { at: commit })
  const result = ({ result, error }) => { if (error) throw Error(error); return result }
  const paths = (await db.code.files({ at: commit })).filter(path => path.endsWith('.tlane'))
  const [answers, rows] = await Promise.all([
    ask(paths.flatMap(path => [{ path, method: 'tensorlane/source', params: { path } }, { path, method: 'tensorlane/graph', params: {} }])),
    whole(db.inspect('SELECT name, node, port, rows FROM tables', { commit }))])
  const files = paths.map((path, i) => ({ path, text: result(answers[2 * i]) }))
  const { tables, nodes } = joined(paths, paths.map((_, i) => answers[2 * i + 1]))
  annotate(tables, nodes, rows)
  return { files, tables, nodes }
}

/** A client of the Workbench at `url`. Without `project` it is the only one that is served there. */
export function workbench(url, token, project = '') {
  const origin = new URL(url)
  const local = ['127.0.0.1', 'localhost', '[::1]'].includes(origin.hostname)
  if (origin.protocol !== 'https:' && !(origin.protocol === 'http:' && local))
    throw Error('Use HTTPS or a loopback Workbench URL')
  if (origin.username || origin.password || origin.search || origin.hash ||
      origin.pathname !== '/' || ['.', '..'].includes(project))
    throw Error('Supply the server origin alone and enter the token separately')
  let current, pinned, loading, viewing, checking, version, deadline = 0, checkedAt
  let place = project ? { project } : null
  const open = (signal, limit) => new Project(new Wire(() => ({ url: origin.origin, project: place.project, token: token || null, fetch: bounded(signal, limit) })))
  const fresh = () => performance.now() < deadline && Math.abs(Date.now() - checkedAt) < FRESH_MS
  const snapshot = () => !pinned && fresh() ? current : undefined
  const samples = new Map()
  function cancel() {
    deadline = 0
    loading?.abort()
    viewing?.abort()
    samples.clear()
  }
  /** The project and branch that the server opens for who names none. */
  async function locate(signal) {
    const answer = await bounded(signal)(origin.origin + '/mode.json')
    if (!answer.ok) throw Error(`No Workbench at ${origin.origin}: HTTP ${answer.status}`)
    const mode = await answer.json()
    if (!project && !mode.project) throw Error('This server has several projects. Name one')
    place = { project: project || mode.project, branch: mode.branch }
  }
  async function read(branch, commit, signal) {
    if (!place || (!branch && !place.branch)) await locate(signal)
    branch ||= place.branch
    const db = open(signal).on(branch), none = fallback => error => { if (error instanceof NotFound) return fallback; throw error }
    const [history, [picked], branches, run] = await Promise.all([
      db.log({ limit: HISTORY }).catch(none([])), commit ? db.log({ at: commit, limit: 1 }) : [], db.branches(),
      db.runs.latest().then(({ info }) => ({ id: info.run, status: info.state }), none(null))])
    if (commit && picked?.commit !== commit) throw Error('Invalid Workbench state')
    const head = history[0]?.commit ?? null, shown = commit ?? head
    // A version never changes, so only a new one is read.
    if (version?.commit !== shown) version = { commit: shown, ...shown ? await versionOf(db, shown) : { files: [], tables: [], nodes: [] } }
    return { ...version, branch, head, branches: branches.map(({ name }) => name), jobs: run ? [run] : [],
      history: history.map(entry => ({ id: entry.commit, message: entry.run_message })) }
  }
  async function refresh(branch, commit) {
    cancel()
    const request = loading = new AbortController()
    const started = performance.now(), wall = Date.now()
    const timeout = setTimeout(() => request.abort(), REFRESH_MS)
    try {
      const state = await read(branch, commit, request.signal)
      if (request.signal.aborted) return
      checkedAt = wall
      deadline = started + FRESH_MS
      pinned = Boolean(commit)
      current = state
      return state
    } finally {
      clearTimeout(timeout)
      if (loading === request) loading = undefined
    }
  }
  function link(table) {
    const target = new URL(origin), { branch, commit } = current ?? {}
    for (const [name, value] of Object.entries({ project: place?.project, branch, commit, table }))
      if (value) target.searchParams.set(name, value)
    return target.href
  }
  // Refreshes are shared by all hover targets. Never use an expired value
  // as a fallback after an offline or failed validation.
  async function live() {
    if (pinned || !current || current.commit !== current.head) return
    if (fresh()) return current
    if (checking) return checking
    if (loading) return
    checking = refresh(current.branch).finally(() => { checking = undefined })
    return checking
  }
  async function preview(target, source, signal) {
    const state = snapshot()
    if (!verified(state, target, source)) return
    const table = target.key
    signal?.throwIfAborted()
    if (samples.has(table)) return select(samples.get(table), target.column)
    viewing?.abort()
    const request = viewing = new AbortController()
    const abort = () => request.abort()
    signal?.addEventListener('abort', abort, { once: true })
    const timer = setTimeout(abort, PREVIEW_MS)
    try {
      const found = open(request.signal, PREVIEW_BYTES).on(state.branch)
        .inspect(`SELECT * FROM ${quote(table)} ORDER BY _pos LIMIT 3`, { commit: state.commit, live: true, block: 0 })
      const rows = await found.all()
      request.signal.throwIfAborted()
      if (snapshot() !== state || found.snapshot?.commit !== state.commit) return
      // Only retain the bounded page. Choose columns on each hover, including
      // columns outside the first six, without another network request.
      if (samples.size >= 16) samples.delete(samples.keys().next().value)
      const page = { columns: found.columns.map(column => column.name), rows }
      samples.set(table, page)
      return select(page, target.column)
    } finally {
      clearTimeout(timer)
      signal?.removeEventListener('abort', abort)
      if (viewing === request) viewing = undefined
    }
  }
  /** Run the code of the shown head again: `keep` keeps what an operation stored, `slice` recomputes that many first rows. */
  async function run(node, target, action, slice) {
    const state = current
    if (pinned || !state?.commit || !state.nodes.includes(node) || !node.tables.includes(target))
      throw Error('Refresh the active target')
    const reason = actionBlocker(node, action, state.head !== state.commit)
    if (reason) throw Error(reason)
    if (action === 'slice' && !(Number.isSafeInteger(slice) && slice > 0)) throw Error('Invalid slice')
    const cache = action === 'slice' ? `REFRESH ${target} WHERE _pos < ${slice}` : `KEEP ${node.keep}`
    const { id } = await open(new AbortController().signal).on(state.branch).run(target, { commit: state.commit, cache, message: cache })
    return { run_id: id }
  }
  return { refresh, live, snapshot, link, preview, run, cancel, get state() { return current }, get checkedAt() { return checkedAt },
    get project() { return place?.project } }
}

function select({ columns, rows }, column) {
  if (column && !columns.includes(column)) return
  const names = column ? [column] : columns.slice(0, 6)
  if (!names.length || !names.every(name => typeof name === 'string')) return
  const sample = []
  for (const row of rows) {
    const cells = []
    for (const name of names) {
      if (!row || !Object.hasOwn(row, name)) return
      const value = typeof row[name] === 'bigint' ? String(row[name]) : row[name]
      // Do not display rounded integers, files, bytes or object internals.
      if (value !== null && typeof value === 'object') continue
      if (typeof value === 'number' && (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value)))) continue
      cells.push([name, typeof value === 'string' && value.length > 80 ? value.slice(0, 80) + '…' : value])
    }
    if (!cells.length) return
    sample.push(Object.fromEntries(cells))
  }
  return sample
}

// Index each immutable reply once for the Explorer, lenses and hovers.
const indexes = new WeakMap()
function nodes(state) {
  if (!indexes.has(state)) indexes.set(state, new Map(state.nodes.map(node => [node.id, node])))
  return indexes.get(state)
}

// Link an archived version only when both the selected name and operation agree.
// A matching operation alone does not establish a cache hit on new data.
export function archived(state, id, key) {
  const node = state && nodes(state).get(id)
  return node?.tables?.includes(key) ? node : undefined
}

// The owner supplies a selector only for a compatible historical call.
const keepShapes = new Set(['Once', 'Source', 'Map1To1', 'Expand1ToN', 'ManyToMany'])

/** Why `action` is not offered on a node, or null. */
export function actionBlocker(node, action, historical) {
  if (historical) return 'Historical commit is read-only'
  if (!node?.tables?.length) return 'No materialized target'
  if (action === 'slice') return null
  if (action !== 'keep') return 'Unknown action'
  if (node.kind !== 'Compute' || !keepShapes.has(node.shape))
    return 'Keep requires a compatible compute operation'
  return node.keep ? null : 'No matching cache selector'
}

// Strictly distinguish an archived snapshot from live editor data.
export function verified(state, target, source) {
  if (!target || !state?.commit || state.head !== state.commit ||
      !state.files.some(f => f.path === target.file && f.text === source) ||
      !state.tables.some(t => t.name === target.key && t.stored && t.node === target.id) ||
      !target.ops?.[target.id]) return
  for (const [id, hash] of Object.entries(target.ops)) {
    const node = nodes(state).get(id)
    if (!node || node.op_hash !== hash || node.status !== 'stored')
      return
  }
  if (!archived(state, target.id, target.key)) return
  const producer = target.producer ?? target.id
  if (target.ops[producer]) return nodes(state).get(producer)
}
