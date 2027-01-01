// The selected commit's program, read through the two interfaces every
// Tensorlane client shares: the editor (`tl lsp`, here over the commit's
// archived source) and SQL over system tables (`tl sql`). Nothing here parses
// or compiles. The page opens with the project's graph, and reads a file when a view shows it.
import { markBodies } from './modes.js'

// Document URIs are relative to this root, as in an editor workspace.
export const ROOT = 'file:///workspace/'
const FUNCTION = 12   // LSP SymbolKind

const result = (answer, what) => {
  if (answer.error) throw Error(`${what}: ${answer.error}`)
  return answer.result
}

/** @typedef {(requests: Array<{ path: string, method: string, params: any }>) => Promise<Array<{ result?: any, error?: string }>>} Ask */

const pipeline = path => path.endsWith('.tlane')
const source = path => ({ path, method: 'tensorlane/source', params: { path } })
const about = (path, method) => ({ path, method, params: {} })

// What the server takes at once: 512 requests, and 16 MiB of answers, which these many files usually stay below.
const REQUESTS = 512, FILES = 64
const chunks = (items, size) => Array.from({ length: Math.ceil(items.length / size) }, (_, i) => items.slice(i * size, (i + 1) * size))
const FULL = /^one batch has up to 16 MiB/
const batched = async (ask, requests, size) => (await Promise.all(chunks(requests, size).map(part => fitting(ask, part)))).flat()

/** The answers of one batch. What did not fit beside the others is asked again in halves, down to one request alone. */
async function fitting(ask, requests) {
  const answers = await ask(requests)
  const left = requests.flatMap((_, i) => FULL.test(answers[i].error ?? '') ? [i] : [])
  if (requests.length === 1 || !left.length) return answers
  const again = await batched(ask, left.map(i => requests[i]), Math.ceil(left.length / 2))
  left.forEach((i, n) => { answers[i] = again[n] })
  return answers
}

// Errors that say what the code is, so asking again changes nothing. Any other one may be gone the next time.
const OLDER = /^(missing ?|expected a repository-relative path)$/   // no graph of the whole project, whose path is empty
const REFUSED = /^expected a source/   // data that is called like code
const OVERSIZED = /too much source|is larger than 8 MiB/   // more than the server compiles

/**
 * Load `{files, legend, tables, nodes, deps, presets}` through `ask`, which answers editor
 * requests at one version, with the stored tables `sql` reads.
 * `files` names every project source, of which only the .tlane files have their text yet
 * (`ensureFile` reads the rest of one); `tables`
 * and `nodes` are the editor graph of all .tlane files, with each node's
 * stored row count and cached/stale status from the `tables` system table.
 * @param {Ask} ask
 */
export async function program(ask, sql) {
  const [[init, list, whole], stored] = await Promise.all([
    fitting(ask, [about('', 'initialize'), about('', 'tensorlane/files'),
      { ...about('', 'tensorlane/graph'), params: { includeDiagnostics: true } }]),
    sql('SELECT name, node, port, rows FROM tables'),
  ])
  const legend = result(init, 'initialize').capabilities.semanticTokensProvider.legend.tokenTypes
  const files = result(list, 'files').map(path => ({ path, text: null }))
  const tlane = files.filter(file => pipeline(file.path))
  // An older server has a graph for each file only.
  const older = OLDER.test(whole.error ?? '')
  if (!older && !OVERSIZED.test(whole.error ?? '')) result(whole, 'graph')
  const apart = older ? tlane : []
  const answers = await batched(ask, [...tlane.map(file => source(file.path)), ...apart.map(file => about(file.path, 'tensorlane/graph'))], FILES)
  tlane.forEach((file, i) => { file.text = result(answers[i], file.path) })
  const { tables, nodes, deps, presets } = older
    ? joined(apart.map(file => file.path), answers.slice(tlane.length)) : joined([''], [whole])
  // Where each Python or Rust operation is defined, for the Explorer and source jumps:
  // the graph says it (null when nothing is found), except that of an older server.
  // Loop-body operations have no .tlane location of their own; the request
  // only needs some document of the program.
  const unplaced = nodes.flatMap(within).filter(n => n.kind === 'Compute' && n.source === undefined)
  const found = await batched(ask, unplaced.map(n => ({ path: n.path || (tlane[0]?.path ?? ''), method: 'tensorlane/operation', params: { node: n.id } })), REQUESTS)
  unplaced.forEach((n, i) => { n.source = found[i].result?.definition || null })
  annotate(tables, nodes, stored.rows)
  origins.set(files, { ask, loading: new Map() })
  return { files, legend, tables, nodes, deps, presets }
}

/** A node, or the operations of its loop body (graph/loops.js flattens them later, copying `source`). */
export const within = n => n.body ? n.body.nodes.flatMap(within) : [n]

/** How to read more of a program, by its `files`, which every snapshot of that program shares.
    @type {WeakMap<any[], { ask: Ask, loading: Map<string, Promise<any>> }>} */
const origins = new WeakMap()

/** Whether a file has everything that `ensureFile` reads. */
export const complete = file => file.text != null && (!pipeline(file.path) || Boolean(file.symbols))

/**
 * One source file of a program with its text and, for a .tlane file, its semantic tokens and
 * document symbols. Null for a file that the program does not list, and for data that is called
 * like code, which is never shown as source. Each is read once; what failed is asked again by the next call.
 */
export const ensureFile = async (data, path) => (await ensureFiles(data, [path]))[0]

/** Several files at once, in as few batches as the server's limits allow. */
export async function ensureFiles(data, paths) {
  const known = new Map(data.files.map(file => [file.path, file])), origin = origins.get(data.files)
  if (!origin) return paths.map(path => known.get(path) ?? null)
  const missing = [...new Set(paths)].map(path => known.get(path)).filter(file => file && !origin.loading.has(file.path))
  for (const chunk of chunks(missing, FILES)) {
    const loaded = read(origin.ask, chunk)
    chunk.forEach((file, i) => {
      const one = loaded.then(found => { if (found[i] instanceof Error) throw found[i]; return found[i] })
      origin.loading.set(file.path, one)
      one.catch(() => { if (origin.loading.get(file.path) === one) origin.loading.delete(file.path) })
    })
  }
  return Promise.all(paths.map(path => origin.loading.get(path) ?? null))
}

/** Each file once it is complete, null when it is refused, or the error that it is asked again after. */
async function read(ask, files) {
  const unread = files.filter(file => file.text == null), tlane = files.filter(file => pipeline(file.path))
  const answers = await batched(ask, [...unread.map(file => source(file.path)),
    ...tlane.flatMap(file => [about(file.path, 'textDocument/semanticTokens/full'), about(file.path, 'textDocument/documentSymbol')])], REQUESTS)
  /** @type {Map<any, Error>} */
  const failed = new Map()
  const settled = (file, answer, final) => {
    if (answer.error && !final.test(answer.error)) failed.set(file, Error(`${file.path}: ${answer.error}`))
    return answer.result
  }
  const texts = unread.map((file, i) => settled(file, answers[i], REFUSED))
  const outlines = tlane.map((file, i) => {
    const [semantic, symbols] = answers.slice(unread.length + 2 * i, unread.length + 2 * i + 2).map(answer => settled(file, answer, OVERSIZED))
    return { file, semantic: semantic?.data ?? [], symbols: symbols ?? [] }
  })
  // Function symbols resolve through `textDocument/definition`: an imported
  // operation points into its Python or Rust file.
  const functions = outlines.flatMap(({ file, symbols }) => symbols
    .filter(s => s.kind === FUNCTION && !s.name.includes('.')).map(symbol => ({ file, symbol })))
  const places = await batched(ask, functions.map(({ file, symbol }) => ({ path: file.path, method: 'textDocument/definition',
    params: { textDocument: { uri: ROOT + file.path }, position: symbol.selectionRange.start } })), REQUESTS)
  functions.forEach(({ file, symbol }, i) => {
    const at = [settled(file, places[i], OVERSIZED)].flat()[0]
    if (at?.uri?.startsWith(ROOT)) symbol.definition = { file: at.uri.slice(ROOT.length), line: at.range.start.line }
  })
  unread.forEach((file, i) => { if (!failed.has(file)) file.text = texts[i] ?? null })
  for (const { file, semantic, symbols } of outlines) if (!failed.has(file)) Object.assign(file, { semantic, symbols })
  return files.map(file => failed.get(file) ?? (file.text == null ? null : file))
}

/**
 * The `tensorlane/graph` answers of all pipeline files as one graph, with each
 * locked dependency's pin: `{alias: {git, rev, sha}}`, and the names of the
 * project's `[run.*]` presets.
 */
export function joined(paths, graphs) {
  const tables = new Map(), nodes = new Map(), deps = {}, presets = new Set()
  graphs.forEach((graph, i) => {
    // Code with errors has no graph at this commit. With an older server, its tables come from other files.
    if (graph.error || graph.result.diagnostic) return
    if (!paths[i].startsWith('@')) {
      Object.assign(deps, graph.result.deps)
      for (const name of graph.result.presets ?? []) presets.add(name)
    }
    for (const t of graph.result.tables)
      if (!t.imported && !tables.has(t.name))
        tables.set(t.name, { name: t.name, schema: t.schema, row: t.row, producers: t.columns,
          file: t.file, temp: t.temp, node: t.row.node, range: t.range, fields: t.fields, dep: t.dep, expansion: t.expansion })
    for (const n of graph.result.nodes)
      if (!nodes.has(n.id)) nodes.set(n.id, { ...n, line: n.range?.start.line })
  })
  return { tables: [...tables.values()], nodes: [...nodes.values()], deps, presets: [...presets] }
}

/**
 * Mark what the commit stored (see modes.js). The `tables` system table has
 * one row for each table that can be read whole, under its name and the
 * output that makes its rows. So a table listed there is stored with all its
 * columns, and so is every operation that writes one of them. One that is not listed is
 * not, also when it shares its row producer with a stored one. A node is
 * unstored when it feeds only durable tables that are not. A column producer
 * can be sliced alone through `table.column`. Loop bodies are marked after their loop.
 */
export function annotate(tables, nodes, rows) {
  const output = (node, port) => node + '\0' + (port ?? '')
  const named = new Map(rows.map(r => [r.name, r]))
  const byName = new Map(tables.map(t => [t.name, t]))
  /** @type {Map<string, Set<string>>} */
  const writes = new Map(nodes.map(n => [n.id, new Set(n.tables)]))
  for (const t of tables) {
    const found = t.temp ? undefined : named.get(t.name)
    t.stored = Boolean(found)
    t.rows = found?.rows
    for (const r of [t.row, ...Object.values(t.producers || {})]) writes.get(r.node)?.add(t.name)
  }
  for (const n of nodes) {
    const names = [...writes.get(n.id)].map(name => byName.get(name)).filter(t => t && !t.temp)
    const table = names.find(t => t.stored)
    if (!table) {
      if (names.length) n.status = 'unstored'
      continue
    }
    n.status = 'stored'
    // An operation with several outputs (a loop, a tuple) has no one row count: each table has its own.
    const written = new Map(names.filter(t => t.stored).map(t => [output(t.row.node, t.row.port), t.rows]))
    n.rows = written.size === 1 ? [...written.values()][0] : undefined
    const field = Object.entries(table.producers || {}).find(([, r]) => r.node === n.id && r.node !== table.row.node)?.[0]
    if (field) n.slice_target = `${table.name}.${field}`
  }
  markBodies({ tables, nodes })
}
