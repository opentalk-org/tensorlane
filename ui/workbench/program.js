// The selected commit's program, read through the two interfaces every
// Tensorlane client shares: the editor (`tl lsp`, here over the commit's
// archived source) and SQL over system tables (`tl sql`). Nothing here parses
// or compiles; it only joins the per-file editor answers into one project.

const BATCH = 512
// Document URIs are relative to this root, as in an editor workspace.
export const ROOT = 'file:///workspace/'
const FUNCTION = 12   // LSP SymbolKind

/** Editor requests at a version of `db` in server-sized batches; each answer is `{result}` or `{error}`. */
export async function editor(db, requests, options) {
  const out = []
  for (let i = 0; i < requests.length; i += BATCH)
    out.push(...await db.code.editor(requests.slice(i, i + BATCH), options))
  return out
}
const result = (answer, what) => {
  if (answer.error) throw Error(`${what}: ${answer.error}`)
  return answer.result
}

/**
 * Load `{files, legend, tables, nodes}` through `ask`, which answers editor
 * requests at one version, with the stored tables `sql` reads.
 * `files` holds every project source (.tlane with semantic tokens and
 * document symbols); `tables`
 * and `nodes` are the editor graph of all .tlane files, with each node's
 * stored row count and cached/stale status from the `tables` system table.
 */
export async function program(ask, sql) {
  const [init, list] = await ask([
    { path: '', method: 'initialize', params: {} }, { path: '', method: 'tensorlane/files', params: {} }])
  const legend = result(init, 'initialize').capabilities.semanticTokensProvider.legend.tokenTypes
  const paths = result(list, 'files')
  const tlane = paths.filter(p => p.endsWith('.tlane'))
  const [answers, stored] = await Promise.all([
    ask([
      ...paths.map(path => ({ path, method: 'tensorlane/source', params: { path } })),
      ...tlane.flatMap(path => [
        { path, method: 'tensorlane/graph', params: {} },
        { path, method: 'textDocument/semanticTokens/full', params: {} },
        { path, method: 'textDocument/documentSymbol', params: {} }]),
    ]),
    sql('SELECT node, port, rows FROM tables'),
  ])
  const texts = answers.slice(0, paths.length)
  const files = paths.map((path, i) => ({ path, text: result(texts[i], path) }))
  const tables = new Map(), nodes = new Map()
  // Each locked dependency's pin: `{alias: {git, rev, sha}}` (import boxes).
  const deps = {}
  tlane.forEach((path, i) => {
    const [graph, tokens, outline] = answers.slice(paths.length + 3 * i, paths.length + 3 * i + 3)
    const file = files.find(f => f.path === path)
    file.semantic = tokens.error ? [] : tokens.result.data
    file.symbols = outline.error ? [] : outline.result
    // A file with errors has no graph at this commit; its tables come from other files.
    if (graph.error) return
    if (!path.startsWith('@')) Object.assign(deps, graph.result.deps)
    for (const t of graph.result.tables)
      if (!t.imported && !tables.has(t.name))
        tables.set(t.name, { name: t.name, schema: t.schema, row: t.row, producers: t.columns,
          file: t.file, temp: t.temp, node: t.row.node, range: t.range, fields: t.fields, dep: t.dep })
    for (const n of graph.result.nodes)
      if (!nodes.has(n.id)) nodes.set(n.id, { ...n, line: n.range?.start.line })
  })
  // Where each Python or Rust operation is defined, for the Explorer and source jumps.
  // Loop-body operations have no .tlane location of their own; the request
  // only needs some document of the program.
  // Function symbols resolve through `textDocument/definition`: an imported
  // operation points into its Python or Rust file.
  // Loop bodies nest their operations (graph/loops.js flattens them later, copying `source`).
  const within = n => n.body ? n.body.nodes.flatMap(within) : [n]
  const compute = [...nodes.values()].flatMap(within).filter(n => n.kind === 'Compute')
  const functions = files.flatMap(f => (f.symbols || [])
    .filter(s => s.kind === FUNCTION && !s.name.includes('.')).map(symbol => ({ file: f, symbol })))
  const defs = await ask([
    ...compute.map(n => ({ path: n.path || tlane[0], method: 'tensorlane/operation', params: { node: n.id } })),
    ...functions.map(({ file, symbol }) => ({ path: file.path, method: 'textDocument/definition',
      params: { textDocument: { uri: ROOT + file.path }, position: symbol.selectionRange.start } })),
  ])
  compute.forEach((n, i) => { n.source = defs[i].result?.definition || null })
  functions.forEach(({ symbol }, i) => {
    const at = [defs[compute.length + i].result].flat()[0]
    if (at?.uri?.startsWith(ROOT)) symbol.definition = { file: at.uri.slice(ROOT.length), line: at.range.start.line }
  })
  annotate([...tables.values()], [...nodes.values()], stored.rows)
  return { files, legend, tables: [...tables.values()], nodes: [...nodes.values()], deps }
}

/**
 * Mark what the commit stored (see modes.js). A table is
 * stored when its row and every column output are in the `tables` system
 * table. A node is stored when a stored table holds its output, unstored when
 * it feeds only durable tables that are not. A column producer can be sliced
 * alone through `table.column`. `rows` is the stored row count of the
 * table's row output, whether or not every column is stored.
 */
function annotate(tables, nodes, rows) {
  const counts = new Map(rows.map(r => [r.node + '\0' + (r.port ?? ''), r.rows]))
  const outputs = t => [t.row, ...Object.values(t.producers || {})]
  const byName = new Map(tables.map(t => [t.name, t]))
  for (const t of tables) {
    t.stored = !t.temp && outputs(t).every(r => counts.has(r.node + '\0' + (r.port ?? '')))
    // Rows of the table the commit holds under this name, even when the
    // program would produce some columns anew (a plan): readable as is.
    t.rows = t.temp ? undefined : counts.get(t.row.node + '\0' + (t.row.port ?? ''))
  }
  for (const n of nodes) {
    const names = (n.tables || []).map(name => byName.get(name)).filter(t => t && !t.temp)
    const table = names.find(t => t.stored)
    if (!table) {
      if (names.length) n.status = 'unstored'
      continue
    }
    n.status = 'stored'
    // An operation with several outputs (a loop, a tuple) has no one row count: each table has its own.
    const written = new Set(names.filter(t => t.stored).map(t => t.row.node + '\0' + (t.row.port ?? '')))
    n.rows = written.size === 1 ? counts.get([...written][0]) : undefined
    const field = Object.entries(table.producers || {}).find(([, r]) => r.node === n.id && r.node !== table.row.node)?.[0]
    if (field) n.slice_target = `${table.name}.${field}`
  }
}
