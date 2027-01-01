// The entries of one source file, in source order, for the Explorer. A
// .tlane file lists the editor's document symbols (`textDocument/documentSymbol`)
// joined to graph cards; a Python or Rust file lists the operations the
// program defines there (`tensorlane/operation`). Nothing here parses source.
import { model } from '../graph/model.js'
import { expand } from '../graph/loops.js'
import { foldSpreads } from '../graph/spreads.js'

// LSP SymbolKind values the editor emits.
const KIND = { namespace: 3, actor: 5, function: 12, binding: 13, type: 23 }

/** [{kind: 'card'|'type'|'actor'|'function'|'op', name, line, card?, nodes?}] sorted by line. */
export function symbols(data, path) {
  const file = data.files.find(f => f.path === path)
  if (!file) return []
  const cards = model(foldSpreads(data)).cards.filter(c => c.file === path)
  const out = []
  if (!path.endsWith('.tlane')) {
    // One entry for each definition, with every call of it, also those in the bodies of loops.
    const defined = new Map()
    for (const n of expand(data).nodes) {
      if (n.source?.file !== path) continue
      const line = n.source.line - 1
      if (defined.has(line)) defined.get(line).nodes.push(n)
      else defined.set(line, { kind: 'op', name: n.name, line, nodes: [n] })
    }
    // Imported ones that nothing calls, as far as the files that import them are read.
    const called = new Set([...defined.values()].map(it => it.name))
    for (const f of data.files) for (const s of f.symbols || []) {
      if (s.definition?.file !== path || called.has(s.name) || defined.has(s.definition.line)) continue
      defined.set(s.definition.line, { kind: 'op', name: s.name, line: s.definition.line, nodes: [] })
    }
    return [...defined.values()].sort((a, b) => a.line - b.line)
  }
  const byTitle = new Map(cards.flatMap(c => [c.key, ...(c.same ?? []).map(t => t.name)].map(name => [name, c])))
  const placed = new Set()
  for (const s of file.symbols || []) {
    if (s.name.includes('.') || s.kind === KIND.namespace) continue
    const line = s.range.start.line
    const card = byTitle.get(`${path}:${s.name}`)
    if (card) { placed.add(card.id); out.push({ kind: 'card', name: s.name, line, card }); continue }
    if (s.kind === KIND.type) out.push({ kind: 'type', name: s.name, line })
    else if (s.kind === KIND.actor) out.push({ kind: 'actor', name: s.name, line })
    // A function defined in another file is an import; it is listed there.
    else if (s.kind === KIND.function && (!s.definition || s.definition.file === path)) out.push({ kind: 'function', name: s.name, line })
  }
  // Cards without their own binding (shared ops, loop bodies) sit at their op's line. Before
  // the file is read, the graph alone says where its tables are.
  for (const c of cards) {
    if (placed.has(c.id)) continue
    const line = (file.symbols ? null : c.table?.range?.start.line) ?? c.op?.line
    // The tables that an operation is unpacked into say all of it where they are listed on its line.
    const listed = c.feeds?.length && c.feeds.every(f => out.some(it => it.card === f && it.line === line))
    if (line != null && !listed) out.push({ kind: 'card', name: c.title, line, card: c })
  }
  return out.sort((a, b) => a.line - b.line)
}
