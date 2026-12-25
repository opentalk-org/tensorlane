// Which Workbench selection a cursor position in a .tlane file names. Pure,
// so the webview and the tests share it.
const contains = (range, line, character) => Boolean(range) &&
  (line > range.start.line || line === range.start.line && character >= range.start.character) &&
  (line < range.end.line || line === range.end.line && character <= range.end.character)
const span = r => (r.end.line - r.start.line) * 1e6 + r.end.character - r.start.character
const inner = items => items.sort((a, b) => span(a.range) - span(b.range))[0]

/** The innermost table, else operation, whose definition holds the position; null otherwise. */
export function definitionAt(data, path, line, character) {
  const table = inner((data?.tables || []).filter(t => t.file === path && contains(t.range, line, character)))
  if (table) return { table: table.name, node: table.row?.node }
  const node = inner((data?.nodes || []).filter(n => n.path === path && contains(n.range, line, character)))
  return node ? { node: node.id } : null
}
