// What a `tl ui show` target names, among the tables, operations and files of
// the shown run: `file.tlane:table`, its `.column`, a bare table or operation
// name, or a file with optional lines (`ops/audio.py:115-140`).

const near = (word, list) => {
  const q = word.toLowerCase().split(/[:.]/).filter(Boolean).at(-1)
  const hits = [...new Set(list)].filter(name => name.toLowerCase().includes(q)).slice(0, 6)
  return hits.length ? `. Similar names: ${hits.join(', ')}` : ''
}
/** `name`, or `name.column`, as one of `tables`. */
function tableOf(name, tables, same) {
  const exact = tables.filter(t => same(t, name))
  if (exact.length) return exact.map(t => ({ table: t }))
  const dot = name.lastIndexOf('.'), column = name.slice(dot + 1)
  return dot < 0 ? [] : tables.filter(t => same(t, name.slice(0, dot)) && t.schema.some(c => c.name === column)).map(t => ({ table: t, column }))
}

/**
 * @param {string} text
 * @param {{ tables: any[], nodes: any[], files: string[], cards: any[], where?: string }} names `where` they are, in words
 * @returns {{ kind: 'table', table: string, column?: string, node?: string } | { kind: 'code', path: string, from: number | null, to: number | null }
 *   | { kind: 'operation', node: string, name: string }}
 */
export function target(text, { tables, nodes, files, cards, where = 'the shown run' }) {
  const word = text.replace(/^\.\//, '')
  const lines = /^(.+?):(\d+)(?:-(\d+))?$/.exec(word), path = lines ? lines[1] : word
  if (lines || files.includes(path) || /\.\w+$/.test(path) && path.includes('/') && !path.includes(':')) {
    const from = lines ? Number(lines[2]) : null, to = lines?.[3] ? Number(lines[3]) : from
    if (from != null && (from < 1 || to < from)) throw Error(`${text}: expected lines as FIRST-LAST, counted from 1`)
    return { kind: 'code', path, from, to }
  }
  const shown = new Map(cards.map(c => [c.key, c]))
  const found = word.includes(':') ? tableOf(word, tables, (t, name) => t.name === name)
    : tableOf(word, tables, (t, name) => t.name.split(':').at(-1) === name || shown.get(t.name)?.title === name)
  if (found.length > 1) throw Error(`${text} names several tables: ${found.map(f => f.table.name).join(', ')}`)
  if (found.length) return { kind: 'table', table: found[0].table.name, column: found[0].column, node: found[0].table.row?.node }
  const ops = nodes.filter(n => n.name === word)
  if (ops.length > 1 && new Set(ops.flatMap(n => n.tables ?? [])).size > 1)
    throw Error(`${text} runs in several places. Name one of its tables: ${ops.flatMap(n => n.tables ?? []).join(', ')}`)
  if (ops.length) return { kind: 'operation', node: ops[0].id, name: ops[0].name }
  throw Error(`no table, operation or file ${text} in ${where}${near(word, [...tables.map(t => t.name), ...nodes.map(n => n.name), ...files])}`)
}
