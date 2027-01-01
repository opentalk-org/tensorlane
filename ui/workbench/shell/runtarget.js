// What Run runs: the open file, table or Lineage card, unless the user picked something else for it,
// such as a preset (`[run.*]` in tl.toml).
import { state, set, on } from '../lib/store.js'
import { tableName, fileOf, someOf } from '../lib/format.js'
import { model } from '../graph/model.js'
import { projectName } from '../host.js'

const key = () => 'tensorlane.run-target.' + (projectName() ?? '')

/**
 * What the shown code can run: the project's presets, pipeline files that define a table, the usual entry file first, and their tables.
 * Dependencies have runs of their own, and a temporary table stores nothing to run it for.
 * @param {import('../lib/types.js').WorkbenchData | null} data
 * @returns {{ presets: string[], files: string[], tables: string[] }}
 */
export function targets(data) {
  if (!data) return { presets: [], files: [], tables: [] }
  const cards = model(data).cards.filter(c => c.type === 'table').map(c => ({ name: c.key, temp: c.temp, range: c.table.range }))
  const own = (cards.length ? cards : data.tables ?? []).filter(t => !t.name.startsWith('@'))
  const defining = new Set(own.filter(t => !t.temp).map(t => fileOf(t.name)))
  const files = (data.files ?? []).map(f => f.path).filter(path => path.endsWith('.tlane') && defining.has(path))
  const entry = path => Number(path !== 'pipeline.tlane'), order = (a, b) => entry(a) - entry(b) || a.localeCompare(b)
  const line = t => t.range?.start.line ?? 0
  const tables = own.filter(t => !t.temp).sort((a, b) => order(fileOf(a.name), fileOf(b.name)) || line(a) - line(b))
  // One that is named like a file or a table cannot be told from it (sdk/runs.js `target`).
  const presets = (data.presets ?? []).filter(name => Boolean(name) && isPreset(name))
  return { presets, files: files.sort(order), tables: tables.map(t => t.name) }
}

/** The target that the open tab or the selected card stands for, or null. */
function shown({ files, tables }) {
  const { tab } = state
  if (tab.startsWith('src:')) return files.find(path => path === tab.slice(4)) ?? null
  const table = tab === 'data' ? !state.sql && state.table : tab === 'lineage' && state.sel.table
  return tables.find(name => name === table) ?? null
}

/** The target of Run: a pick made here, what is shown, the project's last pick, else the first preset, file or table. */
export function defaultTarget(data) {
  const all = targets(data), known = target => all.presets.includes(target) || all.files.includes(target) || all.tables.includes(target)
  return [state.picked?.target, shown(all), sessionStorage.getItem(key()), all.presets[0], all.files[0], all.tables[0]].find(target => target && known(target)) ?? null
}

/** The preset, file or table that `name` names, a table also by its short name. */
export function targetNamed(name, data) {
  const word = name.replace(/^\.\//, ''), { presets, files, tables } = targets(data), all = [...presets, ...files, ...tables]
  if (all.includes(word)) return word
  const hits = tables.filter(table => tableName(table) === word)
  if (hits.length === 1) return hits[0]
  if (hits.length) throw Error(`${name} names several tables: ${hits.join(', ')}`)
  throw Error(`${name} is nothing the shown version can run${all.length ? `. It has ${someOf(all)}` : ''}`)
}

/** Run `target` from now on: here until something else is shown, and wherever nothing runnable is. */
export function pickTarget(target) {
  sessionStorage.setItem(key(), target)
  set({ picked: { target, shown: shown(targets(state.data)) } })
}
on(['tab', 'table', 'sql', 'sel'], () => {
  if (state.picked && state.data && shown(targets(state.data)) !== state.picked.shown) set({ picked: null })
})

/** `pipeline.tlane`, `audio_clips` of `data.tlane:audio_clips`, or a preset's own name. */
export const targetName = target => isPreset(target) ? target : tableName(target).split('/').at(-1)
export const isTable = target => target.includes(':')
export const isPreset = target => !isTable(target) && !target.endsWith('.tlane')
