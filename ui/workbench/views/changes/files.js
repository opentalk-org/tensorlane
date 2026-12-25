// The changed files of a comparison as a tree, Source Control style: one
// row per file with its status letter and line counts; folders with a
// single child fold into one row. Files the compiler says cannot change
// results (a README, a script no operation reaches) sit dimmed below.
import { h, icon } from '../../lib/h.js'
import { fileIcon, folderIcon } from '../../lib/fileicons.js'
import { count } from '../../lib/format.js'

/** `files` → nested `{name, path, dirs: Map, files: []}`. */
function treeOf(files) {
  const root = { name: '', path: '', dirs: new Map(), files: [] }
  for (const f of files) {
    const parts = f.path.replace(/\/$/, '').split('/')
    let dir = root
    for (const part of parts.slice(0, -1)) {
      if (!dir.dirs.has(part)) dir.dirs.set(part, { name: part, path: dir.path + part + '/', dirs: new Map(), files: [] })
      dir = dir.dirs.get(part)
    }
    dir.files.push(f)
  }
  return root
}
// `a/b/c` with one child each reads as one folder row, as in VS Code.
function compact(dir) {
  while (dir.dirs.size === 1 && !dir.files.length) {
    const [child] = dir.dirs.values()
    dir = { ...child, name: dir.name ? dir.name + '/' + child.name : child.name }
  }
  return dir
}

const TITLE = { M: 'Modified', A: 'Added', D: 'Deleted', R: 'Renamed', T: 'Type changed', C: 'Copied' }

/**
 * The tree. `selected` is the open file's path; `pick(file)` opens one;
 * `closed` holds collapsed folder paths and `toggle(path)` flips one.
 */
export function fileTree(files, { selected, pick, closed, toggle }) {
  const row = (f, depth) => h('div.group.chg-file', {
    role: 'treeitem', 'aria-selected': String(f.path === selected), style: `--depth: ${depth}`,
    title: [f.old_path ? `${f.old_path} → ${f.path}` : f.path, TITLE[f.status],
      f.affects === true ? 'Can change results' : f.affects === false ? 'Cannot change results' : 'Unknown whether it changes results',
      f.ops?.length ? `${f.ops.length} ${f.ops.length === 1 ? 'operation reaches it' : 'operations reach it'}` : ''].filter(Boolean).join('\n'),
    onClick: () => pick(f),
  }, f.dependency ? icon('link') : fileIcon(f.path),
  h('span.name', { class: f.status === 'D' ? 'gone' : '' }, f.path.replace(/\/$/, '').split('/').pop()),
  f.old_path && h('span.faint.chg-from', '← ' + f.old_path.split('/').pop()),
  h('span.grow'),
  f.added != null && (f.added || f.removed) ? h('span.chg-nums', f.added ? h('span.d-add', '+' + count(f.added)) : null,
    f.removed ? h('span.d-del', '−' + count(f.removed)) : null) : null,
  h('span.chg-st.' + f.status, f.status))

  const branch = (dir, depth) => [
    ...[...dir.dirs.values()].map(compact).map(sub => {
      const open = !closed.has(sub.path)
      return [h('div.group.folder', { role: 'treeitem', 'aria-expanded': String(open), style: `--depth: ${depth}`, onClick: () => toggle(sub.path) },
        icon('chevron', 'chev'), folderIcon(open), h('span.name', sub.name)),
      open && branch(sub, depth + 1)]
    }),
    ...dir.files.map(f => row(f, depth)),
  ]
  const results = files.filter(f => f.affects !== false), rest = files.filter(f => f.affects === false)
  return h('div.tree.chg-tree', { role: 'tree' },
    branch(treeOf(results), 0),
    rest.length > 0 && [h('div.chg-sub', { title: 'The compiler found no operation, lock or input that reads these files' },
      `${count(rest.length)} not affecting results`), branch(treeOf(rest), 0)])
}
