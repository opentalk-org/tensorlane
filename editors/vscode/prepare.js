// Package the Workbench and the shared editor modules into media/dist with
// the same layout as ui/, so relative imports resolve unchanged. Sources stay
// in ui/; nothing here is forked. The module graph is walked from the
// Workbench page and from the modules the extension host imports.
const fs = require('node:fs')
const path = require('node:path')

const root = path.join(__dirname, '../..')
const ui = path.join(root, 'ui')
const target = path.join(__dirname, 'media/dist')

// Import, dynamic import, worker script and service worker references. A
// `worker('<path>')` call (ui/workbench/lib/platform.js) names its script
// below ui/; the boolean records a module worker.
const REFERENCE = /(?:import|export)[^'"]*?from\s*['"]([^'"]+)['"]|import\(\s*['"]([^'"]+)['"]\s*\)|importScripts\(\s*['"]([^'"]+)['"]|register\(\s*['"]([^'"]+)['"]/g
const WORKER = /[wW]orker\(\s*['"]([^'"]+\.worker\.js)['"]\s*(,\s*\{\s*type:\s*['"]module['"]\s*\})?\s*\)/g

/** The Workbench finds the SDK below it, as the server serves it. */
const origin = file => file.startsWith('workbench/sdk/') ? path.join(root, 'sdks/js', path.basename(file)) : path.join(ui, file)
/** The editor client finds the SDK beside ui/ in the repository, and in the package where the Workbench has it. */
const SDK = '../sdks/js/', packaged = source => source.replaceAll(`'${SDK}`, "'./workbench/sdk/")
/** Every module reachable from `entries` (paths below ui/), and the workers they start. */
function walk(entries) {
  const files = new Set(), workers = new Map()
  const resolve = (from, spec) => spec.startsWith('/') ? spec.slice(1) : path.posix.normalize(path.posix.join(path.posix.dirname(from), spec))
  const visit = file => {
    if (files.has(file)) return
    if (!fs.existsSync(origin(file))) throw Error('prepare: ' + file + ' is referenced but missing')
    files.add(file)
    const source = packaged(fs.readFileSync(origin(file), 'utf8'))
    for (const m of source.matchAll(REFERENCE)) {
      const spec = m[1] || m[2] || m[3] || m[4]
      if (spec.startsWith('.') || spec.startsWith('/')) visit(resolve(file, spec))
    }
    for (const m of source.matchAll(WORKER)) {
      workers.set(m[1], Boolean(m[2]))
      visit(m[1])
    }
  }
  entries.forEach(visit)
  return { files, workers }
}

const page = fs.readFileSync(path.join(ui, 'workbench/index.html'), 'utf8')
const css = [...page.matchAll(/href="\/([^"]+\.css)"/g)].map(m => m[1])
const main = [...page.matchAll(/src="\/([^"]+\.js)"/g)].map(m => m[1])
// The extension host imports these in Node; the page reaches the rest.
const host = ['editor.js', 'ide/client.js', 'ide/plan.js', 'ide/data.js', 'ide/scratch.js']
const { files, workers } = walk([...main, 'workbench/begin.js', ...host])
if (!workers.size) throw Error('prepare: found no Workbench workers; check the worker() pattern')
// Grammars, the parser runtime and the highlight queries load by URL, not by import.
const assets = ['assets/tree-sitter.wasm', 'assets/tlane.wasm', 'assets/python.wasm', 'assets/rust.wasm',
  'assets/python.scm', 'assets/rust.scm', 'assets/web-tree-sitter.LICENSE', 'assets/elkjs.LICENSE']

fs.rmSync(target, { recursive: true, force: true })
for (const file of [...files, ...css, ...assets]) {
  fs.mkdirSync(path.dirname(path.join(target, file)), { recursive: true })
  if (file.endsWith('.js')) fs.writeFileSync(path.join(target, file), packaged(fs.readFileSync(origin(file), 'utf8')))
  else fs.copyFileSync(origin(file), path.join(target, file))
}
// One grammar for every editor: the Tree-sitter query Zed and Neovim use.
fs.copyFileSync(path.join(root, 'editors/tree-sitter-tlane/queries/highlights.scm'), path.join(target, 'highlights.scm'))
fs.writeFileSync(path.join(target, 'package.json'), '{"type":"module"}\n')
const manifest = { css, workers: Object.fromEntries(workers) }
fs.writeFileSync(path.join(target, 'manifest.json'), JSON.stringify(manifest, null, 1) + '\n')
