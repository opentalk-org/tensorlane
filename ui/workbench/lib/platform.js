// What the page hosting the Workbench can do. `tl ui` serves the page and its
// files from one origin. An embedding host (the VS Code webview) serves the
// files from another origin: there a page starts a worker only from a blob
// URL and cannot register the playback service worker. Such a host
// describes itself here before the Workbench starts.
import { h, icon } from './h.js'

const mac = /mac|iphone|ipad/i.test(globalThis.navigator?.platform || '')
const KEY = { '⌘': 'Ctrl', '⇧': 'Shift', '↵': 'Enter' }
/** A shortcut as this computer's keyboard names it: `⌘K` on a Mac, else `Ctrl+K`. */
export const shortcut = keys => mac ? keys : [...keys].map(k => KEY[k] ?? k).join('+')

const sources = new Map()   // worker path below ui/ → blob URL of its whole source
let embedded = false
/** @type {{ openFile: (path: string, line?: number) => void, openView: (query: string) => void } | null} */
let host = null

/**
 * Called once by an embedding host with a blob URL for every worker path and
 * its ways to open a checkout file (and 0-based line) in its own editor and
 * a view, named by its URL query, in a browser.
 */
export function embed(workers, links) {
  embedded = true
  host = links
  for (const [path, url] of Object.entries(workers)) sources.set(path, url)
}

/** The button that opens a file in VS Code; nothing in a browser. */
export const editorButton = (path, line) => host && h('button.btn.ghost.icon.in-editor',
  { title: 'Open in VS Code', onClick: e => { e.stopPropagation(); host?.openFile(path, line) }, onDblclick: e => e.stopPropagation() }, icon('vscode'))

/** Open a view in the browser from a page that has no address of its own; null where its link works. */
export const viewOpener = () => host?.openView ?? null

/** Start the worker whose script is `path` below ui/, e.g. 'workbench/graph/layout.worker.js'. */
export function worker(path, options) {
  if (!embedded) return new Worker('/' + path, options)
  const url = sources.get(path)
  if (!url) throw Error(`The embedding host has no worker ${path}`)
  return new Worker(url, options)
}

/** Whether media can stream through the playback service worker (media/load.js). */
export const streams = () => !embedded
