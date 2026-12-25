// Build the Workbench for one project and load its selected commit. The
// browser entry (main.js) and embedding hosts (the VS Code extension) both
// start here once they know how to reach the project's owner.
import { state, set, on, readUrl, restoreUrl, replacing, go } from './lib/store.js'
import { connect, load } from './host.js'
import { frame } from './shell/frame.js'
import { stage } from './shell/stage.js'
import { header } from './views/runs/header.js'
import { pipeline } from './views/pipeline.js'
import { drawer } from './views/drawer.js'
import { keys } from './shell/keys.js'
import { closePalette } from './shell/palette.js'
import { initProjects } from './shell/projects.js'

/**
 * `address` names the project in the shared API.
 * `base` is the project's route prefix and `token` its credential (null when
 * the host's transport adds it). `hash` restores navigation; `commit`,
 * `table` and `source` (with a 0-based `line`) open a link's target.
 */
export async function begin({ base, token, project = null, address = project, listed = false, branch, hash = '', commit, table, source, line }) {
  connect(base, token, address)
  initProjects(token, project, listed)
  readUrl(hash)
  replacing(() => set({ branch, commit: commit || state.commit, again: state.again }))
  frame({ header: header(), explorer: pipeline(), stage: stage().el, drawer: drawer() })
  keys()
  on(['commit'], () => load())
  addEventListener('popstate', () => {
    // An open popover or dialog belongs to the page being left. Popovers
    // close on a press outside them, which the browser's buttons do not send.
    document.body.dispatchEvent(new PointerEvent('pointerdown'))
    /** @type {HTMLDialogElement | null} */
    const open = document.querySelector('dialog.modal')
    open?.close()
    closePalette()
    if (restoreUrl()) load()
  })
  // A link's target opens before loading, so a click made meanwhile wins. A
  // cross-project search result opens an operation at its definition.
  if (table) replacing(() => go.data(table))
  if (source) replacing(() => go.source(source, line ?? null))
  await load()
  const shown = state.tab === 'data' && state.table === table
  if (table && shown && state.data && !state.data.tables.some(x => x.name === table && x.stored))
    replacing(() => set({ tab: 'lineage', table: null }))
}
