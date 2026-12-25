// Join this page to `tl ui tabs|state|show` (local windows only; main.js).
import { on } from '../lib/store.js'
import { describe, setSite, summary } from './state.js'
import { join, hello, answer } from './port.js'
import { show, perform, pending } from './show.js'

/** Before the page is built. `site` is 'projects', 'html' or 'workbench'. */
export async function connect(site, mode) {
  setSite(site)
  await join(summary, async ({ id, ask }) => {
    try {
      const value = ask.kind === 'state' ? await describe(ask.full) : await show(id, ask, mode)
      if (value) answer(id, value)
    } catch (error) { answer(id, { ...summary(), error: error.message }) }
  })
  on(['view', 'tab', 'table', 'sql', 'branch', 'data'], hello)
}

/** Once the page is up: finish what brought it here. `linked` is a link's own request. */
export async function resume(linked, mode) {
  const request = linked ? { id: null, ask: linked } : pending()
  if (!request) return
  let value
  try { value = linked ? await show(null, linked, mode) : await perform(request.ask) } catch (error) {
    value = { ...summary(), error: error.message }
    if (linked) (await import('../shell/toast.js')).toast(error.message, 'error')
  }
  if (request.id != null) answer(request.id, value)
}
