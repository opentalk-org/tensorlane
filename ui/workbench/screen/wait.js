// Waiting for the page on screen, and asking it for something once it has loaded.
import { state } from '../lib/store.js'
import { partOf } from '../lib/screen.js'
import { settled as loaded } from '../host.js'
import { blocked, busy } from './state.js'
import { tick } from './port.js'

const PATIENCE = 20000

export async function until(done) {
  for (const end = Date.now() + PATIENCE; !done();) {
    if (state.conn.status === 'error') throw Error(state.conn.error?.message || 'the project did not load')
    if (Date.now() > end) throw Error('the page is still loading')
    await tick(40)
  }
}
/** Wait until the selected branch and version are what is loaded. */
export const arrived = () => until(() => state.conn.status === 'ready' && loaded())
/** Wait until the page on screen has loaded. */
export async function settled() {
  // Two looks in a row: a page starts loading its next part as one ends.
  for (let calm = 0, end = Date.now() + PATIENCE; calm < 2;) {
    await tick(40)
    calm = await busy() ? 0 : calm + 1
    if (!calm && Date.now() > end) throw Error('the page is still loading')
  }
}
/** Hand `ask` to the part `key` once it has loaded. One that failed shows why, which the answer repeats.
    With `anew` the ask itself reads again what failed before. */
export async function within(key, ask, { below = false, anew = false } = {}) {
  await tick(0)
  await settled()
  if (!anew && blocked(below)) return
  await partOf(key)?.open?.(ask)
}
