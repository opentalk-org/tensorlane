// When the page asks how the run it follows is doing: one question at a time, each a while after the last answer.
const WAIT_MS = [1500, 6000]   // in a visible and in a hidden tab
/** @type {{ id: string, asked: boolean } | null} */
let turn = null
let timer

/** Ask no more. An answer that is still under way finds its turn gone. */
export function stopTurns() {
  clearTimeout(timer)
  turn = null
}
/** Something newer than a question under way was told: its answer would only take that back. A question still to be asked stays. */
export function outdateTurn() { if (turn?.asked) stopTurns() }

/**
 * Let `ask` ask for run `id` when its turn comes, or `now`. A run that has a turn keeps it, unless it is asked for `now`.
 * With the answer `ask` calls `ends`, which ends the turn and says whether it still was the current one.
 * @param {string} id @param {(ends: () => boolean) => void} ask
 */
export function takeTurn(id, ask, now = false) {
  if (turn?.id === id && !now) return
  stopTurns()
  /** @type {{ id: string, asked: boolean }} */
  const own = { id, asked: false }
  turn = own
  const ends = () => {
    if (turn !== own) return false
    stopTurns()
    return true
  }
  timer = setTimeout(() => { own.asked = true; ask(ends) }, now ? 0 : WAIT_MS[Number(document.hidden)])
}
