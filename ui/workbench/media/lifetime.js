// When a player leaves the screen. The record card has no dispose hook: a row
// step removes its players, and closing only hides them. One observer checks
// the live players on DOM changes, which also reach a tab in the background.
const live = new Map()                      // element → {gone, seen}
let watcher = null

export const onScreen = el => el.isConnected && !el.closest('[hidden]')

function check() {
  for (const [el, entry] of live) {
    if (onScreen(el)) { entry.seen = true; continue }
    if (!entry.seen) continue               // built, not shown yet
    live.delete(el)
    entry.gone()
  }
  if (live.size) return
  watcher.disconnect()
  watcher = null
}

/** Call `gone` once, when `el` has been on screen and is removed or hidden. */
export function onGone(el, gone) {
  live.set(el, { gone, seen: false })
  if (watcher) return
  watcher = new MutationObserver(check)
  watcher.observe(document.body, { childList: true, subtree: true, attributes: true, attributeFilter: ['hidden'] })
}
