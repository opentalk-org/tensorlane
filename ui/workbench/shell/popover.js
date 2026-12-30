// One menu, picker, palette or launcher is open at a time. They do not know of each other, only of this list.
const closers = new Set()

/** Join with what closes you. Call the answer before you open: it closes all the others. */
export function exclusive(close) {
  closers.add(close)
  return () => { for (const other of closers) if (other !== close) other() }
}
