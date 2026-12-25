// Lane assignment for a commit graph, newest first (as Git Graph draws it).
// Each row gets the lane of its dot and the edges drawn through the row:
// `top` lanes enter from the row above, `bottom` lanes leave to the row below.

/**
 * @param {{id: string, parents: string[]}[]} rows newest first
 * @returns {{lane: number, top: [number, number][], bottom: [number, number][], width: number}[]}
 *   `top` pairs are [from lane above, to lane at this row's middle]; `bottom`
 *   pairs are [from lane at the middle, to lane below].
 */
export function lanes(rows) {
  let open = []   // lane → commit id expected next in that lane (or null)
  let width = 1
  return rows.map(row => {
    const above = open.slice()
    // Every lane waiting for this commit converges on its dot.
    let lane = above.indexOf(row.id)
    if (lane < 0) { lane = above.indexOf(null); if (lane < 0) lane = above.length }
    const top = []
    above.forEach((id, i) => { if (id != null) top.push([i, id === row.id ? lane : i]) })
    const below = above.map(id => (id === row.id ? null : id))
    below[lane] = row.parents[0] ?? null
    // Further parents (merges) take a lane already waiting for them, or a new one.
    for (const parent of row.parents.slice(1)) {
      if (!below.includes(parent)) {
        const free = below.indexOf(null)
        below[free < 0 ? below.length : free] = parent
      }
    }
    const bottom = []
    below.forEach((id, i) => {
      if (id == null) return
      const from = i === lane || row.parents.slice(1).includes(id) && !above.includes(id) ? lane : i
      bottom.push([from, i])
    })
    while (below.length && below.at(-1) == null) below.pop()
    open = below
    width = Math.max(width, above.length, below.length, lane + 1)
    return { lane, top, bottom, width }
  }).map(r => ({ ...r, width }))
}

/**
 * Topological order, newest first: a run is listed only after every run
 * built on it, so commits made within the same second never draw a child
 * below its parent. Among ready runs, the newest (then the larger id) goes first.
 */
export function newestFirst(list) {
  const byId = new Map(list.map(c => [c.commit, c]))
  const children = new Map(list.map(c => [c.commit, 0]))
  for (const c of list) if (byId.has(c.parent)) children.set(c.parent, children.get(c.parent) + 1)
  const later = (a, b) => b.created_at - a.created_at || (a.commit < b.commit ? 1 : -1)
  const ready = list.filter(c => !children.get(c.commit))
  const out = []
  while (ready.length) {
    ready.sort(later)
    const c = ready.shift()
    out.push(c)
    if (byId.has(c.parent)) {
      const left = children.get(c.parent) - 1
      children.set(c.parent, left)
      if (!left) ready.push(byId.get(c.parent))
    }
  }
  return out
}
