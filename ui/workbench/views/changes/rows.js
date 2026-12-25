// The rows a diff editor draws, from the owner's hunks (Git's diff, with
// each changed line's word ranges) and, when sent, both texts. Unchanged
// stretches between hunks become folds that the texts can open. Pure: no DOM.

/** Text → lines; a final newline ends the last line rather than starting another. */
export function linesOf(text) {
  if (text == null) return null
  const lines = text.split('\n')
  if (lines.at(-1) === '') lines.pop()
  return lines
}

/**
 * Walk the hunks in order and call `emit` with:
 *   {kind: 'fold', old, new, count}      unchanged lines (1-based starts) between hunks
 *   {kind: 'hunk', index, old, new}       the start of hunk `index`
 *   {kind: 'line', type, old, new, text, words}  one diff line; `type` is ' ', '-' or '+'
 * `texts` is `{before, after}` as line arrays (null when not sent): without
 * them a gap is still a fold, it just cannot open.
 */
function walk(hunks, after, emit) {
  let old = 1, now = 1
  hunks.forEach((h, index) => {
    const gap = h.new - now
    if (gap > 0) emit({ kind: 'fold', old, new: now, count: gap })
    // A page that ends inside a hunk continues it: no new header.
    if (gap > 0 || index === 0 || h.old !== old) emit({ kind: 'hunk', index, old: h.old, new: h.new })
    old = h.old; now = h.new
    const words = new Map((h.words || []).map(([i, ranges]) => [i, ranges]))
    h.lines.forEach((line, i) => {
      const type = line[0]
      if (type === '\\') return
      const text = line.slice(1)
      if (type === ' ') emit({ kind: 'line', type, old: old++, new: now++, text, index })
      else if (type === '-') emit({ kind: 'line', type, old: old++, new: null, text, words: words.get(i), index })
      else emit({ kind: 'line', type, old: null, new: now++, text, words: words.get(i), index })
    })
  })
  if (after) {
    const rest = after.length - (now - 1)
    if (rest > 0) emit({ kind: 'fold', old, new: now, count: rest })
  }
}

/** Inline rows: one per line, in diff order. */
export function inline(hunks, after) {
  const out = []
  walk(hunks, after, row => out.push(row))
  return out
}

/**
 * Side-by-side rows: context lines on both sides; a run of removed lines
 * followed by added lines pairs up row by row, the longer side over blanks.
 */
export function sideBySide(hunks, after) {
  const out = []
  let dels = [], adds = []
  const flush = () => {
    for (let i = 0; i < Math.max(dels.length, adds.length); i++)
      out.push({ kind: 'pair', left: dels[i] || null, right: adds[i] || null, index: (dels[i] || adds[i]).index })
    dels = []; adds = []
  }
  walk(hunks, after, row => {
    if (row.kind === 'line' && row.type === '-') {
      if (adds.length) flush()
      dels.push(row)
    } else if (row.kind === 'line' && row.type === '+') adds.push(row)
    else {
      flush()
      out.push(row.kind === 'line' ? { kind: 'pair', left: row, right: row, index: row.index } : row)
    }
  })
  flush()
  return out
}

/** Unchanged lines of a fold, as context rows (old and new numbers advance together). */
export function unfold(fold, before, after) {
  return Array.from({ length: fold.count }, (_, i) => ({
    kind: 'line', type: ' ', old: fold.old + i, new: fold.new + i,
    text: after?.[fold.new + i - 1] ?? before?.[fold.old + i - 1] ?? '',
  }))
}
