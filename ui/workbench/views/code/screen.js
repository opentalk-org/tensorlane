// A source tab for `tl ui state`: the lines on screen, the marked ones and
// the compiler's problems.
import { state } from '../../lib/store.js'
import { clip } from '../../lib/screen.js'

export function describeCode(code, path, problems, full) {
  const lines = [...code.querySelectorAll('.ln:not(.xln)')], box = code.closest('.codewrap').getBoundingClientRect()
  const number = el => Number(el.dataset.line) + 1
  const seen = lines.filter(el => { const r = el.getBoundingClientRect(); return r.bottom > box.top + 4 && r.top < box.bottom - 4 })
  const marked = lines.filter(el => el.classList.contains('sel')), jump = state.flash?.path === path ? state.flash.line + 1 : null
  const text = el => el.querySelector('.tx').textContent
  return { file: path, lines: seen.length ? `${number(seen[0])}-${number(seen.at(-1))} of ${lines.length}` : null,
    marked: marked.length ? marked.length > 1 ? `${number(marked[0])}-${number(marked.at(-1))}` : String(number(marked[0])) : null,
    problems: problems.map(p => `${p.severity === 1 ? 'error' : 'warning'} line ${p.range.start.line + 1}: ${p.message}`),
    missing: !lines.length ? code.querySelector('.state') && !code.querySelector('.spinner') ? `${path} is not in this run` : null : jump > lines.length ? `${path} has ${lines.length} lines` : null,
    ...(full ? { text: clip(seen.map(el => `${number(el)}  ${text(el)}`).join('\n'), 40000) } : {}) }
}
