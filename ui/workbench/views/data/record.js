// Record card: one row of the open table or SQL result, every field on one line with the
// same component the grid cell uses (text wraps in full, images show larger).
// ‹ › step through rows, lineage loads on demand as one breadcrumb line.
import { h, icon, mount, loading } from '../../lib/h.js'
import { go } from '../../lib/store.js'
import { trace as traceOf } from '../../host.js'
import { count, short, tableName } from '../../lib/format.js'
import { cell, text, isMedia } from '../../grid/cells.js'
import { kindOf } from '../../media/load.js'
import { audioPlayer } from '../../media/audio.js'
import { imageViewer } from '../../media/image.js'
import { videoPlayer } from '../../media/video.js'
import { hexViewer } from '../../media/binary.js'

const json = v => JSON.stringify(v, (_, x) => typeof x === 'bigint' ? x.toString() : x, 2)

/** Load a row's lineage into `host` as one breadcrumb line, source first. Answers its `steps`, or the `error` that it shows. */
export async function lineageInto(host, target, onStep) {
  mount(host, loading())
  try {
    const d = await traceOf(target)
    const steps = [...d.trace].reverse()
    mount(host, steps.map((t, i) => [i > 0 && h('span.rec-arrow', '→'),
      h('button.rec-step', {
        title: [t.kind, ...Object.entries(t.values || {}).map(([k, v]) => `${k} = ${text(v).slice(0, 80)}`)].join('\n'),
        onClick: () => onStep(t),
      }, h('span', tableName(t.table) || short(t.node)), t.position != null && h('span.faint', '#' + count(t.position)))]),
    h('span.grow'), h('span.faint.mono', short(d.git_sha)))
    return { steps }
  } catch (e) {
    mount(host, h('span.err', e.message))
    return { error: e.message }
  }
}

/**
 * @param {{ row: Record<string, any>, column?: string, title: string, sub: string, columns: Array<{name: string, type?: string}>,
 *   table?: string | null, step: (dir: number) => void }} open
 *   `table` is the stored table the row belongs to; without one it has no lineage.
 * @param {() => void} close
 * @param {{ autoTrace?: boolean, onTrace?: (found: { loading?: boolean, steps?: any[], error?: string }) => void }} [options]
 *   `autoTrace` shows the lineage at once, and `onTrace` hears of it.
 */
export function record({ row, column, title, sub, columns, table, step }, close, { autoTrace = false, onTrace = () => {} } = {}) {
  const types = new Map(columns.map(c => [c.name, c.type]))
  const keys = Object.keys(row).filter(k => !k.startsWith('_'))
  const fields = [...columns.map(c => c.name).filter(n => n in row), ...keys.filter(k => !types.has(k))]
  const lineage = table && h('div.rec-lineage', h('button.rec-link', { onClick: () => trace() }, icon('trace', 'small'), 'Show lineage'))

  const trace = async () => {
    onTrace({ loading: true })
    onTrace(await lineageInto(lineage, { table, position: row._ordinal ?? row._pos, id: row._id,
    // System columns (`_id`, `_pos`) have no producer: trace the whole row.
    column: column?.startsWith('_') ? undefined : column },
    t => { close(); go.data(t.table) }))
  }
  if (autoTrace && lineage) trace()

  const body = h('div.rec-fields', fields.map(f => h('div.rec-f', { class: f === column ? 'on' : '' },
    h('span.rec-k', { title: types.get(f) || '' }, f), h('div.rec-v', value(row[f], types.get(f))))))
  requestAnimationFrame(() => body.querySelector('.rec-f.on')?.scrollIntoView({ block: 'nearest' }))
  return [
    h('div.rec-head',
      h('div.rec-nav', h('button.btn.ghost.icon', { title: 'Previous row', onClick: () => step(-1) }, icon('down', 'up')),
        h('button.btn.ghost.icon', { title: 'Next row', onClick: () => step(1) }, icon('down'))),
      h('strong', title), h('span.faint', sub),
      h('span.grow'),
      h('button.btn.ghost.small', { title: 'Copy the row as JSON', onClick: e => copyTo(e.currentTarget, json(row)) }, icon('copy', 'small'), 'JSON'),
      h('button.btn.ghost.icon', { title: 'Close (Esc)', onClick: close }, icon('x'))),
    body, lineage]
}

function value(v, type) {
  if (isMedia(v)) {
    const kind = kindOf(v)
    if (kind === 'audio') return audioPlayer(v)
    if (kind === 'image') return imageViewer(v)
    if (kind === 'video') return videoPlayer(v)
    if (kind === 'binary') return hexViewer(v)
  }
  if (typeof v === 'string' && (v.length > 40 || v.includes('\n'))) return h('div.rec-text', v)
  return cell(v, type)
}

function copyTo(el, s) {
  navigator.clipboard?.writeText(s)
  el.classList.add('copied')
  setTimeout(() => el.classList.remove('copied'), 900)
}
