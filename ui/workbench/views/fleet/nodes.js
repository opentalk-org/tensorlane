// The node table: one row per worker node with capacity bars and the
// coordinator's view of it (lease state, last heartbeat or sample); a row
// expands to the runs it worked on, then the sampled counters the row leaves out.
import { h, icon } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { live } from '../../host.js'
import { count, bytes, short, ago, toEpochSeconds } from '../../lib/format.js'
import { rows, openRun } from '../runs/commits.js'
import { statusOf } from '../runs/graph.js'
import { meter, pair } from './meter.js'
import { duration, reading } from './summary.js'

const COLUMNS = ['Node', 'Health', 'Seen', 'Slots', 'CPU', 'Memory', 'Disk', 'GPU', 'VRAM', 'Payload I/O', 'Uploads', 'Leases', 'History']

/** `local-<store>` is the coordinator's own worker pool. */
const nodeName = id => id.startsWith('local-') ? ['local', short(id.slice(6))] : [id, null]

/** The coordinator's lease state of a live node: lost and drained nodes leave the list. */
const HEALTH = {
  ready: ['succeeded', 'At least one compute slot can take a lease'],
  busy: ['running', 'Every compute slot holds a lease'],
  closed: ['idle', 'No compute slot: scaled to zero, or too small for one default lease'],
}
/** GPU share in devices from thousandths of a device: 500 → "0.5 GPU". */
const gpus = millis => `${+(millis / 1000).toFixed(3)} GPU`
/** Seconds-level age of the coordinator's last heartbeat or sample. */
const seen = ms => ms ? duration(Math.max(0, Date.now() - ms)) + ' ago' : '—'
const VRAM_UNKNOWN = 'Not reported: the node has no GPU, or a device does not report its memory'

export function nodesTable(nodes, { rates, open, history, historyError, toggle }) {
  const running = live(state.run)
  const held = running ? state.run.workers || {} : {}
  const known = new Map(rows().map(c => [c.run_id, c]))
  const elapsed = state.run?.live?.elapsed_ms
  const active = running && { ...known.get(state.run.progress.run), elapsed, started: elapsed == null ? null : (Date.now() - elapsed) / 1000 }
  const byNode = new Map(nodes.map(([id]) => [id, active && held[id] ? [{ ...active, leases: held[id] }] : []]))
  for (const r of history?.rows || []) if (r.run_id !== active?.run_id) {
    byNode.get(r.id)?.push({ ...r, title: known.get(r.run_id)?.title || r.run_message || 'Run ' + short(r.run_id) })
  }
  return h('table.fleet-nodes',
    h('thead', h('tr', COLUMNS.map(c => h('th', c)))),
    h('tbody', nodes.map(([id, n]) => {
      const u = n.usage || {}, rate = rates.get(id)
      const [dot, meaning] = HEALTH[n.health] || ['failed', 'Unknown state ' + n.health]
      const [name, tag] = nodeName(id)
      const jobs = byNode.get(id)
      const isOpen = open.has(id)
      // Used = admission limit minus available memory (same basis as health); the
      // process's own resident size is in the tooltip.
      const ramUsed = Math.max(0, n.ram_bytes - (u.available_ram_bytes ?? n.ram_bytes))
      const diskUsed = Math.max(0, n.disk_bytes - (u.free_disk_bytes ?? n.disk_bytes))
      const busy = n.slots - n.available
      return [
        h('tr.fleet-node', { class: isOpen ? 'open' : '', 'data-node': id, onClick: () => toggle(id) },
          h('td.fleet-name', { title: id }, icon(isOpen ? 'down' : 'chevron', 'fleet-chev'), icon('server', 'fleet-srv'),
            h('span', name), tag && h('code.faint', tag)),
          h('td', { title: meaning },
            h('span.fleet-health.' + dot, h('i.dot.' + dot), n.health ?? '—')),
          h('td.num', { title: n.last_seen_ms ? 'Last heartbeat or sample at ' + new Date(n.last_seen_ms).toLocaleString() : 'Not reported' },
            seen(n.last_seen_ms)),
          h('td.fleet-cap', meter(busy, n.slots), h('span.num', `${count(busy)} / ${count(n.slots)}`)),
          h('td.fleet-cap', { title: rate?.util == null ? 'CPU use appears after a second sample' : `${Math.round(rate.util * 100)}% of ${n.cpu_millis / 1000} cores` },
            meter(rate?.util == null ? null : rate.util, rate?.util == null ? 0 : 1, true),
            h('span.num', rate?.util == null ? '' : `${Math.round(Math.min(1, rate.util) * 100)}%, `, `${+(n.cpu_millis / 1000).toFixed(2)} cores`)),
          h('td.fleet-cap', { title: `resident ${bytes(u.resident_bytes)}, host available ${bytes(u.available_ram_bytes)}, limit ${bytes(n.ram_bytes)}` },
            meter(ramUsed, n.ram_bytes, true), pair(ramUsed, n.ram_bytes, bytes)),
          h('td.fleet-cap', { title: `free ${bytes(u.free_disk_bytes)} of ${bytes(n.disk_bytes)}` },
            meter(diskUsed, n.disk_bytes, true), pair(diskUsed, n.disk_bytes, bytes)),
          h('td.num', { class: n.gpu_millis ? '' : 'faint', title: `${count(n.gpu_millis)} thousandths of a device` }, gpus(n.gpu_millis)),
          h('td.num', n.vram_bytes == null ? { class: 'faint', title: VRAM_UNKNOWN } : {}, bytes(n.vram_bytes)),
          h('td.num', h('span.faint', '↓ '), bytes(u.payload_read_bytes), h('span.faint', '  ↑ '), bytes(u.payload_written_bytes)),
          h('td.num', { class: u.queued_uploads ? 'warn' : u.pending_uploads ? '' : 'faint', title: 'pending / queued uploads' },
            `${count(u.pending_uploads ?? 0)} / ${count(u.queued_uploads ?? 0)}`),
          h('td.num', running ? h('b', { class: held[id] ? 'fleet-held' : 'faint' }, count(held[id] ?? 0)) : h('span.faint', '—')),
          h('td.num.faint', { title: `${count(jobs.reduce((a, j) => a + j.leases, 0))} leases over these runs` },
            history ? `${history.truncated ? '≥' : ''}${count(jobs.length)} ${jobs.length === 1 ? 'run' : 'runs'}` : '')),
        isOpen && h('tr.fleet-detail', h('td', { colSpan: COLUMNS.length }, detail(id, u, rate?.throttling, jobs, history, historyError))),
      ]
    })))
}

const counter = (key, v) => reading(v, /bytes$/.test(key) ? bytes : /_us$/.test(key) ? v => duration(v / 1000) : /_ms$/.test(key) ? duration : count)

/** Sampled counters that the node row already shows. */
const ROW = new Set(['available_ram_bytes', 'free_disk_bytes', 'payload_read_bytes', 'payload_written_bytes', 'pending_uploads', 'queued_uploads'])
/** The other counters by subject, in reading order. */
const GROUPS = [
  { cpu_time_us: 'CPU time', throttled_us: 'CPU throttled', resident_bytes: 'Worker memory' },
  { channel_read_bytes: 'Channel read', channel_written_bytes: 'Channel written' },
  { cache_read_bytes: 'Cache read', peer_cache_bytes: 'Peer cache' },
  { upload_wait_ms: 'Upload waiting', upload_time_ms: 'Upload sending' },
]
const NAMES = Object.assign({}, ...GROUPS)
/** A counter this page has no name for: `future_bytes` → "Future bytes". */
const words = key => { const w = key.replace(/_(us|ms)$/, '').replace(/_/g, ' '); return w[0].toUpperCase() + w.slice(1) }

/** What the row leaves out. The runs come first: they are what a node is opened for. */
function detail(id, u, throttling, jobs, history, error) {
  const others = Object.keys(u).filter(k => !NAMES[k] && !ROW.has(k))
  const read = keys => keys.filter(k => typeof u[k] === 'number').map(k => [NAMES[k] || words(k), k === 'throttled_us' && throttling
    ? h('span.num.warn', { title: 'Throttled since the last sample' }, duration(u[k] / 1000)) : counter(k, u[k])])
  return h('div.fleet-more',
    h('div.fleet-sub', error ? h('p.bad', error.message) : history && (jobs.length ? runsTable(jobs) : h('p.faint', 'No runs'))),
    h('div.fleet-side',
      readings('Usage', [...GROUPS.map(g => read(Object.keys(g))), read(others), nodeName(id)[1] ? [['Node ID', h('code', id)]] : []]),
      u.build_cache && readings('Build cache', [Object.entries(u.build_cache).map(([k, v]) => k === 'complete'
        ? ['Scan', v ? h('span.faint', 'complete') : h('span.warn', 'partial')]
        : [words(k), v > 0 && /^(invalid|missing)/.test(k) ? h('span.num.bad', count(v)) : counter(k, v)])])))
}

/** One value per name, with a rule between groups. */
const readings = (name, groups) => h('section.fleet-readings', h('h4', name),
  groups.filter(g => g.length).map(g => h('dl', g.map(([label, value]) => [h('dt', label), h('dd', value)]))))

/** Milliseconds from the start to the end of a run, or null while one is unknown. */
function took({ started, finished }) {
  const [from, to] = [toEpochSeconds(started), toEpochSeconds(finished)]
  return from == null || to == null ? null : (to - from) * 1000
}

/** Runs that held leases on this node: the active one, then newest first. */
const runsTable = jobs => h('table.fleet-runs', h('caption', 'Runs ', h('span.faint', count(jobs.length))),
  h('thead', h('tr', ['Run', 'Status', 'Branch', 'Commit', 'Started', 'Took', 'Leases'].map(c => h('th', c)))),
  h('tbody', jobs.map(run => {
    const status = statusOf(run)
    return h('tr', { onClick: () => openRun(run) },
      h('td', { title: `${run.title}\nrun ${run.run_id}` }, h('button.fleet-run-open', run.title)),
      h('td', h('span.fleet-health.' + status, h('i.dot.' + status), status)),
      h('td', { title: run.branch }, run.branch ?? '—'),
      h('td', h('code', short(run.git_sha) || '—')),
      h('td', run.started ? ago(run.started) : '—'),
      h('td.num', duration(run.active ? run.elapsed : took(run))),
      h('td.num', count(run.leases)))
  })))
