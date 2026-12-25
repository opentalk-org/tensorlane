// Fleet & Workers: the coordinator's scheduler capacity, every node with its
// effective capacity and sampled usage, the run on the branch head and which
// nodes hold its leases, and each node's lease history (the `workers` table).
// Samples come from `db().resources()` every 5 s while Live polling is on; while
// a run is live each progress tick also carries a node sample (`run.live.nodes`).
import { h, icon, mount, empty, failure } from '../../lib/h.js'
import { state } from '../../lib/store.js'
import { scope, isAbort } from '../../lib/life.js'
import { sql, db, live } from '../../host.js'
import { count, bytes } from '../../lib/format.js'
import { subscribe } from '../runs/commits.js'
import { describes } from '../../lib/screen.js'
import { summary, activeRun } from './summary.js'
import { nodesTable } from './nodes.js'
import { onlineServicesTable, serviceFact, telemetryFacts } from './services.js'

const IDLE_MS = 5000
/** Each node's finished runs. The jobs table also has those that no loaded branch history lists. */
const LEASES = `SELECT w.id, w.leases, j.id AS run_id, j.status, j.branch, j.git_sha, j.run_message, j.commit_id AS "commit", j.started, j.finished
  FROM workers w JOIN jobs j ON w.job = j.id ORDER BY j.started DESC LIMIT 2000`
const clock = t => new Date(t).toLocaleTimeString([], { hour12: false })

export function render(_tab, root) {
  const sc = scope()
  const body = h('div.fleet-body')
  const stamp = h('span.fleet-stamp')
  const totals = h('span.faint')
  mount(root, h('div.viewbar', h('strong', 'Fleet'), totals, h('span.grow'), stamp,
    h('button.btn.ghost.icon#fleet-reload', { title: 'Sample now', onClick: () => sample() }, icon('refresh'))), body)

  // `resources`: last sample; `error`: last failed sample (the previous one stays shown).
  let resources = state.data?.resources ?? null, sampledAt = resources ? Date.now() : 0
  let error = null, history = null, historyError = null, cancelTick = () => {}
  // Telemetry and online services come from optional server routes; null
  // means the server did not answer them, so they stay hidden.
  let telemetry = null, services = null
  const open = new Set()   // node ids whose detail is expanded
  const rates = new Map()  // node id → {t, cpu, throttled, util, throttling}

  function measure(nodes, t) {
    // CPU use is the growth of sampled CPU time over wall time and capacity;
    // the first sample of a node has no rate.
    for (const [id, n] of Object.entries(nodes)) {
      const u = n.usage || {}, prev = rates.get(id)
      const next = { t, cpu: u.cpu_time_us, throttled: u.throttled_us, util: null, throttling: false }
      if (prev && t > prev.t && u.cpu_time_us != null && prev.cpu != null && n.cpu_millis) {
        next.util = Math.max(0, (u.cpu_time_us - prev.cpu) / ((t - prev.t) * n.cpu_millis))
        next.throttling = u.throttled_us != null && prev.throttled != null && u.throttled_us > prev.throttled
      }
      rates.set(id, next)
    }
  }

  const sample = sc.latest(async ({ signal, active }) => {
    if (state.view !== 'fleet' || !state.data) return
    try {
      const [r, telRes, svcRes] = await Promise.allSettled([
        db().resources(),
        db().telemetry(),
        db().services(),
      ])
      if (!active()) return
      telemetry = telRes.status === 'fulfilled' ? telRes.value : null
      services = svcRes.status === 'fulfilled' && Array.isArray(svcRes.value) ? svcRes.value
        : Array.isArray(telemetry?.services) ? telemetry.services : null
      if (r.status === 'fulfilled') accept(r.value)
      else { error = r.reason; paint() }
    } catch (e) {
      if (isAbort(e) || !active()) return
      error = e
      paint()
    }
  })
  function accept(r, t = Date.now()) {
    resources = r
    sampledAt = t
    error = null
    measure(r.nodes || {}, t)
    paint()
  }
  // Lease history changes only with a new commit, so it loads per data change.
  let leasesAt = null
  const leases = sc.latest(async ({ signal, active }) => {
    if (state.view !== 'fleet' || !state.data || leasesAt === state.data.head) return
    leasesAt = state.data.head
    try {
      const r = await sql(LEASES, { latest: true, signal })
      if (!active()) return
      history = r
      historyError = null
    } catch (e) { if (isAbort(e)) return; historyError = e; leasesAt = null }
    if (active()) paint()
  })

  function paint() {
    if (state.view !== 'fleet') return
    const running = live(state.run)
    mount(stamp, error ? h('span.fleet-stale', { title: error.message }, icon('alert'), h('span.fleet-err', 'sample failed: ', error.message), ', showing ', clock(sampledAt))
      : sampledAt ? [running && h('i.dot.running'), running ? 'live, ' : 'sampled ', clock(sampledAt)] : null)
    if (!resources) return mount(body, error ? failure(error, sample) : h('div.state', h('div.spinner')))
    const nodes = Object.entries(resources.nodes || {})
    const sum = k => nodes.reduce((a, [, n]) => a + (n[k] || 0), 0)
    totals.textContent = nodes.length
      ? `${count(nodes.length)} ${nodes.length === 1 ? 'node' : 'nodes'}, ${+(sum('cpu_millis') / 1000).toFixed(2)} cores, ${bytes(sum('ram_bytes'))} RAM`
        + (sum('gpu_millis') ? `, ${+(sum('gpu_millis') / 1000).toFixed(3)} GPU` : '')
      : ''
    mount(body, summary(resources, [serviceFact(services), ...telemetryFacts(telemetry)]), activeRun(resources),
      services?.length > 0 && onlineServicesTable(services, sample),
      nodes.length
        ? nodesTable(nodes, { rates, open, history, historyError, toggle: id => { open.has(id) ? open.delete(id) : open.add(id); paint() } })
        : h('div.fleet-empty', empty('No workers have joined',
          'Scheduling waits for capacity. Join a node with `tl node --join-token-file`, or start the project locally.')))
  }

  function onRun() {
    const nodes = state.run?.live?.nodes
    if (live(state.run) && nodes && Object.keys(nodes).length) accept({ ...resources, nodes,
      execution_slots: Object.values(nodes).reduce((a, n) => a + n.slots, 0),
      available_slots: Object.values(nodes).reduce((a, n) => a + n.available, 0) })
    else paint()
  }
  // Progress ticks refresh nodes only; this also refreshes coordinator health
  // (active runs and queries), so it runs during live runs too.
  function tick() {
    cancelTick()
    cancelTick = sc.timeout(() => {
      if (state.view === 'fleet' && state.live && !document.hidden) sample()
      tick()
    }, IDLE_MS)
  }
  sc.add(describes('fleet', { describe: () => ({ sampled: sampledAt ? new Date(sampledAt).toISOString() : null, open_nodes: [...open],
    nodes: Object.entries(resources?.nodes || {}).map(([node, n]) => ({ node, slots: n.slots, available: n.available, cpu_millis: n.cpu_millis, ram_bytes: n.ram_bytes, gpu_millis: n.gpu_millis })),
    errors: error ? [error.message] : [], loading: !resources && !error }) }))
  sc.on(['run'], onRun)
  sc.on(['data'], () => { sample(); leases() })
  sc.on(['view'], () => { if (state.view === 'fleet') { sample(); leases() } })
  sc.add(subscribe(paint))
  paint()
  sample()
  leases()
  tick()
  return sc.dispose
}
