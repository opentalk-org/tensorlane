// Dependencies (Projects site): the projects of a `tl ui --scan` window as
// nodes and their `[deps]` as edges, laid out by the lineage graph's ELK
// worker. An edge shows its pinned revision, "behind" when the lock trails
// the upstream checkout's head and "dev" while tl.local.toml overrides it.
// Only projects joined by a dependency are drawn; the rest are counted in the
// view bar. Clicking an edge lists the tables imported across it in a dialog;
// clicking a project opens it; Impact plans its consumers against its checkout.
import { h, s, icon, mount, loading, empty, failure } from '../../lib/h.js'
import { scope } from '../../lib/life.js'
import { short } from '../../lib/format.js'
import { elk } from '../../graph/layout.js'
import { projectUrl } from '../../shell/projects.js'
import { depMap, currentProject, importedTables, pinned, trails } from './model.js'
import { NotFound } from '../../sdk/index.js'
import { showImpact } from './impact.js'
import { dialog } from '../../shell/dialog.js'

const HEIGHT = 58, MIN_WIDTH = 170, PAD = 28
let ruler = null
/** Text width in px for a CSS font shorthand. */
function measure(text, font) {
  ruler ??= document.createElement('canvas').getContext('2d')
  ruler.font = font
  return Math.ceil(ruler.measureText(text).width)
}
const ui = () => getComputedStyle(document.body).fontFamily
/** A card wide enough for its name and its one-line subtitle. */
const widthOf = (name, sub = '', impact = false) => Math.max(MIN_WIDTH,
  measure(name, `600 13px ${ui()}`) + PAD,
  measure(sub, `11px ${ui()}`) + (impact ? 60 : 0) + PAD)
const subtitle = q => (q.used_by ? `used by ${q.used_by} project${q.used_by === 1 ? '' : 's'}` : 'no consumers')
  + (q.behind ? `, ${q.behind} pin${q.behind === 1 ? '' : 's'} behind` : '')
const labelWidth = e => measure(labelText(e), `11px ${getComputedStyle(document.documentElement).getPropertyValue('--mono') || 'monospace'}`)
  + 16 + (trails(e) ? 24 + measure(behindText(e), `600 11px ${ui()}`) : 0)
const behindText = e => `${e.newer} ${e.newer === 1 ? 'commit' : 'commits'} behind`
const labelText = e => e.kind === 'dev' ? 'dev' : e.rev + (e.sha ? ' (' + short(e.sha).slice(0, 7) + ')' : ', unlocked')

/** The middle of a route's longest segment, where its label never meets a node. */
function middle(points) {
  let best = { length: -1, at: points[0] }
  for (let i = 1; i < points.length; i++) {
    const a = points[i - 1], b = points[i], length = Math.hypot(b.x - a.x, b.y - a.y)
    if (length > best.length) best = { length, at: { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 } }
  }
  return best.at
}

export function render(_tab, root) {
  const sc = scope()
  const canvas = h('div.dep-canvas')
  const counts = h('span.faint')
  mount(root, h('div.viewbar', counts,
    h('span.grow'), h('button.btn.ghost.icon', { title: 'Reload', onClick: () => paint(true) }, icon('refresh'))),
  h('div.dep-page', canvas))

  const paint = sc.latest(async ({ active }, fresh = false) => {
    mount(canvas, loading('Reading project dependencies…'))
    counts.textContent = ''
    let map
    try {
      map = await depMap(fresh)
    } catch (error) {
      if (!active()) return
      return mount(canvas, error instanceof NotFound
        ? empty('No project scan', '`tl ui --scan <dir>`')
        : failure(error, () => paint(true)))
    }
    if (!active()) return
    if (!map.edges.length) return mount(canvas, empty('No dependencies'))
    await draw(map, active)
  })

  async function draw(map, active) {
    // Upstreams outside the scan are nodes too, keyed by repository.
    // Only projects an edge touches: unconnected ones would bury the graph.
    const linked = new Set(map.edges.flatMap(e => [e.from, e.to].filter(Boolean)))
    const nodes = new Map(map.projects.filter(p => linked.has(p.name)).map(p => [p.name, { id: p.name, project: p, width: widthOf(p.name, subtitle(p), p.used_by > 0) }]))
    const target = e => e.to ?? 'git:' + e.git
    for (const e of map.edges) {
      if (!e.to && !nodes.has(target(e))) nodes.set(target(e), { id: target(e), external: e.git, width: widthOf(e.git.split('/').at(-1), 'outside this scan') })
    }
    const shown = [...nodes.values()].filter(n => !n.external).length, alone = map.projects.length - shown
    counts.textContent = `${shown} linked project${shown === 1 ? '' : 's'}` + (alone ? `, ${alone} without dependencies` : '')
    const edges = map.edges.map((e, i) => ({ ...e, id: 'e' + i, target: target(e) }))
    const graph = await elk({
      id: 'root',
      layoutOptions: { 'elk.algorithm': 'layered', 'elk.direction': 'RIGHT', 'elk.edgeRouting': 'ORTHOGONAL',
        'elk.layered.spacing.nodeNodeBetweenLayers': '48', 'elk.spacing.nodeNode': '40', 'elk.padding': '[top=30,left=30,bottom=30,right=30]',
        'elk.json.edgeCoords': 'ROOT' },
      // An edge points from the upstream to its consumer, as data flows.
      children: [...nodes.values()].map(n => ({ id: n.id, width: n.width, height: HEIGHT })),
      // Sized labels make the layout reserve room for them between layers.
      edges: edges.map(e => ({ id: e.id, sources: [e.target], targets: [e.from],
        // ELK places a label only when it has text; inline centres it on the wire.
        labels: [{ id: e.id + 'l', text: labelText(e), width: labelWidth(e), height: 20, layoutOptions: { 'elk.edgeLabels.inline': 'true' } }] })),
    })
    if (!active()) return
    const at = new Map(graph.children.map(c => [c.id, c]))
    const routes = new Map((graph.edges || []).map(e => {
      const sec = e.sections?.[0]
      return [e.id, sec ? [sec.startPoint, ...(sec.bendPoints || []), sec.endPoint] : []]
    }))
    const placed = new Map((graph.edges || []).flatMap(e => (e.labels || []).map(l => [e.id, { x: l.x + l.width / 2, y: l.y + l.height / 2 }])))
    const svg = s('svg', { class: 'dep-wires', width: graph.width, height: graph.height })
    const labels = h('div.dep-labels')
    for (const e of edges) {
      const points = routes.get(e.id)
      if (!points?.length) continue
      const behind = trails(e)
      const cls = ['dep-edge', pinned(e) ? 'pin' : 'dev', behind && 'behind'].filter(Boolean).join(' ')
      const pick = () => showEdge(e)
      svg.append(s('path', { class: cls, d: 'M' + points.map(p => `${p.x},${p.y}`).join('L'), onClick: pick }))
      const mid = placed.get(e.id) ?? middle(points)
      labels.append(h('button.dep-label', { class: cls, style: { transform: `translate(${mid.x}px, ${mid.y}px)` }, onClick: pick,
        title: `${e.from} imports @${e.alias} from ${e.git}` },
      labelText(e),
      behind && h('span.pill.behind', behindText(e))))
    }
    const here = currentProject()
    const cards = [...nodes.values()].map(n => {
      const p = at.get(n.id)
      const style = { transform: `translate(${p.x}px, ${p.y}px)`, width: n.width + 'px', height: HEIGHT + 'px' }
      if (n.external) return h('div.dep-node.external', { style, title: n.external }, h('strong', n.external.split('/').at(-1)), h('span.faint', 'outside this scan'))
      const { project: q } = n
      return h('div.dep-node', { style, class: q.name === here ? 'current' : '', title: q.error || 'Open ' + q.name,
        onClick: () => q.name !== here && location.assign(projectUrl(q.name)) },
      h('strong', q.name),
      h('span.dep-sub',
        h('span.faint', subtitle(q)),
        q.used_by > 0 && h('button.dep-impact', { title: `Plan the ${q.used_by} consumer(s) against ${q.name}'s checkout`,
          onClick: ev => { ev.stopPropagation(); showProject(q) } }, 'Impact')))
    })
    mount(canvas, h('div.dep-world', { style: { width: graph.width + 'px', height: graph.height + 'px' } }, svg, labels, cards))
  }

  async function showEdge(e) {
    const tables = h('div', loading('Reading the tables it imports…'))
    dialog(`${e.from} ← @${e.alias}`,
      h('dl.dep-facts',
        h('dt', 'Repository'), h('dd.mono', e.git),
        h('dt', 'Pinned'), h('dd.mono', e.rev, e.sha ? ` (${short(e.sha)})` : ' (not locked)'),
        h('dt', 'Status'), h('dd', e.kind === 'dev' ? 'dev: tl.local.toml overrides the pin with a local checkout'
          : { current: 'up to date', behind: `${e.newer} newer commit(s) upstream`, diverged: `diverged, ${e.newer} upstream commit(s) not pinned`,
            unknown: e.to ? 'the upstream checkout lacks the pinned commit' : 'upstream is outside this scan' }[e.lag] ?? 'pinned, not compared with its upstream'),
        e.store && [h('dt', 'Store'), h('dd', 'requires the upstream store')]),
      h('h4', 'Imported tables'), tables)
    try {
      const found = await importedTables(e.from, e.alias)
      mount(tables, found.tables.length ? h('ul.dep-tables', found.tables.map(t => h('li.mono', t))) : h('p.faint', found.note || 'None'),
        found.tables.length && found.note && h('p.faint', found.note))
    } catch (error) {
      mount(tables, failure(error, () => showEdge(e)))
    }
  }

  function showProject(q) {
    const body = h('div.dep-dialog')
    dialog('Impact of ' + q.name, body,
      h('div.row', h('span.grow'), h('button.btn.small', { onClick: () => location.assign(projectUrl(q.name)) }, 'Open ', q.name)))
    showImpact(body, q.name)
  }

  paint()
  return sc.dispose
}
