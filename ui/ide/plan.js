// Public plan labels come from the owner. Never infer a cache decision from a hash.
export const reasons = {
  OpCodeChanged: 'Operation code changed', ArgsOrSqlChanged: 'Arguments or SQL changed',
  UpstreamChanged: 'Upstream changed', NewInputChunks: 'New input chunks',
  RefreshSlice: 'Refresh requested', PriorFailures: 'Previous failures',
  NonDeterministicActor: 'Nondeterministic actor', VolatileSql: 'Volatile SQL', RuntimeSecret: 'Reads a runtime secret',
  Evicted: 'Stored data evicted'
}
// `tl plan` says states in lowercase and reasons in words. Every view compares these names.
const STATES = { cached: 'Cached', completed: 'Cached', new: 'New', partial: 'Partial', stale: 'Stale' }
const CAUSES = {
  'code changed': 'OpCodeChanged', 'arguments or sql changed': 'ArgsOrSqlChanged', 'upstream changed': 'UpstreamChanged',
  'new input': 'NewInputChunks', refresh: 'RefreshSlice', 'earlier failures': 'PriorFailures',
  'nondeterministic actor': 'NonDeterministicActor', 'volatile sql': 'VolatileSql', evicted: 'Evicted', secret: 'RuntimeSecret'
}
/** A planner decision with the names above; one that is not known stays as it was said. */
export const decided = node => ({ ...node, state: STATES[node.state?.toLowerCase()] ?? node.state,
  reasons: (node.reasons || []).map(text => CAUSES[text.toLowerCase()] ?? text) })
/** A plan whose decisions all have those names. */
export const decidedPlan = plan => ({ ...plan, nodes: (plan.nodes || []).map(decided) })
export function reason(node,localOnly=false) {
  const text=[...new Set(node?.reasons)].filter(k=>!localOnly || k!=='UpstreamChanged').map(k=>reasons[k]||k)
  if(node?.failure) text.unshift('Run '+node.failure.slice(0,10)+' failed')
  return text.join(' · ')
}
// Preserve the full planner key for every action. Only qualify labels that collide.
export const bindingName = key => key.slice(key.lastIndexOf(':')+1)
export const fieldType = field => field.displayType || (typeof field.ty==='string'?field.ty.toLowerCase():'')
export function displayNames(nodes) {
  const symbols=new Set(), duplicates=new Set(), files=new Map()
  for(const {name} of nodes) {
    const symbol=bindingName(name)
    if(symbols.has(symbol)) duplicates.add(symbol)
    symbols.add(symbol)
    const tail=name.slice(name.lastIndexOf('/')+1)
    files.set(tail,(files.get(tail)||0)+1)
  }
  return name=>{
    const symbol=bindingName(name)
    if(!duplicates.has(symbol)) return symbol
    const tail=name.slice(name.lastIndexOf('/')+1)
    return files.get(tail)>1 ? name : tail
  }
}
export function volume(stage,label=bindingName) {
  const exact = stage?.volume?.Exact
  if (exact) return `≤ ${Number(exact.rows_upper_bound).toLocaleString()} input rows · ${exact.chunks} ${exact.chunks===1?'chunk':'chunks'}`
  const by = [...new Set(stage?.volume?.Dynamic?.blocked_by)]
  if(by.length>2) return 'Waiting for '+by.length+' inputs'
  return by.length ? 'Waiting for ' + by.map(label).join(', ') : 'Input size unknown'
}
export const stateOf = node => node?.failure || node?.reasons?.includes('PriorFailures') ? 'Failed' : node?.state
export const reusable = node => !node?.failure && node?.state === 'Cached' && !node.pending && !node.pruned && !node.reasons.length
export function indexPlan(plan) {
  const labels = new Map(), stages = new Map(), counts = new Map()
  for (const n of plan?.nodes || []) {
    const state = n.pruned ? 'Skipped' : stateOf(n)
    counts.set(state, (counts.get(state) || 0) + 1)
    for (const name of [n.name, ...n.outputs]) labels.set(name, n)
  }
  for (const s of plan?.stages || []) {
    const node = labels.get(s.name)
    if (!node) continue
    if (!stages.has(node)) stages.set(node, [])
    stages.get(node).push(s)
  }
  return { labels, stages, counts, summary: [...counts].map(([k,v]) => v + ' ' + k.toLowerCase()).join(' · ') }
}

export function linkGraph(graph, plan) {
  const { labels, stages } = indexPlan(plan)
  const byProducer = new Map()
  for (const table of graph.tables) {
    for (const [col,ref] of [['',table.row],...Object.entries(table.columns)]) {
      const key = table.name + (ref.node === table.row.node ? '' : '.' + col)
      const decision = labels.get(key)
      if (decision) byProducer.set(ref.node,decision)
    }
  }
  return graph.nodes.map(n => {
    const decision = byProducer.get(n.id)
    return { ...n, status: stateOf(decision)?.toLowerCase(), decision,
      reason: reason(decision), work: (stages.get(decision) || []).map(s=>volume(s)) }
  })
}
// A run can fail without advancing the head. Only attach it to the
// exact plan and the recorded assignment. Keep the planner decision intact.
export function withExecution(graph,plan,job) {
  if(!job || job.plan_hash!==plan.plan_hash || job.branch!==plan.branch) return plan
  const p=job.progress
  const status=typeof p.state==='string'?p.state:Object.keys(p.state)[0]
  const execution={run:p.run,status,completed:p.completed_rows}
  if(status!=='Failed' || !job.failed_node) return {...plan,execution}
  const failed=linkGraph(graph,plan).find(n=>n.id===job.failed_node)?.decision
  const nodes=plan.nodes.map(n=>n===failed?{...n,failure:p.run}:n)
  return {...plan,nodes,execution}
}
export function liveTarget(index, graph, target) {
  const table = graph.tables.find(t => t.name === target.key)
  if (!table || table.temp || table.row.node !== target.id) return
  const columns = target.column ? [target.column] : Object.keys(table.columns)
  const needs = new Set([target.key])
  for (const col of columns) {
    const ref = table.columns[col]
    if (!ref || (target.column && ref.node !== target.producer)) return
    if (ref.node !== table.row.node) needs.add(target.key + '.' + col)
  }
  if (![...needs].every(name => reusable(index.labels.get(name)))) return
  return table
}
export const quote = name => '"' + name.replaceAll('"','""') + '"'
export function peek(table, column) {
  const names = column ? [column] : table.schema.map(f => f.name).slice(0,6)
  return 'SELECT ' + names.map(quote).join(', ') + ' FROM ' + quote(table.name) + ' LIMIT 5'
}

// Group the owner's decisions for review. A downstream-only change has no
// local source diff. Preserve the operation key even for a column or a port.
export function planChanges({graph,plan,nodes}) {
  const byDecision=new Map(nodes.map(n=>[n.decision,n]))
  const tables=new Map(graph.tables.map(t=>[t.name,t]))
  const items=[]
  for(const decision of plan.nodes) {
    const state=stateOf(decision)
    if(decision.pruned || state==='Cached') continue
    const node=byDecision.get(decision)
    const group=['Failed','Partial','New'].includes(state)?state:
      decision.reasons.includes('UpstreamChanged')?'Downstream':'Changes'
    const table=tables.get(decision.name)||node?.tables.map(k=>tables.get(k)).find(t=>t&&!t.temp)
    items.push({decision,group,node,table,file:table?.file||node?.path||graph.file})
  }
  return items
}

export function badge(node,compact=false) {
  const state=stateOf(node)
  if(!state) return ''
  if(node.pruned && state==='Cached') return '○ skipped'
  const label=({Cached:'✓ cached',Stale:'⟳ stale',New:'✦ new',Failed:'× failed',Partial:'◐ partial'})[state]||state
  if(compact || state!=='Stale') return label
  const cause=node.reasons.includes('OpCodeChanged')?'op changed':node.reasons.includes('ArgsOrSqlChanged')?
    'recipe changed':node.reasons.includes('UpstreamChanged')?'upstream changed':''
  return cause?label+' ('+cause+')':label
}
