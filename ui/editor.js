// Portable client for trusted IDE hosts. Webviews only receive the graph projection.
import { connection } from './session.js'
import { actionBlocker } from './actions.js'

export function workbench(url, token, project = '') {
  const origin = new URL(url)
  const local = ['127.0.0.1', 'localhost', '[::1]'].includes(origin.hostname)
  if (origin.protocol !== 'https:' && !(origin.protocol === 'http:' && local))
    throw Error('Use HTTPS or a loopback Workbench URL')
  if (origin.username || origin.password || origin.search || origin.hash ||
      origin.pathname !== '/' || ['.', '..'].includes(project))
    throw Error('Supply the server origin alone and enter the token separately')
  const base = project ? '/v1/' + encodeURIComponent(project) + '/ui/' : '/api/'
  const { post, api } = connection(origin.origin + base, token)
  let current, pinned, loading, viewing, checking, deadline = 0, checkedAt
  const fresh = () => performance.now() < deadline && Math.abs(Date.now() - checkedAt) < 5000
  const snapshot = () => !pinned && fresh() ? current : undefined
  const samples = new Map()
  function cancel() {
    deadline = 0
    loading?.abort()
    viewing?.abort()
    samples.clear()
  }
  async function refresh(branch, commit) {
    cancel()
    const request = loading = new AbortController()
    const started = performance.now(), wall = Date.now()
    const timeout = setTimeout(() => request.abort(), 4000)
    try {
      const state = await post('state', { branch, commit }, request.signal)
      if (request.signal.aborted) return
      if ((branch && state.branch !== branch) || (commit && state.commit !== commit) ||
          !Array.isArray(state.nodes) || !Array.isArray(state.tables) || !state.branch ||
          (state.commit != null && typeof state.commit !== 'string'))
        throw Error('Invalid Workbench state')
      checkedAt = wall
      deadline = started + 5000
      pinned = Boolean(commit)
      current = state
      return state
    } finally {
      clearTimeout(timeout)
      if (loading === request) loading = undefined
    }
  }
  function link(table) {
    const target = new URL(origin)
    if (token && !project) target.searchParams.set('connect', 'local')
    if (project) target.searchParams.set('project', project)
    for (const [k,v] of Object.entries({ branch: current?.branch, commit: current?.commit, table }))
      if (v) target.searchParams.set(k, v)
    return target.href
  }
  // Refreshes are shared by all hover targets. Never use an expired value
  // as a fallback after an offline or failed validation.
  async function live() {
    if (pinned || !current || current.commit !== current.head) return
    if (fresh()) return current
    if (checking) return checking
    if (loading) return
    checking = refresh(current.branch).finally(() => { checking = undefined })
    return checking
  }
  async function preview(target, source, signal) {
    const state = snapshot()
    if (!verified(state, target, source)) return
    const table = target.key
    signal?.throwIfAborted()
    if (samples.has(table)) return select(samples.get(table), target.column)
    viewing?.abort()
    const request = viewing = new AbortController()
    const abort = () => request.abort()
    signal?.addEventListener('abort', abort, { once: true })
    const timer = setTimeout(abort, 750)
    try {
      const response = await api('rows', { method: 'POST', signal: request.signal,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ branch: state.branch, commit: state.commit, table,
          limit: 3, filter: '', jump: false, position: 0, desc: false }) })
      // A single cell can exceed an editor's entire memory budget.
      const decoder = new TextDecoder()
      let text = '', size = 0
      for await (const chunk of response.body) {
        size += chunk.length
        if (size > 65536) throw Error('Open the inspector for large values')
        text += decoder.decode(chunk, { stream: true })
      }
      request.signal.throwIfAborted()
      const page = JSON.parse(text + decoder.decode())
      if (snapshot() !== state || (page.commit != null && page.commit !== state.commit) ||
          (page.branch != null && page.branch !== state.branch) ||
          (page.table != null && page.table !== table) || !Array.isArray(page.columns) ||
          !Array.isArray(page.rows) || page.rows.length > 3) return
      // Only retain the bounded page. Choose columns on each hover, including
      // columns outside the first six, without another network request.
      if (samples.size >= 16) samples.delete(samples.keys().next().value)
      samples.set(table, page)
      return select(page, target.column)
    } finally {
      clearTimeout(timer)
      signal?.removeEventListener('abort', abort)
      if (viewing === request) viewing = undefined
    }
  }
  async function run(node, target, action, slice) {
    const state = current
    if (pinned || !state?.commit || !state.nodes.includes(node) || !node.tables.includes(target))
      throw Error('Refresh the active target')
    const reason = actionBlocker(node, action, state.head !== state.commit)
    if (reason) throw Error(reason)
    if (action === 'slice' && !(Number.isSafeInteger(slice) && slice > 0)) throw Error('Invalid slice')
    const extra = action === 'slice' ? { slice } : { keep: node.keep }
    return post('run', { branch: state.branch, commit: state.commit, target, ...extra })
  }
  async function request(route,payload,signal) {
    const data=current
    if(!data?.commit) throw Error('Select a stored Workbench snapshot')
    let response
    if(route==='media') {
      const {ticket,start,end}=payload
      if(!/^[a-zA-Z0-9_-]+$/.test(ticket)|| !Number.isSafeInteger(start) || !Number.isSafeInteger(end) ||
        start<0 || end<start || end-start>=(1<<20)) throw Error('Invalid media request')
      response=await api('media/'+ticket,{signal,headers:{Range:'bytes='+start+'-'+end}})
      if(response.status!==206) throw Error('Incomplete media response')
    } else {
      if(!['rows','sql','trace','diff'].includes(route)) throw Error('Invalid Workbench request')
      response=await api(route,{signal,method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({...payload,branch:data.branch,commit:data.commit})})
    }
    const chunks=[]
    let size=0
    for await(const part of response.body) {
      size+=part.length
      if(size>(route==='media'?1<<20:8<<20)) throw Error('Workbench result exceeds the preview limit')
      chunks.push(part)
    }
    if(data!==current) throw Error('Workbench snapshot changed')
    if(route==='media') return chunks.map(b=>Array.from(b,v=>v.toString(16).padStart(2,'0')).join('')).join('')
    const result=JSON.parse(await new Blob(chunks).text(),(_,v,ctx)=>{
      if(typeof v!=='number'|| !Number.isInteger(v) || Number.isSafeInteger(v)) return v
      if(!ctx?.source) throw Error('Integer exceeds host precision')
      return ctx.source
    })
    if((result.commit && result.commit!==data.commit)||(result.branch&&result.branch!==data.branch))
      throw Error('Wrong Workbench revision')
    return result
  }
  return { refresh, live, snapshot, link, preview, run, cancel, request, get state() { return current }, get checkedAt() { return checkedAt } }
}

function select({ columns, rows }, column) {
  if (column && !columns.includes(column)) return
  const names = column ? [column] : columns.slice(0, 6)
  if (!names.length || !names.every(name => typeof name === 'string')) return
  const sample = []
  for (const row of rows) {
    const cells = []
    for (const name of names) {
      if (!row || !Object.hasOwn(row, name)) return
      const value = row[name]
      // Do not display rounded integers, media tickets or object internals.
      if (value !== null && typeof value === 'object') continue
      if (typeof value === 'number' && (!Number.isFinite(value) ||
          (Number.isInteger(value) && !Number.isSafeInteger(value)))) continue
      cells.push([name, typeof value === 'string' && value.length > 80 ? value.slice(0, 80) + '…' : value])
    }
    if (!cells.length) return
    sample.push(Object.fromEntries(cells))
  }
  return sample
}

// Index each immutable reply once for the Explorer, lenses and hovers.
const indexes = new WeakMap()
function nodes(state) {
  if (!indexes.has(state)) indexes.set(state, new Map(state.nodes.map(node => [node.id, node])))
  return indexes.get(state)
}

// Link an archived version only when both the selected name and operation agree.
// A matching operation alone does not establish a cache hit on new data.
export function archived(state, id, key) {
  const node = state && nodes(state).get(id)
  return node?.tables?.includes(key) ? node : undefined
}

export { actionBlocker }

const complete = status => ['cached', 'succeeded', 'success'].includes(status)

// Strictly distinguish an archived snapshot from live editor data.
export function verified(state, target, source) {
  if (!target || !state?.commit || state.head !== state.commit ||
      !state.files?.some(f => f.path === target.file && f.text === source) ||
      !state.tables.some(t => t.name === target.key && !t.temp && (!t.node || t.node === target.id)
        && (t.status == null || complete(t.status))) ||
      !target.ops?.[target.id]) return
  for (const [id, hash] of Object.entries(target.ops)) {
    const node = nodes(state).get(id)
    if (!node || node.op_hash !== hash || !complete(node.status))
      return
  }
  if (!archived(state, target.id, target.key)) return
  const producer = target.producer ?? target.id
  if (target.ops[producer]) return nodes(state).get(producer)
}
