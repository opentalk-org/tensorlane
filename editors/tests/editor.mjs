import assert from 'node:assert/strict'
import { once } from 'node:events'
import { createServer } from 'node:http'
import { mock } from 'node:test'
import * as shared from '../../ui/editor.js'
import { attach } from '../vscode/runtime.js'
import { syntax } from '../vscode/media/local.mjs'
import { displayNames, reason, volume } from '../../ui/ide/plan.js'
import { route, spaceArrows } from '../../ui/ide/wires.js'
import { model } from '../../ui/ide/topology.js'
import { createRequire } from 'node:module'
import { layoutDag } from '../../ui/ide/layout.js'

// Use the shipped ELK engine. One file can contain many independent chains.
const ELK=createRequire(new URL('../vscode/package.json',import.meta.url))('elkjs/lib/elk.bundled.js')
const pairs=Array.from({length:48},(_,i)=>({from:'source'+i,to:'target'+i}))
const blocks=pairs.flatMap(({from,to})=>[from,to].map(id=>({
  id,kind:'table',fileGroupId:'file:suite',columns:[],labelWidth:id.startsWith('source')?340:270
})))
const packed=await layoutDag(blocks,pairs,new ELK())
assert.equal(packed.groups.length,1)
assert(packed.bounds.height < 2*packed.bounds.width)
const placed=new Map(packed.nodes.map(n=>[n.id,n]))
for(const e of packed.edges) {
  const start=placed.get(e.from), end=placed.get(e.to)
  assert.equal(e.srcPortPos.x,start.x+start.w)
  assert.equal(e.dstPortPos.x,end.x)
  assert(start.w>=340)
}

// Producer order is arbitrary. Both output ports physically contain "value".
const scalar={name:'value',displayType:'float?'}
const pair={id:'pitch',name:'pitch_stats',tables:[],inputs:[],outputs:['value','value'],
  ports:{0:[{...scalar,binding:'minimum'}],1:[{...scalar,binding:'maximum'}]}}
const consumer={id:'limit',name:'limit',tables:[],ports:{'':[scalar]},outputs:['value'],
  inputs:[{id:pair.id,port:'1',ordinal:0,column:'value'},{id:pair.id,port:'0',ordinal:0,column:'value'}]}
const graph={nodes:[consumer,pair],file:'metrics.tlane',tables:[]}
const named=model(graph,new Set(),false)
assert.deepEqual(named.nodes[1].columns.map(c=>c.name),['minimum','maximum'])
assert.deepEqual(named.edges.map(e=>e.fromPort),['outCol:maximum','outCol:minimum'])
assert.deepEqual(named.edges.map(e=>e.title),['pitch_stats.maximum → limit','pitch_stats.minimum → limit'])
const anonymous=model({...graph,nodes:[{...pair,ports:{0:[scalar],1:[scalar]}}]},new Set(),true)
assert.deepEqual(anonymous.nodes[0].columns.map(c=>c.name),['Output 1','Output 2'])
assert.equal(named.nodes[0].columns[0].name,'value')
assert.equal(named.nodes[0].columns[0].type,'float?')
const outputs=model({...graph,nodes:[{...pair,ports:{0:[scalar],1:[scalar]}}],
  tables:['left','right'].map((name,i)=>({name:'metrics.tlane:'+name,row:{node:pair.id,port:String(i)},
    schema:[scalar],columns:{value:{node:pair.id,port:String(i),column:0}}}))},new Set(),true)
assert.deepEqual(outputs.nodes[0].columns.map(c=>[c.name,c.table,c.field]),[
  ['left','metrics.tlane:left','value'],['right','metrics.tlane:right','value']])

const wire=(points,positions=new Map())=>route({
  from:'src',to:'dst',routePoints:points.map(([x,y])=>({x,y}))
},positions)
assert.equal(wire([[0,0],[56,0]]).tips.length,1)
assert.match(wire([[0,0],[56,0]]).tips[0].transform,/rotate\(0\)/)
assert.match(wire([[0,0],[16,0],[16,80],[32,80]]).tips[0].transform,/rotate\(90\)/)
assert.match(wire([[0,90],[0,20]]).tips[0].transform,/rotate\(-90\)/)
assert.deepEqual(wire([[0,0],[0,0],[10,0]]).tips,[])
const long=wire([[1000,0],[0,0]])
assert.equal(long.tips.length,3)
assert(long.tips.every(t=>t.transform.endsWith('rotate(180)')))
const moved=wire([[0,0],[56,0]],new Map([['dst',{dx:-112,dy:0}]]))
assert.match(moved.path,/C/)
assert.deepEqual(moved.tips.map(t=>t.transform),['translate(-28 0) rotate(180)'])
const nearby=[0,5,20].map(y=>wire([[0,y],[120,y]]))
spaceArrows(nearby,new Set())
assert.deepEqual(nearby.map(e=>e.tips[0].hidden),[false,true,false])
spaceArrows(nearby,new Set([nearby[1]]))
assert.deepEqual(nearby.map(e=>e.tips[0].hidden),[true,false,true])

const names=displayNames(['graph/listening.tlane:ballots','graph/a.tlane:votes','graph/b.tlane:votes'].map(name=>({name})))
assert.equal(names('graph/listening.tlane:ballots'),'ballots')
assert.equal(names('graph/a.tlane:votes'),'a.tlane:votes')
assert.equal(reason({reasons:['UpstreamChanged','UpstreamChanged']}),'Upstream changed')
assert.equal(reason({reasons:['UpstreamChanged']},true),'')
assert.equal(reason({reasons:['OpCodeChanged','UpstreamChanged']},true),'Operation code changed')
assert.equal(volume({volume:{Dynamic:{blocked_by:['graph/a.tlane:votes','graph/b.tlane:votes']}}},names),
  'Waiting for a.tlane:votes, b.tlane:votes')

const { workbench, verified } = shared

const parser = await syntax()
const doc = { uri: 'file:///main.tlane', version: 1, getText: () => 'let a = [1]' }
const range = { start: {line: 0}, end: {line: 0} }
assert.deepEqual([...parser.tokens(doc, range)][0], [0, 0, 3, 1, 0])
doc.version++
doc.getText = () => 'let x = f(a,b cogroup by a.id == b.id)'
assert([...parser.tokens(doc, range)].some(([_, col, width]) => doc.getText().slice(col, col + width) === 'cogroup'))
const point = character => ({ line: 0, character })
const start = doc.getText().indexOf('cogroup')
doc.version++
doc.positionAt = point
doc.getText = () => 'let x = f(a,b group by a.id == b.id)'
parser.edit({ document:doc, contentChanges: [{ rangeOffset:start,rangeLength:2,text:'',
  range:{start:point(start),end:point(start+2)} }] })
assert([...parser.tokens(doc, range)].some(([_, col, width]) => doc.getText().slice(col, col + width) === 'group'))
const reopened = { ...doc, getText:()=>'// reopened' }
assert.equal([...parser.tokens(reopened,range)][0][3],2)
const projection = 'let pick = omit(rows) pick { pick, omit } omit { omit }'
const fields = { ...doc, getText: () => projection }
const roles = [...parser.tokens(fields, range)]
  .map(([, col, width, kind]) => [projection.slice(col, col + width), kind])
  .filter(([name]) => name === 'pick' || name === 'omit')
const keyword = 1, property = 7, call = 8, table = 10
assert.deepEqual(roles, [
  ['pick', table], ['omit', call], ['pick', keyword], ['pick', property],
  ['omit', property], ['omit', keyword], ['omit', property]
])
const spread = 'let x = [...a, ...b] pick { id, aug, text }'
const marker = spread.indexOf('aug') + 3
const union = { ...doc, getText: () => spread }
const operator = 5
const augTokens = () => [...parser.tokens(union, range)]
  .map(([, col, width, kind]) => [union.getText().slice(col, col + width), kind])
  .filter(([name]) => name === 'aug' || name === '?')
assert.deepEqual(augTokens(), [['aug', property]])
union.version++
union.getText = () => spread.slice(0, marker) + '?' + spread.slice(marker)
parser.edit({ document: union, contentChanges: [{ rangeOffset: marker, rangeLength: 0, text: '?',
  range: { start: point(marker), end: point(marker) } }] })
assert.deepEqual(augTokens(), [['aug', property], ['?', operator]])
parser.dispose()

assert.throws(() => workbench('http://untrusted.invalid', 'secret'))
assert.throws(() => workbench('https://host/#token=123', 'secret'))
const target = { file: 'p.tlane', key: 'p.tlane:out', id: 'row', ops: { row: 'row-hash', col: 'value-hash' } }
const text = 'let out = input extend { v = f(input.x) }'
const state = {
  files: [{path: 'p.tlane', text}], head: 'a', branch: 'main', commit: 'a',
  tables: [{ name: target.key }], nodes: [
    {id: 'row', op_hash: 'row-hash', status: 'cached', tables: [target.key], kind: 'Input'},
    {id: 'col', op_hash: 'value-hash', status: 'succeeded', tables: [target.key], kind: 'Compute',
      shape: 'Map1To1', keep: 'ops.py:f'}
  ]
}
assert.equal(verified(state, target, text), state.nodes[0])
assert(!verified(state, target, text + ' // changed'))
assert(!verified({...state, head: 'b'}, target, text))
assert(!verified({...state, tables: [{name:target.key,status:'partial'}]}, target, text))
assert(!verified({...state, tables: [{name:target.key,temp:true}]}, target, text))
assert.equal(new URL(workbench('https://host','secret').link()).search, '?connect=local')
assert(!verified(state, {...target, ops: {...target.ops, col:'other'}}, text))
for (const status of ['stale','running','failed','partial','pending',undefined]) {
  const snapshot = structuredClone(state)
  snapshot.nodes[1].status = status
  assert(!verified(snapshot, target, text))
}
const requests = []
let values = { columns: ['v'], rows: [{v: 42}] }
let offline = false
const server = createServer(async (req, res) => {
  assert.equal(req.headers.authorization, 'Bearer token')
  let data = ''
  for await (const chunk of req) data += chunk
  const body = JSON.parse(data)
  requests.push(body)
  assert.ok(req.url.startsWith('/v1/demo/ui/'))
  if (req.url.endsWith('/state')) {
    if (offline) { res.writeHead(503); res.end('offline'); return }
    res.end(JSON.stringify(state))
  } else if (req.url.endsWith('/rows')) {
    assert.equal(body.limit, 3)
    assert.equal(body.commit, state.commit)
    assert.equal(body.branch, 'main')
    if (values === null) return server.emit('stalled')
    res.end(JSON.stringify(values))
  } else if (req.url.endsWith('/run')) {
    assert.equal(body.commit, state.head)
    assert.equal(body.keep, 'ops.py:f')
    res.end('{"run_id":"job"}')
  } else assert.fail(req.url)
})
server.listen(0, '127.0.0.1')
await once(server, 'listening')
const origin = 'http://127.0.0.1:' + server.address().port
const host = workbench(origin, 'token', 'demo')
try {
  assert.equal(await host.preview(target,text), undefined)
  await host.refresh('main','a')
  assert.equal(await host.live(), undefined)
  assert.equal(await host.preview(target,text), undefined)
  await host.refresh('main')
  assert.equal(await host.preview(target, 'edited'), undefined)
  assert.equal(requests.length, 2)
  assert.deepEqual(await host.preview(target,text), [{v:42}])
  assert.deepEqual(await host.preview(target,text), [{v:42}])
  assert.equal(requests.length, 3)
  assert.equal((await host.run(host.state.nodes[1],target.key,'keep')).run_id,'job')
  await assert.rejects(host.run(host.state.nodes[0],target.key,'keep'))
  state.head = state.commit = 'b'
  values = {columns:['v'],rows:[{v:43}]}
  host.cancel()
  const before=requests.length
  await Promise.all([host.live(), host.live()])
  assert.equal(requests.length, before+1)
  assert.deepEqual(await host.preview(target,text), [{v:43}])
  values = {columns:['a','b','c','d','e','f','v'], rows:[{a:null,b:0,c:'no',d:true,e:{token:'hidden'},f:1e20,v:0}]}
  await host.refresh('main')
  assert.deepEqual(await host.preview(target,text),[{a:null,b:0,c:'no',d:true}])
  const seen = requests.length
  assert.deepEqual(await host.preview({...target,column:'v'},text),[{v:0}])
  assert.equal(await host.preview({...target,column:'e'},text),undefined)
  assert.equal(await host.preview({...target,column:'missing'},text),undefined)
  assert.equal(requests.length,seen)
  // Keep the HTTP deadlines real while advancing the two freshness clocks independently.
  const start = performance.now(), checked = Date.now()
  let elapsed = 0, wall = 0
  mock.method(performance, 'now', () => start + elapsed)
  mock.method(Date, 'now', () => checked + wall)
  try {
    const snapshot = await host.refresh('main')
    assert.deepEqual(await host.preview(target,text), [{a:null,b:0,c:'no',d:true}])
    const beforeExpiry = requests.length
    elapsed = wall = 4999
    assert.equal(host.snapshot(), snapshot, 'must stay fresh before the deadline')
    for (const [clock, monotonic, delta] of [
      ['monotonic', 5000, 0],
      ['wall forward', 0, 5000],
      ['wall backward', 0, -5000],
      ['both', 5050, 5050],
    ]) {
      elapsed = monotonic
      wall = delta
      assert.equal(host.snapshot(), undefined, clock + ' expiry')
      assert.equal(await host.preview(target,text), undefined, clock + ' preview')
    }
    assert.equal(requests.length, beforeExpiry)
    offline = true
    await assert.rejects(host.live())
    assert.equal(await host.preview(target,text), undefined)
  } finally {
    mock.restoreAll()
  }
  offline = false
  await host.refresh('main')
  values = {...values,commit:'a'}
  assert.equal(await host.preview(target,text), undefined)
  values = {columns:['v'],rows:[{v:'x'.repeat(65537)}]}
  await assert.rejects(host.preview(target,text), /large values/)
  values = null
  const blocked = host.preview(target,text)
  await once(server,'stalled')
  host.cancel()
  await assert.rejects(blocked, {name:'AbortError'})
  state.head = 'c'
  await host.refresh('main','b')
  await assert.rejects(host.run(host.state.nodes[1],target.key,'keep'))
  assert.equal(await host.preview(target,text), undefined)
  assert.equal(await host.live(), undefined)
  assert(!host.link(target.key).includes('token'))
  // Drive the editor-facing hover through a real HTTP connection.
  state.head = state.commit = 'c'
  state.nodes[0].recompute_rows = 91
  state.nodes[1].recompute_rows = 4
  values = {columns:['v'],rows:[{v:44}]}
  const answers = [origin, 'demo', 'token']
  const folder = { uri: 'file:///projects' }
  const root = { fsPath: '/projects/repo', toString: () => 'file:///projects/repo' }
  const file = { uri:'file:///projects/repo/p.tlane', version:1, getText:() => text }
  let allowRows = false
  const vscode = {
    window: { showInputBox: () => answers.shift() },
    workspace: { textDocuments:[file, {uri:'file:///projects/repo2/p.tlane', isDirty:true}],
      getConfiguration:() => ({get: () => allowRows}) },
    MarkdownString: class {
      value = ''
      appendText(t) { this.value += t }
      appendCodeblock(code) { this.sample = code }
    },
    Hover: class { constructor(md) { this.md = md } }
  }
  const client = {
    getFeature: () => undefined,
    sendRequest: async () => ({ ...target, column:'v', producer:'col' })
  }
  const editor = attach(vscode,folder,'tl',client,shared,{ fire() {} },root)
  const hover = () => editor.hover(file,point(1),{onCancellationRequested:() => ({dispose(){}})})
  assert.equal(await hover(),undefined)
  await editor.connect()
  const meta = await hover()
  assert.match(meta.md.value, /main@c · succeeded · 4 to recompute/)
  assert.equal(meta.md.sample,undefined)
  allowRows = true
  assert.deepEqual(JSON.parse((await hover()).md.sample),[44])
  file.isDirty = true
  assert.equal(await hover(),undefined)
  file.isDirty = false
  editor.invalidate()
  values = null
  const inflight = hover()
  await once(server,'stalled')
  file.version++
  editor.invalidate()
  assert.equal(await inflight,undefined)
  editor.dispose()
} finally {
  host.cancel()
  server.closeAllConnections()
  server.close()
}
console.log('Local highlighting, authorization, head changes, bounded previews and cancellation passed')
