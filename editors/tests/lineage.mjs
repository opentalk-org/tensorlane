// Exercise stored identities, rather than a graph made from the open buffer.
import assert from 'node:assert/strict'
import {execFileSync} from 'node:child_process'
import {mkdtemp,writeFile,rm} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {resolve,join} from 'node:path'
import {localClient} from '../../ui/ide/client.js'
import {inspection} from '../../ui/ide/data.js'
const cwd=await mkdtemp(join(tmpdir(),'tensorlane-lineage-'))
const binary=resolve(process.argv[2]||'target/debug/tl')
const client=localClient(binary,cwd)
const main=join(cwd,'main.tlane')
const program=`from "ops.py" import expand
let samples = [-1,0,1,2]
let selected = sql\`SELECT value FROM \${samples} WHERE value >= 0\`
let expanded = expand(selected)
let both = [...expanded, ...expanded]
`
const ops=`def expand(v: int) -> list[int]:
    return [v * 10 + i for i in range(v)]
`
try {
  execFileSync('git',['init','-q'],{cwd})
  await writeFile(main,program)
  await writeFile(join(cwd,'ops.py'),ops)
  const table='main.tlane:both'
  const first=await client.execute('run',[table])
  assert.equal(first.status,'succeeded',JSON.stringify(first))
  const reader=inspection(client,first.commit)
  const rows=(await reader.request('rows',{table,limit:10})).rows
  assert.deepEqual(rows.map(r=>r.value),[10,20,21,10,20,21])
  const position=5,id=rows[position]._id
  const trace=async()=>reader.request('trace',{table,position,id})
  const result=await trace()
  assert.deepEqual(result.trace.map(t=>[t.kind,t.table,t.position]),[
    ['Stored output',table,5],
    ['Union input 2','main.tlane:expanded',2],
    ['Emission parent','main.tlane:selected',3],
    ['Filtered input','main.tlane:samples',3]
  ])
  const [out,expanded,selected,sample]=result.trace
  assert.notEqual(expanded.row_id,out.row_id)
  assert.notEqual(expanded.row_id,selected.row_id)
  assert.equal(selected.row_id,sample.row_id)
  assert.equal(selected.emission,1)
  assert.equal(selected.values.value,2)
  assert.equal(selected.python.call,'expand(2)')
  const output=execFileSync(process.env.TL_WORKER_PYTHON||'python3',
    ['-c',selected.python.code+'print(result[1])'],{cwd,encoding:'utf8'})
  assert.equal(Number(output),rows[position].value)
  await assert.rejects(reader.request('trace',{table,position,id:expanded.row_id}),/identity/)
  const head=await reader.request('trace',{table,position:0,id:rows[0]._id})
  assert.equal(head.trace[1].kind,'Union input 1')
  assert.equal(head.trace[2].emission,0)
  assert.equal(head.trace[2].position,2)
  await writeFile(join(cwd,'ops.py'),ops.replace('v * 10','v * 100'))
  const next=await client.execute('run',[table])
  assert.equal(next.status,'succeeded',JSON.stringify(next))
  assert.deepEqual(await trace(),result)
  await assert.rejects(inspection(client,first.commit,true).request('trace',{table,position,id}),/stale|changed/i)
  // Both outputs have the physical column "value". The graph and trace must
  // agree on the selected name and on the source argument of a keyword call.
  await writeFile(join(cwd,'ops.py'),`def bounds(x: int) -> tuple[int, int]:
    return x-1, x+1

def twice(x: int) -> int:
    return x*2

def split(x: int) -> tuple[list[int], list[int]]:
    return [x] * x, [x+100] * (3-x)
`)
  await writeFile(main,`from "ops.py" import bounds, twice, split
let samples = [1,2,3]
let (lower, upper) = bounds(samples)
let doubled = twice(x=upper)
let (left, right) = split(samples)
let total = sql\`SELECT sum(value) AS amount FROM \${samples}\`
`)
  const ports=await client.execute('run',['main.tlane'])
  assert.equal(ports.status,'succeeded',JSON.stringify(ports))
  const archive=inspection(client,ports.commit)
  async function path(name,i) {
    const table='main.tlane:'+name
    const row=(await archive.request('rows',{table,limit:10})).rows[i]
    return (await archive.request('trace',{table,position:row._pos,id:row._id})).trace
  }
  const doubled=await path('doubled',1)
  assert.deepEqual(doubled.map(t=>t.table),['main.tlane:doubled','main.tlane:upper','main.tlane:samples'])
  assert.equal(doubled[1].python.call,'twice(x=3)')
  const left=await path('left',2),right=await path('right',2)
  assert.deepEqual([left[1].position,left[1].emission],[1,1])
  assert.deepEqual([right[1].position,right[1].emission],[1,0])
  assert.equal((await path('left',1))[1].position,1)
  assert.equal((await path('right',1))[1].position,0)
  assert.equal((await path('total',0)).length,1)
  console.log('Verified filtered rows, expansions, repeated union, named ports, Python reproduction, pinned history and aggregate boundaries')
} finally {
  client.close()
  await rm(cwd,{recursive:true,force:true})
}
