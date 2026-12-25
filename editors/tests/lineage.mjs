// Exercise stored identities, rather than a graph made from the open buffer.
import assert from 'node:assert/strict'
import {execFileSync} from 'node:child_process'
import {mkdtemp,writeFile,readFile,rm} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {resolve,join} from 'node:path'
import {localClient} from '../../ui/ide/client.js'
import {inspection} from '../../ui/ide/data.js'
import {invoices} from './columns.mjs'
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
  async function path(name,i,stage) {
    const table='main.tlane:'+name
    const row=(await archive.request('rows',{table,limit:10})).rows[i]
    return (await archive.request('trace',{table,position:row._pos,id:row._id,stage})).trace
  }
  const doubled=await path('doubled',1)
  assert.deepEqual(doubled.map(t=>t.table),['main.tlane:doubled','main.tlane:upper','main.tlane:samples'])
  assert.equal(doubled[1].python.call,'twice(x=3)')
  for(const [name,port,value] of [['lower','0',1],['upper','1',3]]) {
    const table='main.tlane:'+name
    const row=(await archive.request('rows',{table,limit:10})).rows[1]
    const {trace}=await archive.request('trace',{table,position:row._pos,id:row._id,column:'value'})
    assert.equal(trace[0].table,table)
    assert.equal(trace[0].port,port)
    assert.equal(trace[0].values.value,value)
    assert.equal(trace[1].python.call,'bounds(2)')
  }
  assert.equal(doubled[2].available,'bounds')
  const earlier=await path('doubled',1,2)
  assert.equal(earlier[1].available,'twice')
  assert.equal(earlier[1].values,undefined)
  assert.equal(earlier[2].python.call,'bounds(2)')
  await assert.rejects(path('doubled',1,3),/No verified inputs/)
  const left=await path('left',2),right=await path('right',2)
  assert.deepEqual([left[1].position,left[1].emission],[1,1])
  assert.deepEqual([right[1].position,right[1].emission],[1,0])
  assert.equal((await path('left',1))[1].position,1)
  assert.equal((await path('right',1))[1].position,0)
  assert.equal((await path('total',0)).length,1)
  // The failed consumer only reads port 1. Its archived source links must
  // not identify port 0 as a parent even if the workspace is now broken.
  const file=join(cwd,'ops.py')
  await writeFile(file,(await readFile(file,'utf8')).replace('return x*2','raise ValueError("outside range")'))
  const failed=await client.execute('run',['main.tlane:doubled'])
  assert.equal(failed.status,'failed')
  await writeFile(main,'let (wrong, names) = ')
  const operation=await client.failure(failed.run_id)
  assert.deepEqual(operation.bindings.map(b=>[b.name,b.output]),[['doubled',true],['upper',false]])
  assert.equal(operation.name,'twice')
  await invoices(cwd)
  const {commit}=await client.execute('run',['main.tlane'])
  const saved=inspection(client,commit)
  const bill='main.tlane:bill'
  const row=(await saved.request('rows',{table:bill,limit:10})).rows[1]
  const traceCell=(column,table=bill)=>saved.request('trace',{table,position:row._pos,id:row._id,column})
  const fee=await traceCell('fee')
  assert.deepEqual(fee.columns.sort(),['fee','id','price','qty'])
  assert.deepEqual(fee.trace[0].values,{_pos:1,_id:row._id,fee:12})
  assert.deepEqual(fee.trace[1].values,{_pos:1,_id:row._id,qty:4,price:8})
  assert.equal(fee.trace[1].python.call,'add(4, 8)')
  const execute=step=>execFileSync(process.env.TL_WORKER_PYTHON||'python3',
    ['-c',step.python.code+'print(result)'],{cwd,encoding:'utf8'}).trim()
  assert.equal(execute(fee.trace[1]),'12')
  const price=await traceCell('price')
  assert.equal(price.trace[1].python.call,'scale(4)')
  assert.notEqual(price.trace[0].op_hash,fee.trace[0].op_hash)
  assert.equal((await traceCell('qty')).trace.length,1)
  await assert.rejects(traceCell('qty','main.tlane:small'),/unknown trace column|not found|unknown column/i)
  await assert.rejects(client.inspect('SELECT * FROM "main.tlane:bill"',{
    commit,live:false,block:0,position:1,trace:false,trace_column:'fee'
  }),/requires a single row position/)
  await writeFile(main,'let bill = [0]')
  await writeFile(join(cwd,'invoice.py'),'raise AssertionError()\n')
  assert.deepEqual((await traceCell('fee')).trace,fee.trace)
  await writeFile(join(cwd,'cells.py'),`def to_bytes(x: int) -> bytes:
    return bytes([0, x, 255])

def checksum(data: bytes) -> int:
    return sum(data)

def encode(text: str, key: int) -> str:
    return f"{text}/{key}"

def total(nums: list[int]) -> int:
    return sum(nums)

def present(note: str | None) -> str:
    return note or "none"
`)
  await writeFile(main,`from "cells.py" import to_bytes, checksum, encode, total, present
let indexes = [5,6]
let encoded = to_bytes(indexes)
let checks = checksum(encoded)
let pair = [{text:"hi",idx:9007199254740993},{text:"ok",idx:12}]
let joined = encode(pair.text, pair.idx)
type Vector { nums: list[int], note: str? }
let vectors: Vector = [{nums:[5,9],note:none},{nums:[7,8],note:"ok"}]
let totals = total(vectors.nums)
let labels = present(vectors.note)
`)
  execFileSync(binary,['check','--codegen'],{cwd})
  const typed=await client.execute('run',['main.tlane'])
  assert.equal(typed.status,'succeeded',JSON.stringify(typed))
  const cells=inspection(client,typed.commit)
  async function replay(table) {
    const [row]=(await cells.request('rows',{table,limit:10})).rows
    const data=await cells.request('trace',{table,position:row._pos,id:row._id})
    assert.equal(execute(data.trace[1]),String(row.value))
    return data.trace[1].python.call
  }
  assert.match(await replay('main.tlane:checks'),/fromhex\("0005ff"\)/)
  assert.equal(await replay('main.tlane:joined'),'encode("hi", 9007199254740993)')
  assert.equal(await replay('main.tlane:totals'),'total([5, 9])')
  assert.equal(await replay('main.tlane:labels'),'present(None)')
  console.log('Verified column-specific projections, stage selection, hidden columns, 64-bit integers, bytes, nullable inputs and list cells')
  console.log('Verified filtered rows, expansions, repeated union, named ports on success and failure, Python reproduction, pinned history and aggregate boundaries')
} finally {
  client.close()
  await rm(cwd,{recursive:true,force:true})
}
