// Full local owner, SQL worker and immutable catalog. No HTTP fixtures.
import assert from 'node:assert/strict'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { execFileSync } from 'node:child_process'
import { tmpdir } from 'node:os'
import { join,resolve } from 'node:path'
import {localClient} from '../../ui/ide/client.js'
import {inspection} from '../../ui/ide/data.js'
import {indexPlan, reusable, volume, liveTarget} from '../../ui/ide/plan.js'

const dir=await mkdtemp(join(tmpdir(),'tensorlane-editor-'))
const binary=resolve(process.argv[2]||'target/debug/tl')
const name='main.tlane:values'
const client=localClient(binary,dir)
const cmd=(...args)=>execFileSync(binary,['--json',...args],{cwd:dir,encoding:'utf8'})
const code=async n=>writeFile(join(dir,'main.tlane'),'let values = ['+Array.from({length:4250},(_,i)=>i+n).join(',')+']\n')
const run=async plan=>{
  const result=await client.execute('run',[name,'--plan',plan.plan_hash,'--detach'])
  const done=JSON.parse(cmd('wait',result.run_id))
  assert.equal(done.status,'succeeded')
  return done
}
try {
  execFileSync('git',['init','-q'],{cwd:dir})
  await code(0)
  assert.equal((await client.project()).status,null)
  const initial=await client.plan(name)
  assert.equal(initial.nodes[0].state,'New')
  assert.match(volume(initial.stages[0]),/≤ .* input rows/)
  const first=await run(initial)
  const cached=await client.plan(name)
  assert.equal(cached.cached,1)
  assert(reusable(indexPlan(cached).labels.get(name)))
  const read=inspection(client,first.commit,true)
  const q={table:name,limit:50,position:0}
  const page=await read.request('rows',q)
  assert.equal(page.total,4250)
  assert.equal(page.schema.find(c=>c.name==='value').type,'int')
  assert.deepEqual(page.rows.map(r=>r.value),Array.from({length:50},(_,i)=>i))
  const next=await read.request('rows',{...q,position:page.next})
  assert.equal(next.rows[0].value,50)
  const large=await read.request('rows',{...q,limit:250})
  assert.equal(large.rows.length,250)
  assert.equal((await read.request('rows',{...q,limit:250,position:large.next})).rows[0].value,250)
  const jump=await read.request('rows',{...q,jump:true,position:4100})
  assert.equal(jump.rows[0].value,4100)
  const trace=await read.request('trace',{table:name,position:4100,id:jump.rows[0]._id})
  assert.equal(trace.trace[0].values.value,4100)
  await assert.rejects(read.request('trace',{table:name,position:4100,id:'wrong'}),/identity/)
  const sort=await read.request('rows',{...q,filter:'value < 2400',desc:true,sort:'value'})
  assert.equal(sort.rows[0].value,2399)
  const second=await read.request('rows',{...q,filter:'value < 2400',desc:true,sort:'value',position:sort.next})
  assert.equal(second.rows[0].value,2349)
  const sql='SELECT * FROM "main.tlane:values"'
  await assert.rejects(read.request('sql',{sql}),/too large/)
  assert.equal((await read.request('sql',{sql:sql+' LIMIT 1'})).rows[0].value,0)
  await code(2)
  assert.match(await client.source(first.run_id,'main.tlane'),/^let values = \[0,1,2,/)
  await assert.rejects(client.source(first.run_id,'../main.tlane'))
  await assert.rejects(client.source(first.run_id,'.git/config'))
  const changed=await client.plan(name)
  assert(!reusable(indexPlan(changed).labels.get(name)))
  const t={name,row:{node:'id'},columns:{value:{node:'id'}}}
  assert.equal(liveTarget(indexPlan(changed),{tables:[t]},{id:'id',key:name}),undefined)
  await assert.rejects(run(cached))
  const later=await run(changed)
  await assert.rejects(read.request('rows',q),/PlanStale/)
  const historical=inspection(client,first.commit)
  assert.equal((await historical.request('rows',q)).rows[0].value,0)
  const latest=inspection(client,later.commit)
  assert.equal((await latest.request('rows',q)).rows[0].value,2)
  assert.equal((await latest.compare(name,first.commit)).changes[0].status,'Changed')
  assert.equal((await client.status(later.run_id)).progress.state.Succeeded,later.commit)
  assert.equal((await client.project()).history[1].commit,first.commit)
  const trial=JSON.parse(cmd('--branch','trial','run',name,'--from',first.commit,'-m','Branch test'))
  const history=await client.history(['trial','main'])
  // Both branches' runs, the shared root once.
  const commits=history.map(h=>h.commit)
  assert.equal(new Set(commits).size,commits.length)
  assert(commits.includes(first.commit) && commits.includes(trial.commit) && commits.includes(later.commit))
  const controller=new AbortController()
  const interrupted=latest.request('rows',q,controller.signal)
  controller.abort()
  await assert.rejects(interrupted,{name:'AbortError'})
  assert.equal((await latest.request('rows',q)).total,4250)
  if(process.platform==='linux') {
    // Stop only this fixture's owner via its private socket. A stale stream
    // must fail closed, then a later refresh can attach to a fresh owner.
    execFileSync('python3',['-c',`
import os, signal, socket, struct, select
with socket.socket(socket.AF_UNIX) as s:
    s.connect('.tensorlane/host.sock')
    pid, uid, _ = struct.unpack('3i', s.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))
    assert uid == os.geteuid()
    fd=os.pidfd_open(pid)
    assert os.path.samefile(f'/proc/{pid}/cwd',os.getcwd())
    signal.pidfd_send_signal(fd,signal.SIGTERM)
    assert select.select([fd],[],[],10)[0]
`],{cwd:dir})
    await assert.rejects(client.project())
    const restored=await client.project()
    assert.equal(restored.history[0].commit,later.commit)
    await assert.rejects(latest.request('rows',q))
    assert.equal((await latest.request('rows',q)).rows[0].value,2)
  }
  // Optional pre-v3 CLI for upgrade tests with a live, older store owner.
  if(process.argv[3]) {
    const store=join(dir,'old-store')
    const old=localClient(resolve(process.argv[3]),dir,store)
    const upgrade=localClient(binary,dir,store)
    try {
      const job=await old.execute('run',[name])
      assert.equal(job.status,'succeeded')
      await assert.rejects(upgrade.project(),/CLI upgrade.*60 seconds/)
      const unchanged=await old.project()
      assert.equal(unchanged.status.progress.run,job.run_id)
      assert.equal(unchanged.history.length,1)
      console.log('Upgrade reported incompatible owner and left its run history intact')
    } finally {old.close();upgrade.close()}
  }
  console.log('Live plans, execution, verified snapshots, cursors, history, trace, cancellation and reconnection passed')
} finally {
  client.close()
  await rm(dir,{recursive:true,force:true})
}
