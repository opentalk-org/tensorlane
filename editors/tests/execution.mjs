// Run against the same installed Python worker and tl binary as the editor.
import assert from 'node:assert/strict'
import {execFileSync} from 'node:child_process'
import {mkdtemp,writeFile,rm} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {resolve,join} from 'node:path'
import {setTimeout as delay} from 'node:timers/promises'
import {localClient} from '../../ui/ide/client.js'
import {inspection} from '../../ui/ide/data.js'
import {indexPlan} from '../../ui/ide/plan.js'

const cwd=await mkdtemp(join(tmpdir(),'tensorlane-execution-'))
const binary=resolve(process.argv[2]||'target/debug/tl')
const table='main.tlane:scores'
const code=op=>writeFile(join(cwd,'ops.py'),'def score(x: int) -> int:\n    '+op+'\n')
const client=localClient(binary,cwd)
const read=async commit=>{
  const page=await inspection(client,commit).request('rows',{table,limit:10,position:0})
  return page.rows.map(r=>r.value)
}
async function run(cache) {
  const plan=await client.plan(table,{cache})
  return client.execute('run',[table,'--plan',plan.plan_hash,...(cache?['--cache',cache]:[])])
}
try {
  execFileSync('git',['init','-q'],{cwd})
  await writeFile(join(cwd,'main.tlane'),'from "ops.py" import score\nlet samples = [1,2,3,4,5]\nlet scores = score(samples)\n')
  await code('return x * 2')
  // The SQL node waits for a Python output that has never been produced.
  await writeFile(join(cwd,'report.tlane'),'import "main.tlane" as src\nlet report = sql`SELECT * FROM ${src.scores}`\n')
  const cold=await client.plan('report.tlane:report')
  assert.equal(cold.destination,null)
  assert.equal(cold.nodes.length,3)
  assert(cold.nodes.every(n=>n.state==='New' && !n.reasons.length),JSON.stringify(cold.nodes))
  const first=await run()
  assert.equal(first.status,'succeeded',JSON.stringify(first))
  assert.deepEqual(await read(first.commit),[2,4,6,8,10])
  await code('return x * 3')
  assert.equal(indexPlan(await client.plan(table)).labels.get(table).state,'Stale')
  const kept=await run('KEEP '+table)
  assert.equal(kept.completed_rows,0)
  assert.deepEqual(await read(kept.commit),[2,4,6,8,10])
  const refreshed=await run('REFRESH '+table+' WHERE _pos < 2')
  assert.equal(refreshed.completed_rows,2)
  assert.deepEqual(await read(refreshed.commit),[3,6,6,8,10])
  await code('raise ValueError("regression")')
  const failure=await run()
  assert.equal(failure.status,'failed')
  const info=await client.status(failure.run_id)
  assert.match(info.failed_node,/^[0-9a-f]{64}$/)
  assert.match(info.error.Runtime,/ValueError: regression .*Traceback .*ops\.py:2 in score/)
  assert.equal((await client.project()).refs[0].commit,refreshed.commit)
  await code('return x + 7')
  const retry=await client.execute('retry',[failure.run_id])
  assert.equal(retry.retry_of,failure.run_id)
  assert.equal(retry.status,'failed')
  assert.match(await client.source(retry.run_id,'ops.py'),/raise ValueError/)
  const recovery=await run()
  assert.deepEqual(await read(recovery.commit),[8,9,10,11,12])
  assert.deepEqual(await read(first.commit),[2,4,6,8,10])
  const other=localClient(binary,cwd,undefined,'experiment')
  try {
    const plan=await other.plan(table,{from:'main'})
    assert.equal(plan.seed,recovery.commit)
    assert.equal(plan.destination,null)
    assert.equal(plan.branch,'experiment')
  } finally {other.close()}
  await code('import threading\n    threading.Event().wait(45)\n    return x')
  const idle=await client.project()
  assert.deepEqual(idle.capacity,{execution:4,available:4,queries:8,available_queries:8})
  const pending=await client.execute('run',[table,'--detach'])
  const deadline=Date.now()+10000
  while(true) {
    const busy=await client.project()
    if(busy.capacity.available<busy.capacity.execution && Object.keys(busy.status.workers).length) {
      assert.equal(busy.capacity.available,3)
      assert.equal(busy.health.active_runs,1)
      break
    }
    if(Date.now()>deadline) assert.fail('No worker assignment observed')
    await delay(50)
  }
  assert.equal((await client.execute('cancel',[pending.run_id])).cancelled,true)
  const terminal=await client.status(pending.run_id)
  if(terminal.progress.state!=='Cancelled') {
    const {spawnSync}=await import('node:child_process')
    const done=spawnSync(binary,['--json','wait',pending.run_id,'--timeout','20s'],{cwd,encoding:'utf8',timeout:25000})
    assert.equal(JSON.parse(done.stdout).status,'cancelled')
  }
  const released=await client.project()
  assert.equal(released.capacity.available,idle.capacity.available)
  assert.equal(released.refs[0].commit,recovery.commit)
  console.log('Python execution, KEEP, REFRESH slice, failure, archived retry, recovery, branch seed and live slot capacity and run cancellation passed')
} finally {
  client.close()
  await rm(cwd,{recursive:true,force:true})
}
