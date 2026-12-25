// Reconnect without in-memory job history and inspect more runs than the sidebar retains.
import assert from 'node:assert/strict'
import {execFileSync} from 'node:child_process'
import {mkdtemp,writeFile,rm} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {resolve,join} from 'node:path'
import {localClient} from '../../ui/ide/client.js'

const cwd=await mkdtemp(join(tmpdir(),'tensorlane-failures-'))
const binary=resolve(process.argv[2]||'target/debug/tl')
const code=op=>writeFile(join(cwd,'ops.py'),'def score(x: int) -> int:\n    '+op+'\n')
const run=()=>client.execute('run',['main.tlane:scores'])
let client=localClient(binary,cwd)
try {
  execFileSync('git',['init','-q'],{cwd})
  await writeFile(join(cwd,'main.tlane'),'from "ops.py" import score\nlet samples = [1]\nlet scores = score(samples)\n')
  await code('raise ValueError("outside range")')
  const ids=[]
  for(let i=0;i<22;i++) {
    const result=await run()
    assert.equal(result.status,'failed')
    ids.push(result.run_id)
  }
  await code('return x + 1')
  const success=await run()
  assert.equal(success.status,'succeeded')
  client.close()
  client=localClient(binary,cwd)
  const head=await client.project()
  assert.equal(head.status.progress.run,success.run_id)
  const first=await client.failures()
  assert.equal(first.branch,'main')
  assert.equal(first.latest.run_id,ids.at(-1))
  assert.ok(first.next)
  const second=await client.failures('',first.next)
  assert.equal(second.latest,null)
  assert.equal(second.next,null)
  const all=[first.latest,...first.entries,...second.entries]
  assert.deepEqual(all.map(r=>r.run_id).sort(),[...ids].sort())
  for(const entry of all) {
    assert.equal(entry.status,'failed')
    assert.match(entry.error,/ValueError: outside range/)
    assert.doesNotMatch(entry.error,/Traceback/)
    assert.ok(Math.abs(Date.now()/1000-entry.created_at)<180)
  }
  for(const id of [ids[0],ids.at(-1)]) {
    const result=await client.failures(id.slice(0,20))
    assert.equal(result.latest,null)
    assert.deepEqual(result.entries.map(r=>r.run_id),[id])
    const saved=await client.failure(id)
    assert.equal(saved.node,(await client.status(id)).failed_node)
  }
  const other=localClient(binary,cwd,undefined,'different')
  try {
    const empty=await other.failures()
    assert.equal(empty.latest,null)
    assert.equal(empty.entries.length,0)
    assert.ok(empty.next)
    assert.equal((await other.failures('',empty.next)).entries.length,0)
    await assert.rejects(other.failures('',first.next))
  } finally {other.close()}
  await code('return x + 2')
  assert.equal((await run()).status,'succeeded')
  await assert.rejects(client.failures('',first.next))
  assert.equal((await client.failures()).latest.run_id,ids.at(-1))
  console.log('Reconnected after recovery, found all 22 failures, resolved archived operations and rejected stale and cross-branch cursors')
} finally {
  client.close()
  await rm(cwd,{recursive:true,force:true})
}
