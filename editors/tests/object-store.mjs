// Driven by object-store.py. Run each phase on a cold owner.
import assert from 'node:assert/strict'
import {localClient,commitPage} from '../../ui/ide/client.js'
import {inspection} from '../../ui/ide/data.js'

const [binary,store,phase,revision]=process.argv.slice(2)
const client=localClient(binary,process.cwd(),store)
const table='flow.tlane:out'
try {
  if(phase==='cached') {
    for(let i=0;i<41;i++) {
      const job=await client.execute('run',[table])
      assert.equal(job.status,'succeeded')
      assert.equal(job.leases,0)
    }
  } else if(phase==='history') {
    const data=await client.project()
    assert.equal(data.history.length,40)
    const page=commitPage(client,data.history)
    const next=await page.move('older')
    const entry=next.entries.find(h=>h.commit===revision)
    assert.ok(entry)
    assert.equal((await next.move('newer')).start,page.start)
    assert.equal((await client.status(entry.run_id)).git_sha,entry.git_sha)
    assert.ok((await client.tables(entry.commit)).names.includes(table))
    assert.ok((await client.sources(entry.run_id)).files.includes('leaf.py'))
    assert.match(await client.source(entry.run_id,'leaf.py'),/def add_three/)
    assert.equal((await client.failures()).entries.length,0)
    assert.equal((await client.plan(table)).nodes.find(n=>n.name===table).state,'Cached')
  } else if(phase==='compare') {
    const head=(await client.project()).history[0].commit
    assert.notEqual(head,revision)
    const diff=await inspection(client,head).compare(table,revision)
    assert.equal(diff.before,4)
    assert.equal(diff.after,4)
    assert.equal(diff.changes.find(c=>c.name==='value').status,'Unchanged')
  } else {
    assert.equal(phase,'grid')
    const page=await inspection(client,revision).request('rows',{table,limit:5,position:0})
    assert.deepEqual(page.rows.map(r=>r.value),[9,17,-5,27])
  }
} finally {client.close()}
