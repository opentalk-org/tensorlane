// Run an actual temporary owner. A sample must never make the real run hit.
import assert from 'node:assert/strict'
import {execFileSync,spawn} from 'node:child_process'
import {once} from 'node:events'
import {createInterface} from 'node:readline'
import {existsSync} from 'node:fs'
import {mkdtemp,writeFile,readFile,readdir,rm} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {join,resolve} from 'node:path'
import {setTimeout as delay} from 'node:timers/promises'
import {scratch} from '../../ui/ide/scratch.js'
import {localClient} from '../../ui/ide/client.js'

const binary=resolve(process.argv[2]||'target/debug/tl')
const cwd=await mkdtemp(join(tmpdir(),'tl-source-'))
const temp=await mkdtemp(join(tmpdir(),'tl-temp-'))
process.env.TMPDIR=temp
const table='main.tlane:scores'
const client=localClient(binary,cwd)
const file=join(cwd,'main.tlane')
const program=`from "ops.py" import scale
let samples = [1,2,3,4,5,6,7,8]
let scores = scale(samples)
`
const ops=join(cwd,'ops.py')
const code=body=>writeFile(ops,'def scale(v: int) -> int:\n    '+body+'\n')
const git=(...args)=>execFileSync('git',args,{cwd,encoding:'utf8'})
const copies=async()=>(await readdir(temp)).filter(name=>name.startsWith('tl-preview-'))
let copy
try {
  git('init','-q')
  await writeFile(file,program)
  await code('return v * 3')
  git('add','ops.py')
  const index=git('ls-files','--stage')
  const open=()=>scratch(binary,cwd,undefined,table)
  copy=await open()
  assert.equal((await copies()).length,1)
  assert.equal(copy.plan.branch,'scratch')
  const {reader}=await copy.run()
  const page=await reader.request('rows',{table,limit:5,position:0})
  assert.deepEqual(page.rows.map(r=>r.value),[3,6,9,12,15])
  assert.equal(page.total,5)
  assert.deepEqual((await reader.request('sql',{sql:'SELECT count(*) AS n FROM "main.tlane:scores"'})).rows,[{n:5}])
  await assert.rejects(copy.run(),/Reopen/)
  await copy.close()
  assert.deepEqual(await copies(),[])
  assert.equal(existsSync(join(cwd,'.tensorlane')),false)
  assert.equal(git('for-each-ref'),'')
  assert.equal(git('ls-files','--stage'),index)
  assert.equal(await readFile(file,'utf8'),program)
  const real=await client.execute('run',[table])
  assert.equal(real.completed_rows,16)
  await code('raise ValueError("sample failed")')
  copy=await open()
  await assert.rejects(copy.run(),/sample failed/)
  assert.deepEqual(await copies(),[])
  assert.equal((await client.project()).refs[0].commit,real.commit)
  await code('import time\n    time.sleep(60)\n    return v')
  copy=await open()
  const root=join(temp,(await copies())[0])
  const observer=localClient(binary,root,join(root,'.tensorlane'),'scratch')
  const cancel=new AbortController()
  const stopped=assert.rejects(copy.run(cancel.signal),{name:'AbortError'})
  const start=Date.now()
  try {
    while(true) {
      const state=await observer.project()
      if(state.health.active_runs && Object.keys(state.status?.workers||{}).length) break
      assert(Date.now()-start<10000,'no preview worker assignment')
      await delay(50)
    }
  } finally {observer.close();cancel.abort()}
  await stopped
  assert(Date.now()-start<15000)
  assert.deepEqual(await copies(),[])
  assert.equal((await client.project()).refs[0].commit,real.commit)
  assert.equal(git('for-each-ref','--format=%(refname)','refs/tl/runs').trim().split('\n').length,1)
  // Simulate extension host death after a real worker has started. No
  // cancel command can arrive when the parent process has gone away.
  const child=spawn(binary,['__scratch',table],{cwd})
  const exited=once(child,'close')
  const [line]=await once(createInterface({input:child.stdout}),'line',{signal:AbortSignal.timeout(10000)})
  const orphan=JSON.parse(line).root
  const attached=localClient(binary,orphan,join(orphan,'.tensorlane'),'scratch')
  try {
    await attached.execute('run',[table,'--detach'])
    const deadline=Date.now()+10000
    while(!Object.keys((await attached.project()).status?.workers||{}).length) {
      assert(Date.now()<deadline)
      await delay(50)
    }
  } finally {attached.close();child.stdin.end()}
  const timer=setTimeout(()=>child.kill('SIGKILL'),15000)
  try {assert.deepEqual(await exited,[0,null])} finally {clearTimeout(timer)}
  assert.equal(existsSync(orphan),false)
  await writeFile(file,'external samples: { key id: int }\nlet scores = samples\n')
  await assert.rejects(open(),/saved version/)
  await writeFile(file,'from "ops.py" import scale\nexternal samples: { key id: int }\nlet scores = scale(samples.id)\n')
  await code('return v + 1')
  const append=ids=>JSON.parse(execFileSync(binary,['--json','edit','main.tlane:samples','append'],
    {cwd,encoding:'utf8',input:ids.map(id=>JSON.stringify({id})).join('\n')})).commit_id
  const commit=append([1,2,3,4,5,6,7,8])
  const pinned=()=>scratch(binary,cwd,null,table,undefined,{branch:'main',commit})
  const refs=git('for-each-ref')
  copy=await pinned()
  assert.equal(copy.source.commit,commit)
  const result=await copy.run()
  assert.deepEqual((await result.reader.request('rows',{table,limit:5,position:0})).rows.map(r=>r.value),[2,3,4,5,6])
  await copy.close()
  assert.equal(git('for-each-ref'),refs)
  assert.equal((await client.project()).refs[0].commit,commit)
  append([9])
  await assert.rejects(pinned(),/stale|changed/i)
  assert.deepEqual(await copies(),[])
  console.log('Preview passed inline and editable five-row samples, pinned commit, SQL, isolation, failure, cancellation, disconnected worker cleanup and rejection after branch drift')
} finally {
  await copy?.close()
  client.close()
  await rm(cwd,{recursive:true,force:true})
  await rm(temp,{recursive:true,force:true})
}
