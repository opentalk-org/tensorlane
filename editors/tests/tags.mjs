// Real catalog, owner and editor session. The old name must survive a rename.
import assert from 'node:assert/strict'
import {mkdtemp, writeFile, rm} from 'node:fs/promises'
import {execFileSync} from 'node:child_process'
import {tmpdir} from 'node:os'
import {join,resolve} from 'node:path'
import {localClient} from '../../ui/ide/client.js'
import {inspection} from '../../ui/ide/data.js'

const cwd=await mkdtemp(join(tmpdir(),'tensorlane-tags-'))
const client=localClient(resolve(process.argv[2]||'target/debug/tl'),cwd)
const source=code=>writeFile(join(cwd,'main.tlane'),code+'\n')
try {
  execFileSync('git',['init','-q'],{cwd})
  await source('let original = [7, 9]')
  await writeFile(join(cwd,'original.py'),'def identity(x: int) -> int: return x\n')
  await writeFile(join(cwd,'notes.txt'),'irrelevant')
  const first=await client.execute('run',['main.tlane'])
  const {commit,run_id}=first
  assert.equal((await client.status(run_id)).progress.state.Succeeded,commit)
  assert.deepEqual((await client.tags()).entries,[])
  const tag='baselines/v1.0'
  await assert.rejects(client.createTag('bad name',commit,run_id),/tag name/)
  assert.equal((await client.createTag(tag,commit,run_id)).applied,true)
  await assert.rejects(client.createTag(tag,commit,run_id),/already exists/)
  const page=await client.tags()
  const pin=page.entries[0]
  assert.equal(pin.name,tag)
  assert.equal(pin.run_id,run_id)
  assert.equal(pin.commit,commit)
  assert.deepEqual((await client.tags([tag,page.version])).entries,[])
  await rm(join(cwd,'original.py'))
  await source('let renamed = [11, 13]')
  const current=await client.execute('run',['main.tlane'])
  assert.notEqual(current.commit,commit)
  assert.deepEqual((await client.tables(current.commit)).names,['main.tlane:renamed'])
  await source('let broken = (')
  const archived=await client.sources(run_id)
  assert.deepEqual(archived,{files:['main.tlane','original.py'],next:null})
  assert.deepEqual((await client.sources(run_id,'main.tlane')).files,['original.py'])
  assert.match(await client.source(run_id,'original.py'),/def identity/)
  await assert.rejects(client.source(run_id,'notes.txt'))
  const old=await client.tables(commit)
  assert.equal(old.run_id,run_id)
  assert.deepEqual(old.names,['main.tlane:original'])
  assert.deepEqual((await client.tables(commit,old.names[0])).names,[])
  const data=await inspection(client,commit).request('rows',{table:old.names[0],limit:5,position:0})
  assert.deepEqual(data.rows.map(r=>r.value),[7,9])
  await assert.rejects(client.createTag('wrong',current.commit,run_id))
  await client.removeTag(pin,page.version)
  await client.createTag(tag,commit,run_id)
  await assert.rejects(client.removeTag(pin,page.version))
  const again=await client.tags()
  assert.equal(again.entries.length,1)
  await client.removeTag(pin,again.version)
  assert.deepEqual((await client.tags()).entries,[])
  console.log('Run tags, historical names, inspection after rename and stale removal protection passed')
} finally {
  client.close()
  await rm(cwd,{recursive:true,force:true})
}
