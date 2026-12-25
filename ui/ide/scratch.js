// A disposable owner, Git checkout and catalog live for exactly one preview.
// The regular client still plans, admits, cancels and reads the result.
import {spawn} from 'node:child_process'
import {createInterface} from 'node:readline'
import {join,isAbsolute} from 'node:path'
import {localClient} from './client.js'
import {inspection} from './data.js'

export async function scratch(binary,cwd,store,target,signal,base) {
  signal?.throwIfAborted()
  const args=store?['--store',store]:[]
  const source=base?.commit?['--branch',base.branch,'--from',base.commit]:[]
  const owner=spawn(binary,[...args,'__scratch',...source,'--',target],{cwd,windowsHide:true})
  const lines=createInterface({input:owner.stdout})
  let error='',client,closed=false,running
  owner.stderr.on('data',chunk=>{error=(error+chunk).slice(-4096)})
  owner.stdin.on('error',()=>{}) // The owner exit carries the diagnostic.
  const exit=new Promise(resolve=>{
    owner.on('error',e=>{error=e.message})
    owner.once('close',()=>{
      closed=true
      client?.close()
      resolve()
    })
  })
  const close=async()=>{
    if(!closed) {
      closed=true
      if(running) {
        try {await client.execute('cancel',[running],AbortSignal.timeout(5000))}
        catch(e) {if(owner.exitCode==null) error=e.message}
      }
      client?.close()
      owner.stdin.end()
    }
    await exit
  }
  const startup=AbortSignal.timeout(30000)
  try {
    const {root,inputs}=await new Promise((resolve,reject)=>{
      const stop=()=>reject(signal?.reason || Error('Timed out preparing preview'))
      startup.addEventListener('abort',stop,{once:true})
      signal?.addEventListener('abort',stop,{once:true})
      const detach=()=>{
        startup.removeEventListener('abort',stop)
        signal?.removeEventListener('abort',stop)
      }
      lines.once('line',line=>{
        detach()
        try {
          const ready=JSON.parse(line)
          if(!isAbsolute(ready.root) || !Number.isInteger(ready.inputs)) throw Error('Invalid preview owner')
          resolve(ready)
        } catch(e) {reject(e)}
      })
      exit.then(()=>{detach();reject(Error(error.trim()||'Preview owner exited'))})
    })
    signal?.throwIfAborted()
    client=localClient(binary,root,join(root,'.tensorlane'),'scratch')
    const plan=await client.plan(target,{},signal)
    if(plan.branch!=='scratch' || Boolean(plan.destination)!==Boolean(inputs) ||
       plan.seed && plan.seed!==plan.destination) throw Error('Unexpected preview base')
    let consumed=false
    async function run(cancel) {
      if(closed || consumed) throw Error('Reopen the preview to run again')
      consumed=true
      try {
        cancel?.throwIfAborted()
        // Once submitted, wait for the real run ID even when cancellation is
        // requested during admission. This lets us cancel the correct worker.
        const job=await client.execute('run',[target,'--plan',plan.plan_hash,'--detach'])
        running=job.run_id
        const result=await client.execute('wait',[running,'--timeout','30s'],cancel)
        if(['running','queued'].includes(result.status)) throw Error('Preview exceeded 30 seconds')
        running=undefined
        if(result.status!=='succeeded'|| !result.commit) throw Error(result.error||'Preview '+result.status)
        return {commit:result.commit,reader:inspection(client,result.commit)}
      } catch(e) {
        await close()
        throw e
      }
    }
    return {plan,run,close,source:inputs?base:undefined,root}
  } catch(e) {
    await close()
    throw e
  }
}
