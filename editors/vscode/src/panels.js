const fs=require('node:fs')
const path=require('node:path')
const {Worker}=require('node:worker_threads')

exports.panels=function(v,context,project,report) {
  const {window,Uri}=v
  const views=new Map()
  const media=Uri.joinPath(context.extensionUri,'media')
  function open(kind,title,action,update,doc) {
    const existing=views.get(kind)
    if(existing) {existing.close();views.delete(kind)}
    const panel=window.createWebviewPanel('tensorlane.'+kind,title,v.ViewColumn.Active,{
      enableScripts:true,localResourceRoots:[media],retainContextWhenHidden:true
    })
    const view=panel.webview
    if(doc) panel.onDidChangeViewState(()=>{if(panel.active) project.focus(doc)})
    const asset=name=>view.asWebviewUri(Uri.joinPath(media,'shared',name))
    const part=name=>fs.readFileSync(path.join(media.fsPath,'shared',name),'utf8')
    let closed=false, worker, ready=false
    const inflight=new Map()
    const send=data=>!closed && view.postMessage(data)
    const refresh=async()=>{if(ready) await update(send)}
    const changed=project.onChange(()=>refresh().catch(report))
    async function receive({type,id,body}) {
      if(closed) return
      if(type==='ready') {ready=true;return refresh()}
      if(type==='cancel') return inflight.get(id)?.abort()
      if(type==='layout' && kind==='graph') {
        if(worker) {
          worker.terminate()
          send({id:worker.requestId,result:null})
        }
        worker=new Worker(path.join(__dirname,'worker.js'),{workerData:body})
        worker.requestId=id
        const active=worker
        active.on('message',result=>{if(worker===active)send({id,...result})})
        active.on('error',e=>{if(worker===active)send({id,error:e.message})})
        return
      }
      const ctrl=new AbortController()
      inflight.set(id,ctrl)
      try {
        if(type==='copy' && typeof body==='string') await v.env.clipboard.writeText(body)
        else if(type==='download' && ['csv','jsonl'].includes(body.format)) {
          const uri=await window.showSaveDialog({saveLabel:'Export visible rows',filters:{Data:[body.format]}})
          if(uri) await v.workspace.fs.writeFile(uri,Buffer.from(body.text))
        } else {
          const result=await action(type,body,ctrl.signal)
          if(!ctrl.signal.aborted) send({id,result})
        }
      } catch(e) {if(!ctrl.signal.aborted) send({id,error:e.message})}
      finally {inflight.delete(id)}
    }
    const sub=view.onDidReceiveMessage(m=>receive(m).catch(report))
    const entry={close:()=>panel.dispose()}
    views.set(kind,entry)
    panel.onDidDispose(()=>{
      closed=true
      changed.dispose()
      sub.dispose()
      for(const ctrl of inflight.values()) ctrl.abort()
      worker?.terminate()
      if(views.get(kind)===entry) views.delete(kind)
    })
    const css=['style.css','grid.css','ide/theme.css','ide/dag.css'].map(f=>`<link rel="stylesheet" href="${asset(f)}">`).join('')
    view.html=`<!DOCTYPE html><html><head><meta charset="utf-8">
      <meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src ${view.cspSource}; style-src ${view.cspSource} 'unsafe-inline'; img-src blob:; media-src blob:">
      ${css}</head><body data-mode="${kind}">${part('sprite.svg')}
      <section id="tools"></section><section id="surface"></section>
      ${kind==='inspect'?part('console.html'):''}
      <dialog id="dialog"></dialog><div id="notice" role="status" hidden></div>
      <script type="module" src="${asset('ide/panel.js')}"></script></body></html>`
    return panel
  }
  async function graph(doc,node) {
    const data=await project.graph(doc)
    let current=data
    open('graph','Tensorlane · '+path.basename(data.file),async(type,body)=>{
      if(type==='diagnostic') return void await project.state(doc)?.issue?.show()
      if(type==='refresh') return project.refresh(true,doc)
      const n=current.nodes.find(n=>n.id===body.id)
      if(!n || current!==project.state(doc)?.graph) throw Error('Graph changed, refresh it first')
      const table=current.tables.find(t=>t.name===body.key && n.tables.includes(t.name))
      if(type==='reveal') return void await project.reveal(table?.file||n.path||data.file,
        table?.fields[body.column]||(table?.row.node===n.id && table.range)||n.range)
      if(!table || table.temp) throw Error('Select a stored output')
      if(type==='inspect') return inspect(table.name,doc)
      if(type==='explain') return plan(body.column && table.fields[body.column]?table.name+'.'+body.column:table.name,doc)
      if(type==='run') return project.run(table.name)
    },send=>{
      const item=project.state(doc)
      if(item?.graph) current=item.graph
      send({type:'graph',graph:{...current,nodes:item?.nodes||current.nodes},active:node,
        issue:item?.issue && {location:item.issue.location,detail:item.issue.detail},
        stale:!item?.graph,readonly:!!project.pinned||!!project.remote||project.dirty()})
      node=undefined
    },doc)
  }
  async function plan(key,doc=project.active()) {
    if(!project.enabled) throw Error('Select a local project to plan')
    if(project.pinned) throw Error('Select a branch head to plan changes')
    if(project.dirty()) throw Error('Save project edits to calculate a plan')
    if(!project.state(doc)?.plan || Date.now()-project.checked>5000) await project.refresh(true,doc)
    let current=project.state(doc)
    if(!current?.plan) throw Error('Select a saved pipeline')
    open('plan','Plan · '+path.basename(current.graph.file),async(type,body)=>{
      if(type==='diagnostic') return void await project.state(doc)?.issue?.show()
      if(type==='refresh') return project.refresh(true,doc)
      if(current!==project.state(doc)) throw Error('Refresh this plan')
      if(type==='execution') return execution(current.plan.execution?.run)
      const n=current.nodes.find(n=>n.id===body.id)
      if(!n) return
      if(type==='reveal') return void await project.reveal(n.path||current.graph.file,n.range)
      const target=n.tables.find(name=>name===body.key)
      if(!target) throw Error('Select a named output')
      if(type==='inspect') return inspect(target,doc)
      if(['run','refreshAll','keep','slice'].includes(type)) return project.run(target,type==='refreshAll'?'refresh':type)
    },send=>{
      const item=project.state(doc)
      if(item?.plan) current=item
      send({type:'plan',plan:current.plan,nodes:current.nodes,tables:current.graph.tables,
        file:current.graph.file,key,stale:!item?.plan,
        issue:item?.issue && {location:item.issue.location,detail:item.issue.detail}})
    },doc)
  }
  async function inspect(table,doc=project.active(),revision) {
    const remote=project.remote
    if(!remote && !project.project) await project.refresh(true,doc)
    const data=remote?.state||project.project
    if(!data) throw Error('Refresh the active project')
    const reader=project.reader
    const head=remote?data.head:data.refs.find(r=>r.name===data.branch)?.commit
    const commit=revision||project.pinned||data.commit||head
    const entry=project.state(doc)
    const tables=remote?data.tables:(entry?.graph.tables||[]).filter(t=>!t.temp).map(t=>({
      name:t.name,node:t.row.node,columns:[]
    }))
    if(!table) table=await window.showQuickPick(tables.map(t=>t.name),{title:'Inspect a stored table'})
    if(!table) return
    if(!commit) {
      const name=project.ide.bindingName(table)
      const message='No saved rows for '+name+' on '+data.branch+'.'
      if(remote || !tables.some(t=>t.name===table)) {
        await window.showInformationMessage(message)
        return
      }
      const choice=await window.showInformationMessage(message,'Run…','Show plan')
      if(project.reader!==reader || project.state(doc)!==entry) return
      if(choice==='Run…') return project.run(table)
      if(choice==='Show plan') return plan(table,doc)
      return
    }
    if(!tables.some(t=>t.name===table)) tables.push({name:table,columns:[]})
    const history=(data.history||[]).map(h=>({commit:h.commit||h.id,message:h.run_message||h.message}))
    const session=remote||project.ide.inspection(reader,commit)
    const job=remote?null:data.history.find(h=>h.commit===commit)
    let first=true
    open('inspect','Data · '+table,async(type,body,signal)=>{
      if(project.remote!==remote || reader!==project.reader) throw Error('Connection changed. Reopen this snapshot.')
      if(type==='request') {
        if(!['rows','sql','trace','media'].includes(body.route)) throw Error('Unknown query')
        if(remote && (remote.state?.branch!==data.branch || remote.state?.commit!==data.commit)) throw Error('Workbench snapshot changed. Reopen the table.')
        return session.request(body.route,body.payload,signal)
      }
      if(type==='status') return execution(job?.run_id||data.jobs?.find(j=>j.commit===commit)?.run_id)
      if(type==='reveal') {
        const node=entry?.graph.nodes.find(n=>n.id===body.id)
        if(!node || project.state(doc)!==entry) throw Error('No matching producer in the current document')
        return void await project.reveal(node.path||entry.graph.file,node.range)
      }
      if(!tables.some(t=>t.name===body.table)) throw Error('Unknown table')
      if(type==='compare') return session.compare(body.table,body.commit,signal)
      if(type==='version') {
        if(remote) await remote.refresh(data.branch,body.commit)
        return inspect(body.table,doc,body.commit)
      }
      if(type==='explain') return plan(body.table,doc)
      if(type==='run' && !remote && !project.pinned && commit===head) {
        const data=await reader.project()
        if(data.refs.find(r=>r.name===data.branch)?.commit!==commit) throw Error('Head moved. Inspect the new version before running.')
        return project.run(body.table)
      }
      if(type==='graph') return graph(doc,tables.find(t=>t.name===body.table).node)
    },send=>{
      if(!first) {
        const latest=project.remote?.state?.head || project.project?.refs.find(r=>r.name===data.branch)?.commit
        send({type:'head',head:latest})
        return
      }
      first=false
      send({type:'inspect',table,data:{tables,branch:data.branch,commit,head,history,remote:!!remote,job,readonly:!!remote||!!project.pinned||commit!==head}})
    })
  }
  async function compare(id,file) {
    const disk=Uri.joinPath(project.root,file)
    const revision=disk.with({scheme:'tensorlane-run',query:id})
    return v.commands.executeCommand('vscode.diff',revision,disk,
      file+' · '+id.slice(0,10)+' ↔ Working tree')
  }
  async function execution(id) {
    if(!id) throw Error('No recorded run for this snapshot')
    let job
    const remote=project.remote
    const status=async()=> remote? remote.state.jobs.find(j=>j.run_id===id): project.reader.status(id)
    job=await status()
    if(!job) throw Error('Run is no longer available')
    const reader=project.reader
    const graph=project.state()?.graph
    const node=graph?.nodes.find(n=>n.id===job.failed_node)
    const files=!remote && graph?[...new Set([node?.definition,node?.path,graph.file,
      ...graph.nodes.map(n=>n.definition)].filter(f=>f && !f.startsWith('@')))]:[]
    open('job','Run · '+id.slice(0,10),async(type,body)=>{
      if(reader!==project.reader || remote!==project.remote) throw Error('Reopen the run in its original project')
      if(type==='refresh') {
        job=await status()
        return project.refresh(true)
      }
      if(type==='parent' && job.retry_of) return execution(job.retry_of)
      if(type==='source' && files.includes(body.file)) {
        const disk=Uri.joinPath(project.root,body.file)
        const revision=disk.with({scheme:'tensorlane-run',query:id})
        if(body.diff) return compare(id,body.file)
        const doc=await v.workspace.openTextDocument(revision)
        return void await window.showTextDocument(doc,{preview:false})
      }
      if(['retry','cancel'].includes(type) && !remote) return project.job(type,id)
    },async send=>{
      if(project.project?.status?.progress.run===id) job=project.project.status
      send({type:'job',job,files,readonly:!!remote||!!project.pinned})
    })
  }
  return {graph,plan,inspect,execution,compare,dispose(){for(const view of views.values()) view.close()}}
}
