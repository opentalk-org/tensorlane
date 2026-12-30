const path = require('node:path')
const { contains } = require('../launch')
const { overlay } = require('./overlay')
const { workbenches } = require('./workbench')
const { chooseRevision } = require('./revisions')

exports.project = function(v,context,root,lsp,binary,ide,notify,report) {
  const {workspace,window,Uri}=v
  const config=()=>workspace.getConfiguration('tensorlane',root)
  const name=path.basename(root.fsPath)
  const key=root.toString()
  const scope='tensorlane.location.'+key
  let {store,branch}=context.workspaceState.get(scope,{})
  let reader=ide.localClient(binary,root.fsPath,store,branch)
  const cache=new Map(), listeners=[], updates=new v.EventEmitter()
  let preparing
  let generation=0, timer, poll, busy, disposed=false, enabled=false, lastDocument, remote, hosted
  let project, pinned, problem, lastCheck=0, loading
  const dirty=()=>workspace.textDocuments.some(d=>d.isDirty && contains(root,d.uri))
  function active() {
    const doc=window.activeTextEditor?.document
    if(doc?.languageId==='tlane' && contains(root,doc.uri)) lastDocument=doc
    if(lastDocument && !lastDocument.isClosed) return lastDocument
    return workspace.textDocuments.find(d=>d.languageId==='tlane' && contains(root,d.uri))
  }
  const available=()=>enabled && !disposed && !remote && workspace.isTrusted
  function state(doc=active()) {
    return doc && cache.get(doc.uri.toString())
  }
  function publish() {
    if(disposed) return
    updates.fire()
    overlayUI.paint()
    notify()
  }
  function invalidate(clear=true) {
    generation++
    preparing?.abort()
    loading?.abort()
    busy=undefined
    clearTimeout(timer)
    clearTimeout(poll)
    if(clear) {
      cache.clear()
      problem=undefined
      publish()
    }
    schedule()
  }
  function schedule() {
    clearTimeout(timer)
    if(!available() || !active()) return
    timer=setTimeout(()=>refresh().catch(report),350)
  }
  async function graph(doc) {
    if(!doc || doc.isClosed) throw Error('Open a pipeline first')
    const uri=doc.uri.toString()
    const old=cache.get(uri)
    if(old?.version===doc.version && old.graph) return old.graph
    if(old?.version===doc.version && old.issue) throw old.issue
    if(old?.version===doc.version && old.request) return old.request
    const seq=generation, version=doc.version
    const item={doc,version}
    cache.set(uri,item)
    item.request=lsp.sendRequest('tensorlane/graph',{textDocument:{uri},includeDiagnostics:true}).then(value=>{
      if(seq!==generation || version!==doc.version || doc.isClosed || state(doc)!==item)
        throw new DOMException('Source changed','AbortError')
      if(value.diagnostic) {
        const {file,range,message}=value.diagnostic
        const location=path.basename(file)+':'+(range.start.line+1)
        const issue=new Error(location+' — '+message)
        item.issue=Object.assign(issue,{file,range,location,detail:message,count:value.errorCount,
          show:()=>state(doc)===item ? reveal(file,range) : v.commands.executeCommand('workbench.actions.view.problems')})
        throw issue
      }
      item.graph=value
      return value
    }).finally(()=>{item.request=undefined})
    return item.request
  }
  function decorate(item,plan) {
    if(plan) plan=ide.withExecution(item.graph,ide.decidedPlan(plan),project?.status)
    item.plan=plan
    item.time=Date.now()
    item.index=ide.indexPlan(plan)
    item.nodes=ide.linkGraph(item.graph,plan)
    item.samples=new Map()
  }
  function observe(data) {
    const prev=project
    const head=data.refs.find(r=>r.name===data.branch)?.commit??null
    project=data
    if(prev && (prev.refs.find(r=>r.name===prev.branch)?.commit??null)!==head) {
      for(const entry of cache.values()) if(entry.plan) decorate(entry,undefined)
    }
    return head
  }
  async function update(doc,force,seq) {
    const controller=loading=new AbortController()
    const before=state(doc), previous=before?.plan, issue=problem, prior=project
    try {
      // History and running jobs remain available even with an invalid source snapshot.
      const request=force || config().get('autoPlan',true)
      const read=request && (!dirty() || !!project?.health.active_runs)
      const [source,metadata]=await Promise.allSettled([graph(doc),read?reader.project(controller.signal):null])
      if(!available() || seq!==generation || doc.isClosed) return
      if(metadata.status==='rejected') throw metadata.reason
      const data=metadata.value
      const head=data && observe(data)
      problem=undefined
      if(source.status==='rejected') throw source.reason
      const g=source.value, item=state(doc)
      if(!data || dirty() || !item) return
      if(pinned) {
        decorate(item,undefined)
      } else if (force || !item.plan || head!==item.plan.destination || Date.now()-item.time>60000 ||
          data.status?.progress.run!==prior?.status?.progress.run ||
          data.status?.progress.sequence!==prior?.status?.progress.sequence) {
        const plan=await reader.plan(g.file,{},controller.signal)
        if(seq!==generation || dirty() || state(doc)!==item || doc.isClosed) return
        if(head!==plan.destination) throw Error('Head moved. Refresh the plan.')
        decorate(item,plan)
      }
      problem=undefined
      lastCheck=Date.now()
    } catch(e) {
      if(seq!==generation || e.name==='AbortError') return
      problem=e.message
      const item=state(doc)
      if(item?.graph) decorate(item,undefined)
      if(force) throw e
    } finally {
      if(seq===generation && !disposed) {
        if(force || before!==state(doc) || previous!==state(doc)?.plan || issue!==problem ||
            JSON.stringify(prior)!==JSON.stringify(project)) publish()
        clearTimeout(poll)
        if(config().get('autoPlan',true) && available() && (!dirty() || project?.health.active_runs)) {
          poll=setTimeout(()=>{if(window.state.focused) refresh().catch(report)},project?.health.active_runs?1250:12000)
        }
      }
    }
  }
  async function refresh(force=false,doc=active()) {
    if(!doc || !available()) return
    if(busy) {
      const running=busy
      await running
      if(!force && state(doc)?.plan) return
      if(busy && busy!==running) return busy
    }
    const p=busy=update(doc,force,generation)
    try { await p } finally { if(busy===p) busy=undefined }
  }
  async function select() {
    const current=reader
    const data=await current.project()
    if(current!==reader)return
    const pick=await chooseRevision(v,api,data,{title:'Tensorlane · '+name,choices:[
      ...[...new Set([data.branch,...data.refs.map(r=>r.name)])].map(b=>({label:b,description:'Branch head',branch:b})),
      {label:'$(tag) Browse tagged runs…',tags:true},
      {label:'$(add) New destination branch…',create:true},
      {label:'$(folder-opened) Select local store…',store:true},
      {label:'$(settings-gear) Use CLI defaults',reset:true}
    ]})
    if(!pick || current!==reader) return
    if(pick.commit) {
      pinned=pick.commit
      invalidate()
      return refresh(true)
    }
    if(pick.tags) return api.tags.browse()
    let next=pick.branch
    if(pick.create) {
      next=await window.showInputBox({prompt:'Destination branch name. Created on the first successful run.'})
      if(!next) return
    }
    if(pick.store) {
      const dir=await window.showOpenDialog({canSelectFolders:true,canSelectFiles:false,canSelectMany:false})
      if(!dir?.length) return
      store=dir[0].fsPath
    }
    if(pick.reset) store=undefined
    branch=next
    pinned=pick.commit
    reader.close()
    reader=ide.localClient(binary,root.fsPath,store,branch)
    await context.workspaceState.update(scope,{store,branch})
    project=undefined
    invalidate()
    await refresh(true)
  }
  async function reveal(file,range,options={}) {
    const uri=Uri.joinPath(root,file)
    if(!contains(root,uri)) throw Error('Source outside project')
    const doc=await workspace.openTextDocument(file.startsWith('@')?uri.with({scheme:'tensorlane-source'}):uri)
    const a=range?.start, b=range?.end
    // Reuse the column already showing the file, so the Workbench beside it stays visible.
    const shown=window.visibleTextEditors.find(e=>e.document===doc)?.viewColumn
    return window.showTextDocument(doc,{viewColumn:shown||v.ViewColumn.One,...options,
      selection:a&&b?new v.Range(a.line,a.character,b.line,b.character):undefined})
  }
  async function run(target,action='run',message) {
    if(!available() || dirty() || pinned) throw Error('Save project edits and select a local branch head before running')
    if(!target || target.startsWith('-')) throw Error('Choose a target')
    const seq=generation
    let cache
    if(action==='refresh') cache='REFRESH '+target
    const plan=await reader.plan(target,{cache})
    const verb=action==='run'?'Run':'Refresh'
    const choice=await window.showWarningMessage(`${verb} ${target} on ${plan.branch}?`,
      {modal:true,detail:[message, cache,ide.indexPlan(ide.decidedPlan(plan)).summary,...plan.warnings].filter(Boolean).join('\n')},verb)
    if(choice!==verb || seq!==generation || dirty() || !available() || pinned) return
    const result=await reader.execute('run',[target,'--plan',plan.plan_hash,'--detach',
      ...(message?['--message='+message]:[]),...(cache?['--cache',cache]:[])])
    if(seq!==generation) return
    window.setStatusBarMessage('$(play) Submitted '+target.split(':').at(-1)+' · '+result.run_id.slice(0,8),3500)
    await refresh(true)
    return result
  }
  async function job(verb,id) {
    if(!['cancel','retry'].includes(verb)) throw Error('Unknown job operation')
    if(!available() || pinned) throw Error('Select the local branch head')
    if(!id || id.startsWith('-')) throw Error('Select a run')
    const current=reader
    const info=await current.status(id)
    const label=verb==='retry'?'Retry':'Cancel run'
    if(await window.showWarningMessage(label+' '+id+' on '+info.branch+'?',{modal:true},label)!==label || current!==reader) return
    try {
      const result=await window.withProgress({location:v.ProgressLocation.Notification,title:'Tensorlane · '+label},
        ()=>current.execute(verb,[id]))
      if(verb==='retry' && current===reader && result?.run_id) await api.workbench.execution(result.run_id)
    } finally {await refresh(true)}
  }
  async function preview(target,doc) {
    if(!available() || dirty() || pinned) throw Error('Save project edits and select a local branch head before previewing')
    if(!state(doc)?.graph?.tables.some(t=>t.name===target && !t.temp)) throw Error('Choose a stored table from the current graph')
    if(preparing) throw Error('A preview is already in progress')
    const ctrl=preparing=new AbortController()
    let copy,opened=false
    try {
      return await window.withProgress({location:v.ProgressLocation.Notification,title:'Preview · '+ide.bindingName(target),cancellable:true,delay:600},async(progress,token)=>{
        const cancel=token.onCancellationRequested(()=>ctrl.abort())
        try {
          progress.report({message:'Preparing sample…'})
          const data=project||await reader.project(ctrl.signal)
          const base=data.refs.find(r=>r.name===data.branch)
          copy=await ide.scratch(binary,root.fsPath,store,target,ctrl.signal,{branch:data.branch,commit:base?.commit})
          ctrl.signal.throwIfAborted()
          const choice=await window.showWarningMessage('Preview '+ide.bindingName(target)+' in a temporary store?',
            {modal:true,detail:[target,ide.indexPlan(ide.decidedPlan(copy.plan)).summary,
              copy.source && 'Editable inputs from '+copy.source.branch+' @ '+copy.source.commit.slice(0,8),
              'Takes up to 5 rows per input. Results can differ from a full run. Your data branch stays unchanged.',
              'Runs project code for up to 30 seconds. Calls to files and external services can have lasting effects.',
              ...copy.plan.warnings].filter(Boolean).join('\n\n')},'Preview')
          if(choice!=='Preview' || dirty() || !available() || pinned || doc.isClosed) return
          ctrl.signal.throwIfAborted()
          progress.report({message:'Running sample…'})
          const result=await copy.run(ctrl.signal)
          ctrl.signal.throwIfAborted()
          opened=true
          return {...result,close:copy.close,source:copy.source,root:copy.root}
        } finally {cancel.dispose()}
      })
    } finally {
      preparing=undefined
      if(!opened) await copy?.close()
    }
  }
  const api={name,root,key,ide,dirty,active,graph,state,select,reveal,run,job,preview,refresh,schedule,config,
    focus(doc) {
      if(doc.isClosed) return
      lastDocument=doc
      if(!state(doc)?.plan) schedule()
    },
    close(doc) {
      if(!cache.delete(doc.uri.toString())) return schedule()
      if(doc===lastDocument) lastDocument=undefined
      problem=undefined
      publish()
      schedule()
    },
    onChange:updates.event, get reader(){return reader},get remote(){return remote},get hosted(){return hosted},get branch(){return branch},
    get project(){return project},get pinned(){return pinned},get problem(){return problem},
    get store(){return store},get checked(){return lastCheck},get enabled(){return available()},
    start(){enabled=true;schedule()},
    /** A hosted Workbench `client`, and `{origin, token, project}` for the embedded Workbench. */
    connect(client,credentials){remote=client;hosted=client&&credentials;invalidate()},
    invalidate,
    dispose(){disposed=true;invalidate();reader.close();for(const l of listeners) l.dispose()},
  }
  const overlayUI=overlay(v,api,lsp)
  api.hover=overlayUI.hover
  api.workbench=workbenches(v,context,api,binary,report)
  api.tags=require('./tags').tags(v,api)
  api.changes=require('./changes').changes(v,api)
  listeners.push(updates,overlayUI,api.workbench,api.changes,
    window.onDidChangeActiveTextEditor(editor=>{
      overlayUI.paint()
      api.changes.update()
      if(editor && contains(root,editor.document.uri) && editor.document.languageId==='tlane') schedule()
    }), window.onDidChangeWindowState(s=>{if(s.focused) schedule()}))
  return api
}
