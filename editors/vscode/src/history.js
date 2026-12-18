const fs=require('node:fs')

// The stable SCM API exposes changes but reserves the built-in graph for
// proposed providers. Keep this view backed by the same live project session.
exports.history=function(v,context,sessions,changed,report) {
  function resolveWebviewView(view) {
    const web=view.webview
    const media=v.Uri.joinPath(context.extensionUri,'media','shared')
    const asset=name=>web.asWebviewUri(v.Uri.joinPath(media,name))
    web.options={enableScripts:true,localResourceRoots:[media]}
    let ready=false,epoch=0,last,closed=false
    const cache=new WeakMap()
    async function model({local}) {
      const data=local.project
      if(!data) return {id:local.key,name:local.name,refs:[],entries:[],warning:local.problem||'Waiting for the local store…'}
      const {branch,refs}=data
      const head=refs.find(r=>r.name===branch)?.commit
      const reachable=new Set(data.history.map(h=>h.commit))
      const names=refs.filter(r=>r.name!==branch&&!reachable.has(r.commit))
        .sort((a,b)=>b.updated_at-a.updated_at)
      const other=names.slice(0,8)
      let warning=local.problem,extra=[]
      if(other.length) {
        const reader=local.reader, key=JSON.stringify(other)
        let prior=cache.get(reader)
        if(prior?.key!==key) {
          prior={key,request:reader.history(other.map(r=>r.name))}
          cache.set(reader,prior)
        }
        try {
          extra=await prior.request
          if(other.some(r=>!extra.some(h=>h.commit===r.commit))) {
            cache.delete(reader)
            extra=[]
            warning='Branch heads changed. Refresh history.'
          }
        } catch(e) {
          cache.delete(reader)
          warning='Additional branches unavailable. '+e.message
        }
      }
      if(names.length>8)warning='Showing the active branch and eight recent branches.'
      const entries=[...data.history,...extra.filter(h=>!reachable.has(h.commit))].map(h=>({
        commit:h.commit,parent:h.parent,branch:h.branch,run_message:h.run_message,created_at:h.created_at,
        completed_rows:h.completed_rows,status:h.status,git_sha:h.git_sha,run_id:h.run_id,local:reachable.has(h.commit)
      }))
      return {id:local.key,name:local.name,refs,branch,head,entries,warning,pinned:local.pinned,file:local.state()?.graph?.file}
    }
    async function publish() {
      if(closed||!ready||!view.visible)return
      const seq=++epoch
      const projects=await Promise.all([...sessions.values()].filter(s=>s.local.enabled).map(model))
      const key=JSON.stringify(projects)
      if(closed||epoch!==seq||!view.visible||key===last)return
      last=key
      await web.postMessage({projects})
    }
    const refresh=()=>publish().catch(report)
    async function action({action,project,commit}) {
      if(action==='ready') {last=undefined;ready=true;return publish()}
      const local=sessions.get(project)?.local
      if(!local?.enabled)throw Error('Select a local project first')
      if(action==='branch') return local.select()
      const h=local.project?.history.find(h=>h.commit===commit)
      if(action==='copy' && typeof commit==='string' && /^[a-f0-9]{64}$/.test(commit))return v.env.clipboard.writeText(commit)
      if(!h)throw Error('Select the branch containing this commit')
      if(action==='pin')return local.snapshot(local.pinned===commit?undefined:commit)
      if(action==='inspect')return local.panels.inspect(undefined,local.active(),commit)
      if(action==='run' && h.run_id)return local.panels.execution(h.run_id)
      const file=local.state()?.graph?.file
      if(action==='diff' && h.run_id && file)return local.panels.compare(h.run_id,file)
    }
    const disposables=[changed.event(refresh),view.onDidChangeVisibility(refresh),
      web.onDidReceiveMessage(m=>action(m).catch(report))]
    view.onDidDispose(()=>{closed=true;for(const d of disposables)d.dispose()})
    const nonce=require('node:crypto').randomBytes(16).toString('hex')
    const sprite=fs.readFileSync(v.Uri.joinPath(media,'sprite.svg').fsPath,'utf8')
    web.html=`<!DOCTYPE html><html><head><meta charset="utf-8">
      <meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src ${web.cspSource} 'nonce-${nonce}'; style-src ${web.cspSource}">
      <link rel="stylesheet" href="${asset('ide/history.css')}"></head>
      <body>${sprite}<main id="history"></main><script type="module" nonce="${nonce}">
      import {mountHistory} from '${asset('ide/history.js')}'
      mountHistory(acquireVsCodeApi(),document.getElementById('history'))</script></body></html>`
  }
  return v.window.registerWebviewViewProvider('tensorlane.history',{resolveWebviewView})
}
