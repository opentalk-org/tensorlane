function jobState(job) {
  const x=job.progress?.state
  return (typeof x==='string'?x:x?Object.keys(x)[0]:job.status)||'unknown'
}
exports.sidebar=function(v,project) {
  const cmd=(key,...args)=>({command:'tensorlane.'+key,title:key,arguments:[project.key,...args]})
  function row(label,description,icon,command,children,open=false) {
    const item=new v.TreeItem(String(label),children?.length?open?2:1:0)
    item.description=description||''
    item.iconPath=new v.ThemeIcon(icon)
    item.command=command
    item.children=children
    return item
  }
  const info=(key,value)=>row(key,String(value??'Unknown'),'symbol-field')
  function slots(label,total,free,icon) {
    const text=total?(total-free)+' / '+total+' in use':'Unavailable'
    const item=row(label,text,icon)
    item.tooltip=total?free+' of '+total+' scheduler slots available across all runs':'No local node joined'
    return item
  }
  const go=(file,range)=>cmd('reveal',file,range)
  const leaf=(title,icon,key,...params)=>row(title,'',icon,cmd(key,...params))
  function job(j) {
    const id=j.progress?.run || j.run_id
    const status=jobState(j)
    const active=['Running','Queued','running','queued'].includes(status)
    const cancelled=status.toLowerCase()==='cancelled'
    const error=['failed','partial','Failed','Partial'].includes(status)
    const children=[info('Branch',j.branch),info('Git',j.git_sha),info('Completed rows',j.progress?.completed_rows??j.completed_rows),
      info('Leases',j.leases)]
    if(j.progress) children.push(info('Failed rows',j.progress.failed_rows),info('Prefetched',j.progress.prefetched_rows))
    if(j.error) children.push(info('Error',typeof j.error==='string'?j.error:JSON.stringify(j.error)))
    if(j.retry_of) children.push(info('Retry of',j.retry_of))
    if(id) children.push(leaf('Execution details','output','execution',id))
    if(!project.pinned && id && active) children.push(leaf('Cancel run…','debug-stop','task','cancel',id))
    if(!project.pinned && id && (error||cancelled)) children.push(leaf('Retry…','debug-restart','task','retry',id))
    if(j.commit) children.push(leaf('Browse snapshot','history','snapshot',j.commit))
    const label=j.run_message || id?.slice(0,10) || 'Data edit'
    const item=row(label,j.run_message && !error && !active?'':status,'circle-outline',id?cmd('execution',id):undefined,children)
    item.iconPath=new v.ThemeIcon(active?'sync~spin':cancelled?'circle-slash':error?'error':'pass',
      new v.ThemeColor(active?'charts.blue':cancelled?'descriptionForeground':error?'errorForeground':'charts.green'))
    item.tooltip=[label,status,id].filter(Boolean).join(' · ')
    return item
  }
  return view=>{
    const data=project.project, item=project.state(), graph=item?.graph
    const head=data?.refs.find(h=>h.name===data.branch)?.commit
    const current=project.pinned || head
    let children=[]
    const remote=project.remote?.state
    if(remote) {
      if(view==='project') children=[row(remote.project||project.name,remote.branch,'cloud',cmd('select')),
        leaf('Disconnect','debug-disconnect','disconnect')]
      if(view==='pipelines') children=remote.tables.map(t=>row(t.name,t.rows==null?'':t.rows+' rows','table',cmd('inspect',t.name)))
      if(view==='jobs') children=(remote.jobs||[]).map(j=>row(j.run_id,j.status,'history',cmd('execution',j.run_id)))
      if(view==='workers') children=(remote.workers||[]).map(w=>row(w.id||w.worker,w.status,'server',undefined,
        Object.entries(w).map(([k,val])=>info(k,typeof val==='object'?JSON.stringify(val):val))))
    } else if(view==='project') {
      children=[row(project.store||'Local store',data?.health.store?.slice(0,8),'database',cmd('select')),
        row(data?.branch||'Select branch',current?.slice(0,10),project.pinned?'history':'git-branch',cmd('select'),
        data?.history.map(h=>row(h.commit.slice(0,10),h.run_message || h.status,'git-commit',cmd('snapshot',h.commit)))),
        leaf('Connect Workbench…','plug','connect')]
      if(item?.issue) {
        const {file,location,detail,range}=item.issue
        const issue=row(location,detail,'error',go(file,range))
        issue.tooltip=detail
        children.unshift(issue)
      } else if(project.problem) children.unshift(row('Refresh failed',project.problem,'warning',cmd('refresh')))
      if(graph?.presets?.length) children.push(row('Run presets','','play-circle',undefined,graph.presets.map(p=>leaf(p,'play','task','run',p))))
    } else if(view==='pipelines' && graph) {
      const files=new Map(),types=new Map(graph.nodes.map(n=>[n.id,n.kind]))
      for(const t of graph.tables.filter(t=>!t.imported)) {
        const name=t.name.slice(t.file.length+1), decision=item.index?.labels.get(t.name),state=project.ide.stateOf(decision)
        const cols=t.schema.map(f=>{
          const ty=project.ide.fieldType(f)
          const status=project.ide.stateOf(item.index?.labels.get(t.name+'.'+f.name))
          return row(f.name,[ty,status].filter(Boolean).join(' · '),f.key?'key':'symbol-field',go(t.file,t.fields[f.name]||t.range))
        })
        if(!files.has(t.file)) files.set(t.file,[])
        const entry=row(name,t.temp?'temporary':project.ide.badge(decision,true),'table',go(t.file,t.range),cols)
        const color=decision?.pruned?'descriptionForeground':({New:'charts.blue',Cached:'charts.green',Stale:'charts.orange',Partial:'charts.yellow',Failed:'errorForeground'})[state]
        const kind=types.get(t.row.node)
        entry.iconPath=new v.ThemeIcon(t.editable?'edit':kind==='Sql'?'eye':'table',color?new v.ThemeColor(color):undefined)
        entry.tooltip=[t.name,state,project.ide.reason(decision)].filter(Boolean).join(' · ')
        entry.contextValue=t.temp?'temporary':'table'
        entry.target=t.name
        entry.root=project.key
        files.get(t.file).push(entry)
      }
      children=files.size===1?[...files.values()][0]:[...files].map(([file,list])=>row(file,'','file-code',go(file),list,true))
    } else if(view==='jobs' && data) {
      if(data.status) children.push(job(data.status))
      children.push(...project.recent.filter(j=>j.progress.run!==data.status?.progress.run).map(job))
      children.push(...data.history.filter(h=>h.run_id!==data.status?.progress.run).map(job))
    } else if(view==='workers' && data) {
      const workers=Object.entries(data.status?.workers||{})
      const c=data.capacity
      const n=data.health.active_runs
      children=[row('Local coordinator',n+(n===1?' active run':' active runs'),'server',undefined,
        [info('Owner term',data.health.owner_term),info('Active queries',data.health.active_queries)])]
      if(c) children.push(slots('Execution slots',c.execution,c.available,'chip'),
        slots('Query slots',c.queries,c.available_queries,'database'))
      for(const [id,n] of workers) {
        const local=id==='local-'+data.health.store
        const worker=row(local?'Local worker':id,n+(n===1?' assignment':' assignments'),'vm',undefined,
          [info('Worker ID',id),info('Branch',data.status.branch),info('Run',data.status.progress.run),
            info('Leases this run',data.status.leases)])
        worker.tooltip=id
        children.push(worker)
      }
    }
    const root=row(project.name,view==='project'&&project.pinned?'Historical snapshot':'','repo',undefined,children,true)
    root.id=project.key+'#'+view
    if(!children.length) root.collapsibleState=2
    return root
  }
}
