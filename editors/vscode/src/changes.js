// The SCM surface is a projection of the same saved plan as CodeLens and
// the graph. Every action is tied to one repository and plan generation.
exports.changes=function(v,project) {
  const {ide,root}=project
  let source, previous, groups, running=false
  const groupLabels=['Failed','Changes','Downstream','New','Partial']
  const badges={Failed:['error','errorForeground'],Changes:['diff-modified','charts.orange'],
    Downstream:['references','charts.blue'],New:['diff-added','charts.green'],Partial:['pie-chart','charts.yellow']}
  const input=()=>project.state()
  function update() {
    const item=input()
    if(!project.enabled || !project.config().get('sourceControl',true)) {
      source?.dispose()
      source=previous=undefined
      return
    }
    const plan=project.dirty()||project.pinned?undefined:item?.plan
    if(!source && !plan) return
    if(!source) {
      source=v.scm.createSourceControl('tensorlane','Tensorlane',root)
      source.acceptInputCommand={title:'Run pipeline',command:'tensorlane.runChanges',arguments:[project.key]}
      groups=groupLabels.map(label=>{
        const group=source.createResourceGroup(label.toLowerCase(),label)
        group.hideWhenEmpty=true
        return group
      })
    }
    const box=source.inputBox
    box.enabled=!!plan && !running && !project.project?.health.active_runs
    const shortcut=process.platform==='darwin'?'Cmd+Enter':'Ctrl+Enter'
    box.placeholder=project.pinned?'Historical snapshot · Select a branch head':
      project.dirty()?'Save project edits to plan':project.problem?'Plan unavailable · Refresh':
      !plan?'Waiting for saved plan…':!box.enabled?'Running…':
      'Run message · '+plan.branch+' · '+item.graph.file+' ('+shortcut+')'
    if(previous===plan) return
    previous=plan
    const entries=plan?ide.planChanges(item):[]
    for(const [i,group] of groups.entries()) {
      const label=groupLabels[i]
      group.label=label+(plan?' · '+plan.branch:'')
      const [icon,color]=badges[label]
      group.resourceStates=entries.filter(e=>e.group===label).map(({decision,table,file})=>{
        const name=decision.name, leaf=name.slice(name.lastIndexOf(':')+1)
        const uri=v.Uri.joinPath(root,file,leaf).with({scheme:'tensorlane-change',query:plan.plan_hash})
        return {resourceUri:uri,root:project.key,target:table?.name,decision:name,hash:plan.plan_hash,
          contextValue:table&&!table.temp?'stored':'operation',
          decorations:{iconPath:new v.ThemeIcon(icon,new v.ThemeColor(color)),
            tooltip:[name,ide.stateOf(decision),ide.reason(decision)].filter(Boolean).join(' · ')},
          command:{command:'tensorlane.openChange',title:'Review change',arguments:[project.key,name,plan.plan_hash]}}
      })
    }
    source.count=entries.length
  }
  async function review(name,hash) {
    const item=input()
    if(!source || !item?.plan || hash!==item.plan.plan_hash || project.dirty() || project.pinned) throw Error('Plan changed. Refresh the pipeline.')
    const entry=ide.planChanges(item).find(e=>e.decision.name===name)
    if(!entry) throw Error('Change is no longer in this plan')
    const {plan}=item
    const run=project.project.history.find(h=>h.commit===plan.destination)?.run_id
    const file=entry.decision.reasons.includes('OpCodeChanged')?entry.node?.definition:entry.file
    if(run && file && !file.startsWith('@') && entry.group==='Changes') {
      // The branch head's archived source against the working tree.
      const disk=v.Uri.joinPath(project.root,file)
      return v.commands.executeCommand('vscode.diff',disk.with({scheme:'tensorlane-run',query:run}),disk,
        file+' at '+run.slice(0,10)+' ↔ Working tree')
    }
    return project.workbench.plan(name)
  }
  async function run(target) {
    const item=input(), box=source?.inputBox
    if(!item?.plan || !box?.enabled || running) throw Error('Select a saved pipeline on an idle local branch')
    const message=box.value
    running=true
    update()
    try {
      const result=await project.run(target||item.graph.file,'run',message.trim())
      if(result?.run_id && source?.inputBox===box && box.value===message) box.value=''
    } finally { running=false;update() }
  }
  const subscription=project.onChange(update)
  return {review,run,update,dispose(){subscription.dispose();source?.dispose()}}
}
