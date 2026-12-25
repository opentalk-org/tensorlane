// The same snapshot selector is used by project switching and both grid pickers.
exports.chooseRevision=function(v,project,data,{title,exclude,choices=[],older=false}) {
  const reader=project.reader
  const picker=v.window.createQuickPick()
  picker.title=title
  picker.placeholder='Find a commit ID, message or Git revision on this page'
  picker.matchOnDescription=picker.matchOnDetail=true
  const first=project.ide.commitPage(reader,data.history)
  const directions=[
    {move:'first',iconPath:new v.ThemeIcon('go-to-file'),tooltip:'First page'},
    {move:'newer',iconPath:new v.ThemeIcon('arrow-up'),tooltip:'Newer commits'},
    {move:'older',iconPath:new v.ThemeIcon('arrow-down'),tooltip:'Older commits'}
  ]
  let page=first
  const ctrl=new AbortController()
  function render() {
    const rows=page.entries.filter(h=>h.commit!==exclude).map(h=>({
      label:h.commit.slice(0,12),description:h.run_message||h.status,
      detail:new Date(h.created_at*1000).toLocaleString()+(h.git_sha?' · Git '+h.git_sha.slice(0,10):''),
      branch:data.branch,commit:h.commit
    }))
    picker.buttons=directions.filter(d=>d.move==='first'?page!==first:page[d.move])
    picker.items=[
      ...choices,
      {kind:v.QuickPickItemKind.Separator,label:page===first?data.branch:'Earlier commits · '+data.branch},
      ...rows,
      ...(page.older?[{label:'$(arrow-down) Older commits',move:'older',alwaysShow:true}]:[])
    ]
  }
  return new Promise((resolve,reject)=>{
    const current=()=>project.reader===reader && !ctrl.signal.aborted
    function close() {
      if(ctrl.signal.aborted)return
      ctrl.abort()
      picker.dispose()
    }
    function finish(choice,error) {
      if(ctrl.signal.aborted)return
      if(error) reject(error)
      else resolve(current()?choice:undefined)
      close()
    }
    async function move(direction) {
      picker.busy=true
      try {
        page=direction==='first'?first:await page.move(direction,ctrl.signal)
        if(!current())return finish()
        picker.value=''
        render()
        picker.busy=false
      } catch(e) {finish(undefined,e)}
    }
    picker.onDidHide(()=>finish())
    picker.onDidTriggerButton(button=>{if(!picker.busy)void move(button.move)})
    picker.onDidAccept(()=>{
      const choice=picker.selectedItems[0]
      if(!choice || picker.busy)return
      if(choice.move) void move(choice.move)
      else finish(choice)
    })
    if(older) void move('older')
    else render()
    picker.show()
  })
}
