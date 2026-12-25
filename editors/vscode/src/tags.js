// Only native controls can create or remove a tag. Recheck the connection
// after each user decision, then let the owner validate the exact publication.
exports.tags=function(v,project) {
  const {window,ThemeIcon}=v
  function check(reader,edit=false) {
    if(!project.enabled || project.reader!==reader) throw Error('Select a connected local store to browse run tags.')
    if(edit && project.pinned) throw Error('Return to the branch head before changing run tags.')
  }
  async function create(id) {
    const reader=project.reader
    check(reader,true)
    if(!id) {
      const {history,branch}=await reader.project()
      check(reader,true)
      const choices=history.filter(h=>h.status==='complete' && h.run_id).map(h=>({
        label:h.run_message||h.run_id.slice(0,10),description:h.commit.slice(0,12),detail:'Run '+h.run_id,run:h.run_id
      }))
      if(!choices.length) throw Error('No successful runs on '+branch+'. Run a target first.')
      const choice=await window.showQuickPick(choices,{title:'Tag run on '+branch,matchOnDescription:true,matchOnDetail:true})
      if(!choice) return
      id=choice.run
    }
    check(reader,true)
    const {progress,branch}=await reader.status(id)
    const commit=progress.state?.Succeeded
    if(!commit || progress.run!==id) throw Error('Only successfully published runs can be tagged.')
    check(reader,true)
    const name=await window.showInputBox({
      title:'Tag run '+id.slice(0,10)+' on '+branch,
      prompt:'Keep snapshot '+commit.slice(0,12)+' available until its last tag is removed.',
      placeHolder:'v1.0-baseline',
      validateInput:value=>!value.trim()?'Enter a name':Buffer.byteLength(value)>128?'Use at most 128 bytes':undefined
    })
    if(!name) return
    check(reader,true)
    await reader.createTag(name,commit,id)
    if(project.reader===reader) window.setStatusBarMessage('$(tag) Pinned '+name+' · '+commit.slice(0,12),5000)
  }

  function choose(items) {
    const picker=window.createQuickPick()
    picker.title='Tagged runs · '+project.name
    picker.placeholder='Select a tag to inspect its saved tables'
    picker.matchOnDescription=picker.matchOnDetail=true
    picker.items=items
    return new Promise(resolve=>{
      picker.onDidAccept(()=>resolve({item:picker.selectedItems[0]}))
      picker.onDidTriggerItemButton(resolve)
      picker.onDidHide(()=>resolve({}))
      picker.show()
    }).finally(()=>picker.dispose())
  }
  async function browse() {
    const reader=project.reader
    const details={iconPath:new ThemeIcon('output'),tooltip:'Show run details'}
    const remove={iconPath:new ThemeIcon('trash'),tooltip:'Remove tag'}
    let after
    for(;;) {
      check(reader)
      const {entries,version}=await reader.tags(after)
      check(reader)
      if(!entries.length && !after) {
        if(project.pinned) return window.showInformationMessage('No tagged runs in this store.')
        const result=await window.showInformationMessage('No tagged runs in this store.','Tag run…')
        if(result!=='Tag run…') return
        check(reader,true)
        return create()
      }
      const items=entries.map(tag=>({
        label:'$(tag) '+tag.name,description:tag.commit.slice(0,12),tag,
        detail:'Run '+tag.run_id.slice(0,10)+'   ·   '+new Date(tag.created_at*1000).toLocaleString(undefined,{dateStyle:'medium',timeStyle:'short'}),
        buttons:project.pinned?[details]:[details,remove]
      }))
      if(entries.length===128) items.push({label:'$(arrow-right) Next tags…',after:[entries.at(-1).name,version]})
      if(after) items.push({label:'$(arrow-left) First page'})
      const {item,button}=await choose(items)
      if(!item) return
      check(reader)
      const {tag}=item
      if(!tag) {after=item.after;continue}
      if(button===details) return project.workbench.execution(tag.run_id)
      if(button!==remove) return project.workbench.inspect(undefined,tag.commit)
      const ok=await window.showWarningMessage('Remove tag “'+tag.name+'”?',{
        modal:true,detail:'Snapshot '+tag.commit.slice(0,12)+' can be evicted once its last tag is removed. Other tags stay in place.'
      },'Remove tag')
      if(ok==='Remove tag') {
        check(reader,true)
        await reader.removeTag(tag,version)
        after=undefined
        window.setStatusBarMessage('$(tag) Removed '+tag.name,4000)
        if(items.length===1) return
      }
    }
  }
  return {create,browse}
}
