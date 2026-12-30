function link(label,command,...args) {
  const title=label==='$(question)'?'Explain':label==='$(type-hierarchy)'?'Open graph':label==='$(play)'?'Run':''
  return '['+label+'](command:tensorlane.'+command+'?'+encodeURIComponent(JSON.stringify(args)).replaceAll('(','%28').replaceAll(')','%29')+(title?' "'+title+'"':'')+')'
}
function table(md,rows,columns=Object.keys(rows[0]||{})) {
  if(!rows.length) return
  function cell(v) {
    if(v==null) return '*null*'
    const text=(typeof v==='object'?JSON.stringify(v):String(v)).replace(/\s+/g,' ')
    return (text.length>22?text.slice(0,21)+'…':text).replace(/[\\|*\`<>\[\]!_&]/g,'\\$&')
  }
  const cols=columns.slice(0,6)
  md.appendMarkdown('\n\n| '+cols.map(cell).join('&emsp; | ')+' |\n|'+cols.map(()=>'---').join('|')+'|')
  for(const row of rows.slice(0,5)) md.appendMarkdown('\n| '+cols.map(c=>cell(row[c])).join('&emsp; | ')+' |')
}
exports.table=table

exports.overlay=function(v,project,lsp) {
  const {window}=v
  const {ide}=project
  const badge=window.createStatusBarItem(v.StatusBarAlignment.Left,68)
  const decorations=new Map()
  for(const [state,color] of Object.entries({Cached:'charts.green',Stale:'charts.orange',Partial:'charts.yellow',
    New:'charts.blue',Failed:'errorForeground',Pruned:'descriptionForeground'})) {
    decorations.set(state,window.createTextEditorDecorationType({
      after:{color:v.window.activeColorTheme.kind===v.ColorThemeKind.Dark?
        ({Cached:'#73c991',Stale:'#e5a04b',New:'#569cd6'})[state]||new v.ThemeColor(color):new v.ThemeColor(color),
        margin:'0 0 0 1.5em',fontStyle:'italic'}
    }))
  }
  function paint() {
    const active=window.activeTextEditor
    badge.hide()
    for(const editor of window.visibleTextEditors) {
      const doc=editor.document
      if(doc.languageId!=='tlane' || !doc.uri.toString().startsWith(project.key+'/')) continue
      const item=project.state(doc), index=item?.index, plan=item?.plan
      if(editor===active && project.enabled) {
        const issue=item?.issue
        badge.text=issue?'$(error) Tensorlane · '+issue.location:
          '$(pulse) Tensorlane · '+(project.pinned?'History '+project.pinned.slice(0,8):
            project.dirty()?'Save to plan':project.problem?'Plan unavailable':
              plan?plan.branch+' · '+index.summary:project.config().get('autoPlan',true)?'Planning…':'Open plan')
        badge.tooltip=issue?.detail||project.problem||'Open plan and trace invalidation causes'
        badge.command=issue?{command:'tensorlane.reveal',title:'Go to error',
          arguments:[project.key,issue.file,issue.range]}:'tensorlane.diff'
        badge.show()
      }
      const lines=new Map(), grouped=new Map()
      function add(key,range) {
        const node=index?.labels.get(key)
        if(!range || !node || lines.has(range.start.line)) return
        const state=node.pruned?'Pruned':ide.stateOf(node)
        const line=range.start.line
        lines.set(line,node)
        const text=ide.badge(node)
        if(!grouped.has(state)) grouped.set(state,[])
        grouped.get(state).push({range:doc.lineAt(line).range,renderOptions:{after:{contentText:text}}})
      }
      if(plan && !project.dirty() && item.version===doc.version) for(const t of item.graph.tables) {
        if(t.file!==item.graph.file) continue
        add(t.name,t.range)
        for(const [col,range] of Object.entries(t.fields)) add(t.name+'.'+col,range)
      }
      for(const [state,decoration] of decorations) editor.setDecorations(decoration,grouped.get(state)||[])
    }
  }
  async function sample(item,target,token) {
    const key=target.key+(target.column?'.'+target.column:'')
    const cached=item.samples.get(key)
    if(cached && Date.now()-cached.time<3000) return cached.result
    if(!cached?.pending) {
      const reader=project.reader
      const request=async()=>{
        let plan=item.plan, index=item.index
        const name=target.key
        if(!ide.liveTarget(index,item.graph,target) || Date.now()-project.checked>5000) {
          plan=ide.decidedPlan(await reader.plan(name))
          if(plan.destination!==item.plan?.destination || plan.branch!==item.plan?.branch) {
            project.schedule()
            return
          }
          index=ide.indexPlan(plan)
        }
        const t=ide.liveTarget(index,item.graph,target)
        if(!t || !plan.destination || plan.seed!==plan.destination || project.dirty()) return
        const result=await reader.inspect(ide.peek(t,target.column),{commit:plan.destination,live:true,block:0})
        const info=result.snapshot.tables[name]
        if(!info || info.producer!==target.id || result.snapshot.commit!==plan.destination) return
        for(const c of result.columns) {
          if(!info.columns[c.name]?.version || info.columns[c.name].producer!==t.columns[c.name]?.node ||
             c.type.includes('Binary')) return
        }
        return result
      }
      if(item.samples.size>=16) item.samples.delete(item.samples.keys().next().value)
      const cache=item.samples
      const pending=request().then(result=>{
        if(result && JSON.stringify(result.rows).length<65536) {
          cache.set(key,{time:Date.now(),result})
          return result
        }
        cache.delete(key)
      }).catch(e=>{cache.delete(key);if(e.message==='PlanStale')project.schedule()})
      cache.set(key,{pending})
    }
    let timer
    const timeout=new Promise(resolve=>{timer=setTimeout(resolve,300)})
    try { if(!token.isCancellationRequested) return await Promise.race([item.samples.get(key)?.pending,timeout]) }
    finally {clearTimeout(timer)}
  }
  async function hover(doc,position,token) {
    const item=project.state(doc)
    if(!item?.plan || !project.enabled || project.dirty() || project.pinned) return
    const {plan,index}=item, version=doc.version, uri=doc.uri.toString()
    const target=await lsp.sendRequest('tensorlane/target',{textDocument:{uri},position},token)
    if(!target || token.isCancellationRequested) return
    const key=target.key
    const base=index.labels.get(key)
    const field=target.column && index.labels.get(key+'.'+target.column)
    const graphTable=item.graph.tables.find(t=>t.name===key)
    const fields=target.column ? [field] : Object.keys(graphTable?.columns||{}).map(c=>index.labels.get(key+'.'+c))
    const decisions=[...new Set([base,...fields].filter(Boolean))]
    const node=decisions.find(n=>ide.stateOf(n)==='Failed') || decisions.find(n=>n.state!=='Cached') || field || base
    if(!node) return
    const state=ide.stateOf(node)
    const result=state==='Cached' && project.config().get('hoverRows',true) ? await sample(item,target,token) : undefined
    if(token.isCancellationRequested || version!==doc.version || project.dirty() || project.state(doc)?.plan!==plan) return
    const verified=result || ide.liveTarget(index,item.graph,target)
    const md=new v.MarkdownString()
    md.isTrusted={enabledCommands:['tensorlane.inspect','tensorlane.task','tensorlane.graph']}
    const ref=plan.branch+(plan.destination?'@'+plan.destination.slice(0,8):'')
    const code=s=>'`'+s.replace(/[`\r\n]/g,'')+'`'
    const name=ide.bindingName(key)+(target.column?'.'+target.column:'')
    md.appendMarkdown('**'+code('[LOCAL]')+'** '+code(ref)+' · **'+code(name)+'**')
    const label=({Cached:verified?'✓ IN SYNC':'UNVERIFIED',Stale:'⚠ STALE',New:'✦ NEW',Partial:'◐ PARTIAL',Failed:'× FAILED'})[state]
    md.appendMarkdown('\n\n**'+(label||'UNKNOWN')+'**')
    if(result) {
      const {rows,blocks}=result.snapshot.tables[key]
      md.appendMarkdown('  ('+rows.toLocaleString()+(rows===1?' row':' rows')+' · '+blocks+(blocks===1?' block':' blocks')+')')
    } else if(state==='New') md.appendMarkdown('  ·  *No saved result*')
    else if(state==='Cached' && !verified) md.appendMarkdown('  ·  *Preview withheld*')
    const cause=ide.reason(node,true) || ide.reason(node)
    if(cause) {
      md.appendMarkdown(' · ')
      md.appendText(cause)
    }
    if(!verified) md.appendMarkdown(' · '+link('Explain','task',uri,'plan',node.name))
    const record=project.project?.history.find(h=>h.commit===plan.destination)
    if(record?.keeps && Object.values(target.ops||{}).some(op=>record.keeps[op])) {
      md.appendMarkdown('\n\n**KEEP**  Rows may come from an earlier operation.')
    }
    md.appendMarkdown('\n\n---\n\n')
    const contents=[md]
    if(result?.rows.length) {
      const data=new v.MarkdownString()
      table(data,result.rows,result.columns.map(c=>c.name))
      contents.push(data)
    }
    const footer=new v.MarkdownString('',true)
    footer.isTrusted=md.isTrusted
    const actions=plan.destination?[link('Open Table Explorer','inspect',uri,key)]:[]
    actions.push(link('$(question)','task',uri,'plan',node.name),
      link('$(type-hierarchy)','graph',key,target.producer,uri),
      link(plan.destination?'$(play)':'$(play) Run','task',uri,'run',key))
    footer.appendMarkdown(actions.join('　'))
    contents.push(footer)
    return new v.Hover(contents)
  }
  return {hover,paint,dispose(){badge.dispose();for(const d of decorations.values()) d.dispose()}}
}
