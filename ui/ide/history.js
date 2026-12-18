import {esc,fmt,icon,short} from '../presentation.js'

// The catalog supplies one parent per commit. Clocks can tie or drift, so
// order children before parents and use the time only between independent tips.
export function commitGraph(entries,head) {
  const byId=new Map(entries.map(row=>[row.commit,row]))
  const children=new Map()
  for(const {parent} of byId.values()) if(byId.has(parent)) children.set(parent,(children.get(parent)||0)+1)
  const ready=[...byId.values()].filter(row=>!children.has(row.commit))
  const lanes=[],rows=[]
  let color=1
  while(ready.length) {
    ready.sort((a,b)=>b.created_at-a.created_at || Number(b.commit===head)-Number(a.commit===head))
    const entry=ready.shift(), {commit,parent}=entry
    const before=lanes.slice()
    let lane=lanes.findIndex(l=>l.id===commit)
    if(lane===-1) {
      lane=lanes.length
      lanes.push({id:commit,color:commit===head?0:color++})
    }
    const current=lanes[lane]
    const joined=lanes.find(l=>l.id===parent)
    const next=joined || {id:parent,color:current.color}
    if(!parent || joined || !byId.has(parent)) lanes.splice(lane,1)
    else lanes[lane]=next
    const edges=[]
    for(const [i,l] of before.entries()) {
      if(l.id===commit) edges.push({from:i,to:lane,color:l.color,end:true})
      else edges.push({from:i,to:lanes.indexOf(l),color:l.color})
    }
    if(parent) edges.push({from:lane,to:byId.has(parent)?lanes.indexOf(next):lane,
      start:true,color:current.color,cut:!byId.has(parent)})
    rows.push({entry,lane,color:current.color,edges,width:Math.max(lane+1,before.length,lanes.length)})
    if(byId.has(parent)) {
      const remaining=children.get(parent)-1
      children.set(parent,remaining)
      if(!remaining) ready.push(byId.get(parent))
    }
  }
  return rows
}

const tint=n=>'track'+(n===0?0:1+(n-1)%5)
const x=i=>11+i*11
function drawing(row,selected) {
  const paths=row.edges.map(({from,to,start,end,color,cut})=>{
    const a=x(from),b=x(to),y=start?11:0,z=end?11:22
    const path=a===b?'V'+z:'C'+a+' '+(start?18:11)+' '+b+' '+(start?15:11)+' '+b+' '+z
    return `<path class="${tint(color)}" d="M${a} ${y} ${path}" ${cut?'stroke-dasharray="2 2"':''}/>`
  }).join('')
  const cx=x(row.lane)
  return `<svg aria-hidden="true" class="rail" height="22" width="${11+11*row.width}">${paths}
    <circle class="${tint(row.color)}" cx="${cx}" cy="11" r="${selected?7:5}"/>
    ${selected?`<circle class="center" cx="${cx}" cy="11" r="2"/>`:''}</svg>`
}
const target='<svg viewBox="0 0 16 16" aria-hidden="true"><circle cx="8" cy="8" r="6.5"/><circle cx="8" cy="8" r="4"/><circle cx="8" cy="8" r="1" fill="currentColor"/></svg>'
function message(h) {
  return h.run_message || fmt(h.completed_rows)+' completed rows'
}

export function mountHistory(host,root) {
  let selected=host.getState()?.selected
  const send=(action,project,commit)=>host.postMessage({action,project,commit})
  function render(project,multi) {
    const {id,entries,branch,refs,head,pinned,warning}=project
    const graph=commitGraph(entries,head)
    const labels=new Map()
    for(const ref of refs) {
      const group=labels.get(ref.commit)||[]
      if(ref.name===branch) group.unshift(ref.name)
      else group.push(ref.name)
      labels.set(ref.commit,group)
    }
    const list=graph.map(row=>{
      const h=row.entry, current=h.commit===(pinned||head), names=labels.get(h.commit)||[]
      const info=[message(h),...names,h.commit,new Date(h.created_at*1000).toLocaleString(),h.status].join('\n')
      const first=names[0]
      return `<button type="button" class="commit${current?' current':''}" data-id="${esc(h.commit)}"
        title="${esc(info)}" aria-expanded="false">${drawing(row,current)}
        <span class="subject">${esc(message(h))}</span><small>${esc(short(h.commit))}</small>
        ${first?`<span class="ref ${tint(row.color)}">${first===branch?target:icon('branch')}${esc(first)}${names.length>1?' +'+(names.length-1):''}</span>`:''}</button>`
    }).join('')
    const section=document.createElement('section')
    section.innerHTML=`${multi?`<button class="repo">${icon('storage')} ${esc(project.name)} · ${esc(branch)}</button>`:''}
      <div class="rows">${list}</div>
      ${warning||!list?`<p>${esc(warning||'No published commits on '+branch)}</p>`:''}
      <div class="details" hidden></div>`
    root.appendChild(section)
    const details=section.querySelector('.details')
    const buttons=[...section.querySelectorAll('.commit')]
    function select(btn) {
      const h=entries.find(h=>h.commit===btn?.dataset.id)
      for(const row of buttons) row.setAttribute('aria-expanded',row===btn?'true':'false')
      details.hidden=!h
      selected=h?{id,commit:h.commit}:undefined
      host.setState({selected})
      if(!h)return
      const refs=labels.get(h.commit)||[]
      const diff=h.local&&h.run_id&&project.file
      details.innerHTML=`<b>${esc(message(h))}</b>
        <div>${esc(refs.join(', ')||h.branch)} · ${esc(short(h.commit))} · ${esc(new Date(h.created_at*1000).toLocaleString())}</div>
        <div>${esc(h.status)} · ${fmt(h.completed_rows)} completed rows${h.git_sha?' · Git '+esc(short(h.git_sha)):''}</div>
        <div class="actions">
        ${h.local?`<button data-action="inspect">${icon('eye')} Inspect</button>
        <button data-action="pin">${icon('history')} ${h.commit===pinned?'Return to head':'Pin'}</button>
        ${h.run_id?'<button data-action="run">Run details</button>':''}
        ${diff?'<button data-action="diff">Compare source</button>':''}`:
        '<button data-action="branch">Select branch…</button>'}
        <button data-action="copy">Copy ID</button></div>`
    }
    if(selected?.id===id)select(buttons.find(b=>b.dataset.id===selected.commit))
    section.onclick=e=>{
      const b=e.target.closest('button')
      if(!b)return
      if(b.classList.contains('repo'))return send('branch',id)
      if(b.dataset.action)return send(b.dataset.action,id,selected?.commit)
      select(b.getAttribute('aria-expanded')==='true'?undefined:b)
      if(!details.hidden) details.scrollIntoView({block:'nearest'})
    }
    section.onkeydown=e=>{
      const i=buttons.indexOf(e.target)
      if(e.key==='Escape') {select();return}
      if(i<0)return
      const next=({ArrowUp:i-1,ArrowDown:i+1,Home:0,End:buttons.length-1})[e.key]
      if(next!=null) {e.preventDefault();buttons[next]?.focus()}
    }
  }
  window.addEventListener('message',e=>{
    if(!Array.isArray(e.data?.projects))return
    const focus=document.activeElement?.dataset.id
    root.replaceChildren()
    e.data.projects.forEach(project=>render(project,e.data.projects.length>1))
    if(!root.childElementCount)root.textContent='Open a saved pipeline to see its history.'
    if(focus) Array.from(root.querySelectorAll('.commit')).find(b=>b.dataset.id===focus)?.focus({preventScroll:true})
  })
  send('ready')
}
