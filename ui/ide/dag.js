import { $, esc, icon, notify } from './services.js'
import {fieldLabel,formula,invocation,operation,sizeLabels,tier,viewPicker} from './labels.js'
import {MAX_VIS_COLS} from './geometry.js'
import {route,spaceArrows} from './wires.js'
import {model,keyFor} from './topology.js'

function wire(edge,i,positions) {
  const {path,tips}=route(edge,positions)
  edge.tips=tips
  return `<g id="wire${i}" class="wire" style="--wire:${edge.color}">
    <title>${esc(edge.title)}</title>
    <path d="${path}"/><path class="hit" d="${path}"/>${tips.map(t=>`<use href="#arrow" transform="${t.transform}"/>`).join('')}</g>`
}

// Fieldgraph's node headers and typed wire colors, with current persistence names.
const nodeColor=n=>n.actor?'Actor':n.kind==='Compute'&&n.shape==='Reduce'?'Value':n.kind
const socketColor=type=>/\b(str|utf8)\b/i.test(type)?'#4ade80':/\b(int|float)\b/i.test(type)?'#38bdf8':
  /\b(blob|bytes)\b/i.test(type)?'#fb923c':/\btensor\b/i.test(type)?'#c084fc':'#60a5fa'
function sockets(n,layout) {
  const points=new Map()
  for(const [edges,side,top] of [[layout.incoming,'left','dstPortPos'],[layout.outgoing,'right','srcPortPos']]) {
    for(const edge of edges.get(n.id)||[]) {
      const point=edge[top]
      if(!point) continue
      const y=point.y-n.y
      points.set(side+y,`<i class="socket" style="${side}:-4px;top:${y-4}px;background:${edge.color}"></i>`)
    }
  }
  return [...points.values()].join('')
}
const nodeInfo=n=>[n.runtime||n.kind,n.kind==='Compute'?n.name:null,n.invocation,n.persist,n.status,n.reason,...n.work||[]].filter(Boolean).join(' · ')
const glyph=type=>icon(({Input:'table',Sql:'sql',Actor:'workers',Compute:'code',Value:'slice',
  Loop:'loop',Union:'union'})[type]||'graph')
const buttons=(n,readonly)=>`<button data-action="reveal">${icon("code")} Source</button>
  ${n.stored?`<button data-action="inspect">${icon("eye")} Inspect</button><button data-action="explain">${icon("question")} Explain</button>
    <button data-action="run" ${readonly?'disabled':''}>${icon('run')} Run…</button>`:''}`
let controller
export function dag(message,send,request,host) {
  if(!controller) controller=create(send,request,host)
  controller(message).catch(e=>notify(e.message))
}
function create(send,request,host) {
  $('#tools').innerHTML=`<label for="search">${icon("search")}</label><input type="search" id="search" placeholder="Find node…" aria-label="Find node">
    <span id="matches"></span><button id="refresh" title="Refresh plan">${icon('refresh')}</button>
    <button id="expand" title="Show computed columns as separate operations">Operations</button><button id="collapse">Collapse</button>
    <button id="reset" title="Reset node positions">${icon("graph")}</button><button id="minus" aria-label="Zoom out">${icon("minus")}</button>
    <button id="zoom" title="Reset zoom">100%</button><button id="plus" aria-label="Zoom in">${icon("plus")}</button>
    <button id="fit" title="Fit graph (0)">${icon("expand")} Fit</button>`
  const surface=$('#surface')
  surface.innerHTML=`<div id="canvas"><div id="world"></div><div id="map"></div>
    <div id="menu" hidden></div><div id="file-pill"></div>
    <div id="tiers"></div></div><div id="selection" class="row"></div>`
  const canvas=$('#canvas'),world=$('#world'),map=$('#map'),menu=$('#menu')
  const saved=host.getState()||{}
  let expand=!!saved.expand, active=saved.active, column=saved.column, graph, layout, reduced, stale, readonly, latest, revision=0, signature
  let zoom=saved.zoom||1,x=saved.x||0,y=saved.y||0, first=!saved.zoom
  let dragging, minimap, hits=[],hit=-1,op,byId,visible
  const positions=new Map(saved.positions||[]), collapsed=new Set(saved.collapsed||[])
  const views=new Map(saved.views||[])
  const coords=n=>({x:n.x+(positions.get(n.id)?.dx||0),y:n.y+(positions.get(n.id)?.dy||0)})
  const center=()=>[canvas.clientWidth/2,canvas.clientHeight/2]
  function save() {host.setState({expand,active,column,zoom,x,y,positions:[...positions],collapsed:[...collapsed],views:[...views]})}
  function transform() {
    $('#zoom').textContent=Math.round(zoom*100)+'%'
    world.style.setProperty('--tip-scale',Math.min(2,Math.max(.7,1/zoom)))
    world.style.transform=`translate(${x}px,${y}px) scale(${zoom})`
    canvas.style.backgroundPosition=x+'px '+y+'px'
    const viewport=$('#viewport')
    if(viewport) {
      viewport.setAttribute('x',-x/zoom)
      viewport.setAttribute('y',-y/zoom)
      viewport.setAttribute('width',canvas.clientWidth/zoom)
      viewport.setAttribute('height',canvas.clientHeight/zoom)
    }
    if(layout?.nodes.length>150) drawVisible()
  }
  let fitting=first
  new ResizeObserver(()=>{if(fitting)fit();else transform()}).observe(canvas)
  function fit() {
    fitting=true
    if(!layout)return
    const p=layout.nodes.map(n=>({...coords(n),w:n.w,h:n.h}))
    const l=Math.min(0,...p.map(n=>n.x-46)),t=Math.min(0,...p.map(n=>n.y-60))
    const w=Math.max(layout.bounds.width,...p.map(n=>n.x+n.w+40))-l
    const h=Math.max(layout.bounds.height,...p.map(n=>n.y+n.h+40))-t
    zoom=Math.min(1.3,canvas.clientWidth/w,canvas.clientHeight/h)
    x=(canvas.clientWidth-w*zoom)/2-l*zoom
    y=(canvas.clientHeight-h*zoom)/2-t*zoom
    transform()
    save()
  }
  function scale(factor,point=center()) {
    fitting=false
    const [u,w]=point,z=Math.max(.035,Math.min(3,zoom*factor))
    x=u-(u-x)*z/zoom
    y=w-(w-y)*z/zoom
    zoom=z
    transform()
    save()
  }
  function select(id,field,focus=false) {
    if(!layout)return
    column=field
    active=id
    const item=byId.get(id)
    const fieldInfo=item?.columns.find(c=>c.name===field)
    const selected=op.get(fieldInfo?.producer||id)
    const up=new Set(),down=new Set(),reached=new Set()
    function walk(next,dir) {
      const list=[id]
      for(let i=0;i<list.length;i++) {
        const cur=list[i]
        for(const e of next.get(cur)||[]) {
          if(cur===id && field && dir==='to' && e.column && e.column!==field && !item?.columns.some(c=>c.name===e.column&&c.inputs?.includes(field)))continue
          reached.add(e)
          if(!dir || (dir==='to'?down:up).has(e[dir]))continue
          ;(dir==='to'?down:up).add(e[dir])
          list.push(e[dir])
        }
      }
    }
    walk(layout.incoming,'from')
    walk(layout.outgoing,'to')
    reduced={up,down}
    for(const el of world.querySelectorAll('.block')) mark(el)
    spaceArrows(layout.edges,reached)
    for(const edge of layout.edges) {
      edge.element.classList.toggle('related',reached.has(edge))
      edge.tips.forEach((tip,i)=>edge.marks[i].style.display=tip.hidden?'none':'')
    }
    world.classList.toggle('selected',!!item)
    $('#selection').hidden=!stale && !item
    const issue=latest.issue
    $('#selection').innerHTML=stale?issue?
      `<span class="warn">Previous graph</span><button data-action="diagnostic">${esc(issue.location)}</button>
      <span class="flex" title="${esc(issue.detail)}">${esc(issue.detail)}</span>`:
      '<span class="warn">Previous graph · checking edits…</span>':
      item?`${viewPicker(item,field)}
        <span class="flex" title="${esc(nodeInfo(selected))}">${esc(selected.status||'')}</span>${buttons(fieldInfo||item,readonly)}`:
      `<span>${layout.nodes.length} operations · ${layout.edges.length} connections</span><span class="flex"></span>Drag to pan · Scroll to zoom · Double-click for source`
    if(item && focus) {
      fitting=false
      const p=coords(item)
      zoom=Math.max(zoom,1)
      x=center()[0]-(p.x+item.w/2)*zoom
      y=center()[1]-(p.y+item.h/2)*zoom
      transform()
    }
    save()
  }
  function mark(el) {
    const id=el.dataset.id
    el.classList.toggle('chosen',active===id)
    el.classList.toggle('upstream',!!reduced?.up.has(id))
    el.classList.toggle('downstream',!!reduced?.down.has(id))
    el.classList.toggle('found',hits.includes(id))
    el.querySelectorAll('[data-col]').forEach(c=>c.classList.toggle('focus',id===active&&c.dataset.col===column))
  }
  function card(n) {
    const a=op.get(n.id),p=coords(n), type=nodeColor(a)
    const el=document.createElement('article')
    el.className='block '+type+' '+a.persist
    el.dataset.id=n.id
    el.style.cssText=`left:${p.x}px;top:${p.y}px;width:${n.w}px;height:${n.h}px`
    el.title=nodeInfo(a)
    el.innerHTML=`<div class="node-head"><button data-toggle title="Toggle fields">${n.collapsed?'▸':'▾'}</button>
      <i class="light ${esc(a.status)}" title="${esc(a.status||'Unknown')}"></i>${glyph(type)}<b>${esc(n.name)}</b>
      <small>${esc(operation(a,n.name))}</small>
      <span class="tier ${esc(a.persist)}">${tier(a.persist)}</span></div>
      ${n.collapsed?'':`<div class="fields">
        ${n.topRows?`<div><em>${esc(invocation(a))}</em></div>`:''}
        ${n.columns.slice(0,MAX_VIS_COLS).map(c=>{
          const computed=op.get(c.producer)
          return `<div data-col="${esc(c.name)}" title="${esc(computed?nodeInfo(computed):c.type)}"><span>${esc(fieldLabel(c))}</span>
            ${computed?`<em class="formula">${esc(formula(computed))}</em><i class="light ${esc(computed.status)}"></i>`:''}
            <small>${esc(c.type)}</small></div>`
        }).join('')}
        ${n.columns.length>MAX_VIS_COLS?'+'+(n.columns.length-MAX_VIS_COLS)+' fields':''}</div>`}${sockets(n,layout)}`
    mark(el)
    return el
  }
  function drawVisible() {
    for(const n of layout.nodes) {
      const p=coords(n)
      const show=layout.nodes.length<=150 || ((p.x+n.w)*zoom+x>=-80 && p.x*zoom+x<canvas.clientWidth+80 &&
        (p.y+n.h)*zoom+y>=-80 && p.y*zoom+y<canvas.clientHeight+80)
      if(!show && visible.has(n.id)) {visible.get(n.id).remove();visible.delete(n.id)}
      else if(show && !visible.has(n.id)) {
        const el=card(n)
        world.append(el)
        visible.set(n.id,el)
      }
    }
  }
  function paint() {
    byId=new Map(layout.nodes.map(n=>[n.id,n]))
    const {width:w,height:h}=layout.bounds
    layout.incoming=new Map()
    layout.outgoing=new Map()
    $('#file-pill').title=graph.file
    $('#file-pill').innerHTML=`${icon("code")}<b>${esc(graph.file.split('/').at(-1))}</b>
      ${layout.nodes.length} node${layout.nodes.length===1?'':'s'} · ${layout.edges.length} wire${layout.edges.length===1?'':'s'}`
    $('#tiers').innerHTML=[...new Set(graph.nodes.map(n=>n.persist))].sort().map(p=>
      `<span class="tier ${esc(p)}">${tier(p)}</span>`).join('')
    const colors=new Map(layout.nodes.map(n=>[n.id,new Map(n.columns.map(c=>[c.name,socketColor(c.type)]))]))
    for(const e of layout.edges) {
      e.color=colors.get(e.from)?.get(e.column)||'#60a5fa'
      for(const [map,k] of [[layout.incoming,e.to],[layout.outgoing,e.from]]) {
        if(!map.has(k))map.set(k,[])
        map.get(k).push(e)
      }
    }
    world.innerHTML=layout.groups.map(g=>`<div class="file-box" style="left:${g.x}px;top:${g.y}px;width:${g.w}px;height:${g.h}px">
      <span title="${esc(g.id.slice(5))}">${icon('code')} ${esc(g.label)}</span></div>`).join('')+
      `<svg class="lines" style="width:${w}px;height:${h}px">
       <defs><path id="arrow" d="M-5 -4.5 L5 0 L-5 4.5 L-3 0Z"/></defs>
       ${layout.edges.map((e,i)=>wire(e,i,positions)).join('')}</svg>`
    world.querySelectorAll('.wire').forEach((el,i)=>{
      layout.edges[i].element=el
      layout.edges[i].marks=el.querySelectorAll('use')
    })
    visible=new Map()
    drawVisible()
    map.innerHTML=`<svg viewBox="0 0 ${w} ${h}">${layout.nodes.map(n=>{
      const p=coords(n)
      return `<rect class="${nodeColor(op.get(n.id))}" x="${p.x}" y="${p.y}" width="${n.w}" height="${n.h}" rx="7"/>`
    }).join('')}<rect id="viewport"/></svg>`
    if(first||fitting)fit()
    first=false
    transform()
    select(active,column)
    search()
  }
  function search() {
    const q=$('#search').value.toLowerCase().trim()
    hits=!q||!layout?[]:layout.nodes.filter(n=>[n.key,op.get(n.id).name,...op.get(n.id).outputs,...n.columns.flatMap(c=>[c.name,op.get(c.producer)?.name])].join(' ').toLowerCase().includes(q)).map(n=>n.id)
    $('#matches').textContent=q?hits.length+' found':''
    hit=-1
    for(const el of visible?.values()||[])mark(el)
  }
  $('#search').oninput=search
  $('#search').onkeydown=e=>{if(e.key==='Enter'&&hits.length)select(hits[++hit%hits.length],null,true)}
  $('#fit').onclick=fit
  $('#reset').onclick=()=>{
    if(!layout)return
    positions.clear()
    fitting=true
    paint()
    save()
  }
  window.addEventListener('keydown',e=>{
    if(e.ctrlKey||e.altKey||e.metaKey||e.target.matches('input,textarea,select'))return
    const action={'0':fit,'+':()=>scale(1.25),'=':()=>scale(1.25),'-':()=>scale(.8),
      '/':()=>$('#search').focus(),Escape:()=>{menu.hidden=true}}[e.key]
    if(action) {e.preventDefault();action()}
  })
  $('#zoom').onclick=()=>scale(1/zoom)
  $('#plus').onclick=()=>scale(1.25)
  $('#minus').onclick=()=>scale(.8)
  $('#refresh').onclick=()=>send('refresh')
  $('#selection').onchange=e=>{
    const item=byId.get(active)
    if(stale || !item?.views?.includes(e.target.value)) return
    views.set(item.viewId,e.target.value)
    column=undefined
    update(latest).catch(e=>notify(e.message))
  }
  $('#expand').onclick=()=>{
    expand=!expand
    if(expand && column) {
      const field=byId.get(active)?.columns.find(c=>c.name===column)
      if(field?.producer) {active=field.producer;column=undefined}
    }
    update(latest).catch(e=>notify(e.message))
  }
  $('#collapse').onclick=()=>{
    if(collapsed.size) collapsed.clear()
    else for(const n of graph.nodes) collapsed.add(keyFor(n))
    update(latest).catch(e=>notify(e.message))
  }
  canvas.onwheel=e=>{
    e.preventDefault()
    const r=canvas.getBoundingClientRect()
    scale(Math.exp(-e.deltaY*.0015),[e.clientX-r.left,e.clientY-r.top])
  }
  canvas.onpointerdown=e=>{
    if(e.button!==0 || e.target.closest('button,#menu,#map'))return
    menu.hidden=true
    const el=e.target.closest('.block')
    const id=el?.dataset.id, old=positions.get(id)
    dragging={id,el,u:e.clientX,v:e.clientY,x,y,dx:old?.dx||0,dy:old?.dy||0,column:e.target.closest('[data-col]')?.dataset.col}
    canvas.setPointerCapture(e.pointerId)
  }
  canvas.onpointermove=e=>{
    if(!dragging)return
    const d=dragging,dx=e.clientX-d.u,dy=e.clientY-d.v
    if(!d.moved && Math.abs(dx)+Math.abs(dy)<4)return
    d.moved=true
    fitting=false
    if(!d.el) {x=d.x+dx;y=d.y+dy;transform();return}
    positions.set(d.id,{dx:d.dx+dx/zoom,dy:d.dy+dy/zoom})
    const p=coords(byId.get(d.id))
    d.el.style.left=p.x+'px'
    d.el.style.top=p.y+'px'
    layout.edges.forEach((edge,i)=>{
      if(edge.to!==d.id && edge.from!==d.id)return
      const el=$('#wire'+i), {path,tips}=route(edge,positions)
      el.querySelectorAll('path').forEach(p=>p.setAttribute('d',path))
      const marks=el.querySelectorAll('use')
      if(tips.length && !marks.length) el.insertAdjacentHTML('beforeend',`<use href="#arrow" transform="${tips[0].transform}"/>`)
      marks.forEach((m,j)=>{
        if(tips[j]) m.setAttribute('transform',tips[j].transform)
        m.style.display=tips[j]?'':'none'
      })
    })
  }
  canvas.onlostpointercapture=()=>{
    if(!dragging)return
    const d=dragging
    dragging=null
    if(d.moved && d.el) paint()
    else if(!d.moved)select(d.id,d.column)
    save()
  }
  function action(type) {
    if(type==='diagnostic') return send(type)
    const n=byId?.get(active)
    const field=n?.columns.find(c=>c.name===column)
    if(!stale && n)send(type,{id:field?.producer||active,key:field?.table||n.key,column:field?.field||n.field})
    menu.hidden=true
  }
  canvas.ondblclick=()=>action('reveal')
  canvas.oncontextmenu=e=>{
    e.preventDefault()
    const id=e.target.closest('.block')?.dataset.id
    if(!id || stale)return
    select(id,e.target.closest('[data-col]')?.dataset.col)
    const item=byId.get(id)
    menu.innerHTML=buttons(item.columns.find(c=>c.name===column)||item,readonly)
    menu.style.left=Math.min(e.clientX,canvas.clientWidth-140)+'px'
    menu.style.top=Math.min(e.clientY-canvas.getBoundingClientRect().top,canvas.clientHeight-160)+'px'
    menu.hidden=false
  }
  surface.onclick=e=>{
    const button=e.target.closest('button')
    if(button?.dataset.action) action(button.dataset.action)
    if(button?.hasAttribute('data-toggle')) {
      const k=keyFor(op.get(button.closest('.block').dataset.id))
      if(collapsed.has(k))collapsed.delete(k)
      else collapsed.add(k)
      update(latest).catch(e=>notify(e.message))
    }
  }
  map.onpointerdown=e=>{map.setPointerCapture(e.pointerId);minimap=true;map.onpointermove(e)}
  map.onlostpointercapture=()=>{minimap=false;save()}
  map.onpointermove=e=>{
    if(!minimap)return
    fitting=false
    const p=new DOMPoint(e.clientX,e.clientY).matrixTransform(map.firstElementChild.getScreenCTM().inverse())
    x=center()[0]-p.x*zoom;y=center()[1]-p.y*zoom
    transform()
  }
  async function update(m) {
    latest={...m,active:undefined}
    graph=m.graph
    readonly=m.readonly
    stale=m.stale
    if(stale) menu.hidden=true
    const previous=op?.get(active)
    op=new Map(graph.nodes.map(n=>[n.id,n]))
    if(m.active) {active=m.active;column=undefined}
    if(previous && !op.has(active)) active=graph.nodes.find(n=>keyFor(n)===keyFor(previous))?.id
    const modelData=model(graph,collapsed,expand,views)
    sizeLabels(modelData.nodes,op,world)
    const key=JSON.stringify(modelData)
    $('#expand').innerHTML=expand?icon('table')+' Tables':icon('code')+' Operations'
    $('#collapse').innerHTML=collapsed.size?icon('expand')+' Expand':icon('shrink')+' Collapse'
    $('#expand').hidden=!expand && modelData.nodes.length===graph.nodes.length && !collapsed.size
    if(active && !expand) {
      const owner=modelData.nodes.find(n=>n.columns.some(c=>c.producer===active))
      if(owner) {column=owner.columns.find(c=>c.producer===active).name;active=owner.id}
    }
    if(key!==signature) {
      const epoch=++revision
      $('#matches').textContent='Arranging…'
      const next=await request('layout',modelData)
      if(epoch!==revision||!next)return
      layout=next
      signature=key
    }
    paint()
  }
  return update
}
