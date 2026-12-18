import {fieldType} from './plan.js'
const nameOf = key=>key?.split(':').at(-1)
export const keyFor = n=>[n.path,n.tables.join(','),n.name,n.tables.length?Object.keys(n.ports):n.id].join('|')
const portId=(id,port)=>id+':'+(port||'')

// Keep links keyed by the exact output port and column ordinal. An extend
// renames a scalar, while a tuple of tables gives each port its own owner.
function outputs(node,table,owners,ports) {
  return Object.entries(node.ports).flatMap(([port,fields])=>{
    const owner=owners.get(portId(node.id,port))
    const prefix=port && (nameOf(owner?.name)||(/^\d+$/.test(port)?'Output '+(Number(port)+1):port))
    // A pick can reverse, narrow or entirely hide a physical port. Keep
    // socket ordinals separate from the order used to draw the visible view.
    const physical=[]
    const projection=owner?owner.schema.flatMap(f=>{
      const ref=owner.columns[f.name]
      return ref?.node===node.id && (ref.port||'')===port && ref.column!=null?
        [[f,ref.column]]:[]
    }):fields.map((f,i)=>[f,i])
    const columns=projection.map(([visible,i])=>{
      const f=fields[i]||visible
      const field=f.binding||visible.name
      const name=f.binding || (prefix?
        (fields.length===1 && field==='value'?prefix:prefix+'.'+field):field)
      const source=owner||table
      const qualified=!port && !f.binding && field==='value' && owner
      return physical[i]={name,field,label:qualified?nameOf(owner.name)+'.value':name,
        type:fieldType(f),key:f.key,table:source?.name,stored:Boolean(source&&!source.temp)}
    })
    ports.set(portId(node.id,port),{columns,physical})
    return columns
  })
}

export function model(graph,collapsed,expand,selected=new Map()) {
  const edges=[],nodes=[], seen=new Set(), files=new Map(),owners=new Map(),ports=new Map()
  const views=new Map(),widths=new Map()
  for(const t of graph.tables) {
    if(t.imported) continue
    const port=portId(t.row.node,t.row.port)
    if(!views.has(port))views.set(port,[])
    views.get(port).push(t.name)
    const width=Object.values(t.columns).filter(c=>c.node===t.row.node && c.port===t.row.port).length
    const old=owners.get(port),choice=selected.get(port)
    if(!old || t.name===choice || (old.name!==choice && (width>widths.get(port) ||
      width===widths.get(port) && t.schema.length<old.schema.length))) {
      owners.set(port,t)
      widths.set(port,width)
    }
    for(const ref of [t.row,...Object.values(t.columns)]) {
      if(!files.has(ref.node)) files.set(ref.node,t)
    }
  }
  // Only fold a field into its own table when it has a single, named
  // producer and all its inputs are local. Branches and ports stay explicit.
  const inside=new Map(), byTable=new Map()
  if(!expand) for(const n of graph.nodes) {
    const t=files.get(n.id)
    if(!t || t.row.node===n.id || n.tables.length!==1 || n.kind!=='Compute' ||
        n.outputs.length!==1 || n.inputs.some(e=>e.id!==t.row.node))continue
    const view=selected.get(portId(t.row.node,t.row.port))
    if(view && view!==t.name) continue
    const cols=t.schema.filter(c=>t.columns[c.name]?.node===n.id)
    if(cols.length!==1)continue
    const field={name:cols[0].name,field:cols[0].name,key:cols[0].key,type:fieldType(cols[0]),table:t.name,stored:!t.temp,
      producer:n.id,owner:t.row.node,inputs:n.inputs.map(e=>e.column).filter(Boolean)}
    inside.set(n.id,field)
    if(!byTable.has(field.owner))byTable.set(field.owner,[])
    byTable.get(field.owner).push(field)
  }
  for(const n of graph.nodes) {
    if(inside.has(n.id))continue
    const t=owners.get(portId(n.id))||files.get(n.id)
    const file=n.path||t?.file||graph.file
    const columns=outputs(n,t,owners,ports)
    const multi=t?.row.node===n.id && Object.keys(n.ports).length>1
    const key=multi?undefined:t?.name||n.tables[0]
    const field=t && n.id!==t.row.node && columns.length===1 && columns[0].field
    columns.push(...byTable.get(n.id)||[])
    const viewId=portId(n.id)
    const aliases=!multi && !field && views.get(viewId)
    if(aliases && selected.has(viewId)) {
      const order=new Map(t.schema.map((f,i)=>[f.name,i]))
      columns.sort((a,b)=>order.get(a.field)-order.get(b.field))
    }
    const title=key?nameOf(key)+(field?'.'+field:''):n.name
    const folded=collapsed.has(keyFor(n))
    nodes.push({id:n.id,name:title,kind:'table',fileGroupId:'file:'+file,fileGroupLabel:file,
      columns:folded?[]:columns,collapsed:folded,key,field,stored:Boolean(!multi&&t&&!t.temp),
      views:aliases?.length>1?aliases:undefined,viewId})
  }
  // Producers can appear after their consumers in the compiler's node map.
  const cards=new Map(nodes.map(n=>[n.id,n]))
  for(const n of graph.nodes) {
    if(inside.has(n.id))continue
    const columns=ports.get(portId(n.id))?.columns||[]
    const named=new Set(n.inputs.filter(e=>e.column).map(e=>e.id))
    for(const e of n.inputs) {
      if(!e.column && named.has(e.id)) continue
      const source=inside.get(e.id)
      const from=source?.owner||e.id
      const physical=ports.get(portId(e.id,e.port))?.physical
      const column=source?.name||physical?.[e.ordinal]?.name||e.column
      const id=JSON.stringify([n.id,from,e.port,column])
      if(seen.has(id)) continue
      seen.add(id)
      const origin=cards.get(from), target=cards.get(n.id)
      if(!origin || !target) continue
      const hidden=e.column && physical && !physical[e.ordinal]
      const ref=hidden?column:column && column!==origin.field ? origin.name+'.'+column : origin.name
      const cross=origin.fileGroupId!==target.fileGroupId
      const label=(card,text)=>cross?card.fileGroupLabel.split('/').at(-1)+':'+text:text
      edges.push({from,to:n.id,fromPort:column&&!hidden?'outCol:'+column:null,
        toPort:columns.length===1?'inCol:'+columns[0].name:null,column,
        title:label(origin,ref)+' → '+label(target,target.name)})
    }
  }
  return {nodes,edges}
}
