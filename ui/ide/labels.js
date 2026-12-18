import {MAX_VIS_COLS} from './geometry.js'
import {esc} from './services.js'
import {displayNames} from './plan.js'

export function viewPicker(item,field) {
  const suffix=field && item.field!==field?'.'+esc(field):''
  if(!item.views)return '<b>'+esc(item.name)+suffix+'</b>'
  const label=displayNames(item.views.map(name=>({name})))
  return '<select aria-label="Table view">'+item.views.map(name=>
    `<option value="${esc(name)}"${name===item.key?' selected':''}>${esc(label(name))}</option>`
  ).join('')+'</select>'+(suffix?'<b>'+suffix+'</b>':'')
}

export const tier=p=>p==='Stored'?'● Stored':p==='Ephemeral'?'○ Ephemeral':'◐ Auto'
export const fieldLabel=c=>(c.key?'◆ ':'')+(c.label||c.name)
export const formula=op=>'ƒ '+op.name
export const invocation=op=>op.invocation||(op.kind==='Sql'?(op.incremental?'Incremental SQL':'Full SQL'):'Input')
export const operation=(op,title)=>op.name===title?'':op.kind==='Sql'?'SQL':op.kind==='Compute'?op.name:''

// Measure in the editor's font before sending the graph to ELK. No DOM
// measurement per node, including nodes outside the visible viewport.
export function sizeLabels(nodes,ops,world) {
  const family=getComputedStyle(world).getPropertyValue('--mono')
  function measure(font) {
    const ctx=document.createElement('canvas').getContext('2d')
    ctx.font=font+' '+family
    const widths=new Map()
    return label=>{
      if(!widths.has(label)) widths.set(label,Math.ceil(ctx.measureText(label).width))
      return widths.get(label)
    }
  }
  const title=measure('700 12px'), text=measure('11.5px'), detail=measure('10.5px')
  const badge=measure('700 9px'), type=measure('10px')
  const files=new Map()
  for(const n of nodes) {
    const name=n.fileGroupLabel.split('/').at(-1)
    if(!files.has(name)) files.set(name,n.fileGroupLabel)
    else if(files.get(name)!==n.fileGroupLabel) files.set(name,null)
  }
  for(const n of nodes) {
    const op=ops.get(n.id)
    const file=n.fileGroupLabel.split('/').at(-1)
    if(files.get(file)) n.fileGroupLabel=file
    // Header chrome includes toggle, light, icon, gaps and badge padding.
    let width=104+title(n.name)+detail(operation(op,n.name))+badge(tier(op.persist).toUpperCase())
    width=Math.max(width,20+text(n.fileGroupLabel)) // file box adds 20px on each side
    if(!n.collapsed) {
      width=Math.max(width,32+detail(invocation(op)))
      for(const c of n.columns.slice(0,MAX_VIS_COLS)) {
        const producer=ops.get(c.producer)
        const extra=producer?18+detail(formula(producer)):0
        width=Math.max(width,37+text(fieldLabel(c))+extra+type(c.type))
      }
    }
    n.labelWidth=width
  }
}
