import {quote} from './plan.js'

// Render only scalar arguments mapped by the archived compiler. No evaluation,
// dynamic imports or dependence on a newer local checkout.
function pythonInputs(spec,row,info,snapshot) {
  const valid=s=>/^[a-zA-Z_]\w*$/.test(s)
  if(!valid(spec.symbol) || !spec.file.endsWith('.py')) return
  const path=spec.file.slice(0,-3).split('/')
  if(!path.every(valid) || !Object.keys(spec.named).every(valid)) return
  const literal=name=>{
    const v=row[name], type=info.columns[name]?.display_type
    if(type==='bool' && typeof v==='boolean') return v?'True':'False'
    if(type==='str' && typeof v==='string' && v.length<65536) return JSON.stringify(v)
    if(type==='int' && (Number.isSafeInteger(v) || typeof v==='string' && /^-?\d+$/.test(v))) return String(v)
    if(type==='float' && Number.isFinite(v)) {
      if(Object.is(v,-0)) return '-0.0'
      return String(v)+(/^-?\d+$/.test(String(v))?'.0':'')
    }
  }
  const args=spec.positional.map(literal)
  for(const [key,name] of Object.entries(spec.named)) {
    const value=literal(name)
    if(value===undefined) return
    args.push(key+'='+value)
  }
  if(args.includes(undefined) || !/^[0-9a-f]{7,64}$/.test(snapshot.git_sha)) return
  const call=spec.symbol+'('+args.join(', ')+')'
  if(call.length>65536) return
  return {call,code:`# Run from the project at Git revision ${snapshot.git_sha}
from ${path.join('.')} import ${spec.symbol}

result = ${call}
`}
}

// One pinned inspection returns the whole bounded path. Read at most one
// additional input projection for a Python call, independent of path length.
export async function lineage(read,commit,selected,signal) {
  async function get({table,position,id,producer,port},fields) {
    if(!Number.isSafeInteger(position) || position<0) throw Error('Invalid row position')
    const projection=fields?[...new Set(fields)].map(quote).join(', '):'*'
    const sql=`SELECT _pos, _id, ${projection} FROM ${quote(table)} WHERE _pos=${position} LIMIT 1`
    const {snapshot,rows}=await read(sql,{block:0,position,trace:!fields},signal)
    const row=rows[0], info=snapshot.tables[table]
    if(!info || snapshot.commit!==commit || row?._id!==id || row?._pos!==position ||
        fields && (info.producer!==producer || info.port!==port)) {
      throw Error('Row identity no longer matches the selected snapshot')
    }
    return {snapshot,info,row}
  }
  const {table,position,id}=selected
  const {snapshot,info,row}=await get(selected)
  if(!snapshot.lineage) throw Error('This owner does not support row lineage. Reopen with the matching Tensorlane CLI.')
  const trace=[{node:info.producer,kind:'Stored output',table,row_id:id,position,
    op_hash:info.operation,snapshot:commit,columns:Object.keys(info.columns),values:row}]
  const extended=new Map()
  for(const [name,col] of Object.entries(info.columns)) {
    if(col.producer===info.producer || !col.version) continue
    if(!extended.has(col.producer)) extended.set(col.producer,[])
    extended.get(col.producer).push(name)
  }
  for(const [node,columns] of extended) trace.push({node,table,columns,kind:'Extended column',row_id:id,position,snapshot:commit})
  let requested=false
  for(const link of snapshot.lineage) {
    const step={node:link.producer,kind:link.relation,table:link.table,position:link.position,
      row_id:link.id,snapshot:commit,emission:link.emission}
    trace.push(step)
    const spec=link.python
    if(!spec || requested) continue
    requested=true
    const fields=[...spec.positional,...Object.values(spec.named)]
    try {
      const input=await get(link,fields)
      step.op_hash=input.info.operation
      step.columns=[...new Set(fields)]
      step.values=input.row
      step.python=pythonInputs(spec,input.row,input.info,snapshot)
    } catch(e) {
      if(signal?.aborted) throw e
      step.error=e.message
    }
  }
  return {row:{_pos:position,_id:id},trace,run_id:snapshot.run_id,git_sha:snapshot.git_sha}
}
