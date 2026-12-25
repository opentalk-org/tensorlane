import {quote} from './plan.js'

// The owner only certifies primitive and list cells. Keep the rendering
// budget shared by every argument, including repeated uses of one input.
function pythonInputs(spec,row,info,snapshot) {
  const valid=s=>/^[a-zA-Z_]\w*$/.test(s) && !/^(?:False|None|True|and|as|assert|async|await|break|class|continue|def|del|elif|else|except|finally|for|from|global|if|import|in|is|lambda|nonlocal|not|or|pass|raise|return|try|while|with|yield)$/.test(s)
  if(!valid(spec.symbol) || !spec.file.endsWith('.py')) return
  const path=spec.file.slice(0,-3).split('/')
  if(!path.every(valid) || !Object.keys(spec.named).every(valid)) return
  let cells=4096, remaining=65536
  function encode(v,type) {
    if(--cells<0 || !type) return
    if(type.endsWith('?')) {
      type=type.slice(0,-1)
      // Nonfinite floats can also be encoded as JSON null.
      if(v===null) return type==='float'?undefined:'None'
    }
    if(type.startsWith('list[') && type.endsWith(']') && Array.isArray(v)) {
      if(v.length>cells) return
      const items=[]
      for(const value of v) {
        const item=encode(value,type.slice(5,-1))
        if(item===undefined) return
        items.push(item)
      }
      return '['+items.join(', ')+']'
    }
    if(typeof v==='string' && (remaining-=v.length)<0) return
    if(type==='bytes' && typeof v==='string' && /^(?:[0-9a-f]{2})*$/i.test(v)) return 'b"".fromhex("'+v+'")'
    if(type==='bool' && typeof v==='boolean') return v?'True':'False'
    if(type==='str' && typeof v==='string') return JSON.stringify(v)
    if(type==='int' && (Number.isSafeInteger(v) || typeof v==='string' && /^-?\d+$/.test(v))) return String(v)
    if(type==='float' && Number.isFinite(v)) {
      if(Object.is(v,-0)) return '-0.0'
      return String(v)+(/^-?\d+$/.test(String(v))?'.0':'')
    }
  }
  const literal=name=>Object.hasOwn(row,name)?encode(row[name],info.columns[name]?.display_type):undefined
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
from ${path.join('.')} import ${spec.symbol} as _op
import inspect

if inspect.isclass(_op):
    _op = _op()
result = _op(${args.join(', ')})
if inspect.iscoroutine(result):
    import asyncio
    result = asyncio.run(result)
`}
}

// One pinned inspection returns the whole bounded path. Read at most one
// additional input projection for a Python call, independent of path length.
export async function lineage(read,commit,selected,signal) {
  const {table,position,id,column,stage}=selected
  if(column!==undefined && (typeof column!=='string' || !column)) throw Error('Invalid column')
  if(stage!==undefined && (!Number.isInteger(stage)||stage<0)) throw Error('Invalid trace step')
  async function get({table,position,id,producer,port},fields) {
    if(!Number.isSafeInteger(position) || position<0) throw Error('Invalid row position')
    const projection=fields?[...new Set(fields)].map(quote).join(', '):column?quote(column):'*'
    const sql=`SELECT _pos, _id, ${projection} FROM ${quote(table)} WHERE _pos=${position} LIMIT 1`
    const {snapshot,rows}=await read(sql,{block:0,position,trace:!fields,trace_column:fields?undefined:column},signal)
    const row=rows[0], info=snapshot.tables[table]
    if(!info || snapshot.commit!==commit || row?._id!==id || row?._pos!==position ||
        fields && (info.producer!==producer || info.port!==port)) {
      throw Error('Row identity no longer matches the selected snapshot')
    }
    return {snapshot,info,row}
  }
  const {snapshot,info,row}=await get(selected)
  if(!snapshot.lineage) throw Error('This owner does not support row lineage. Reopen with the matching Tensorlane CLI.')
  if(column && (snapshot.traced?.name!==column || !Object.hasOwn(info.columns,column) || !Object.hasOwn(row,column))) {
    throw Error('The saved snapshot could not verify this column. Check the Tensorlane CLI version.')
  }
  const columns=Object.keys(info.columns)
  /** @type {any[]} */
  const trace=[{node:column?info.columns[column].producer:info.producer,kind:column?'Stored column':'Stored output',
    table,row_id:id,position,port:snapshot.traced?.port??info.port,
    op_hash:snapshot.traced?.operation??info.operation,snapshot:commit,columns:column?[column]:columns,values:row}]
  let requested=false
  for(const link of snapshot.lineage) {
    /** @type {any} */
    const step={node:link.producer,kind:link.relation,table:link.table,position:link.position,
      row_id:link.id,snapshot:commit,emission:link.emission,port:link.port}
    trace.push(step)
    const spec=link.python
    if(!spec) continue
    if(requested || stage!==undefined && stage!==trace.length-1) {
      step.available=spec.symbol
      continue
    }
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
  if(stage!==undefined && !requested) throw Error('No verified inputs for this step')
  return {row:{_pos:position,_id:id},trace,columns,column,run_id:snapshot.run_id,git_sha:snapshot.git_sha}
}
