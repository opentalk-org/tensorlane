// Translate Workbench requests to the owner's pinned SQL reader. The cursor
// includes both block and position because deletion can leave sparse pages.
import {quote} from './plan.js'
import {lineage} from './lineage.js'

function literal(x) {
  if (typeof x==='number' && Number.isFinite(x) || typeof x==='boolean') return String(x)
  if (typeof x==='string') return "'" + x.replaceAll("'","''") + "'"
  throw Error('Sort on a scalar column')
}
function position(p) {
  if (!Number.isSafeInteger(p) || p<0) throw Error('Invalid row position')
  return p
}
function after(sort,desc,cursor) {
  if (cursor.pos == null) return ''
  const pos = '_pos > '+position(cursor.pos)
  if (!sort) return pos
  const key=quote(sort)
  if (cursor.value==null) return key+' IS NULL AND '+pos
  const value=literal(cursor.value)
  return `${key} IS NULL OR ${key} ${desc?'<':'>'} ${value} OR (${key} = ${value} AND ${pos})`
}
const types = { '89504e470d0a1a0a':'image/png', ffd8ff:'image/jpeg', '47494638':'image/gif',
  '494433':'audio/mpeg', '664c6143':'audio/flac', '4f676753':'audio/ogg' }
function rich(value) {
  if(typeof value !== 'string' || value.length%2 || !/^[a-f0-9]+$/i.test(value)) return
  const hex=value.slice(0,24).toLowerCase()
  if(hex.startsWith('52494646') && hex.endsWith('57415645')) return 'audio/wav'
  if(hex.startsWith('52494646') && hex.endsWith('57454250')) return 'image/webp'
  return Object.entries(types).find(([header])=>hex.startsWith(header))?.[1]
}

export function inspection(client,commit,live=false) {
  const values = new Map()
  const read=(statement,opts,signal) => client.inspect(statement,{commit,live,...opts},signal)
  async function rows(q,signal) {
    const {table, filter, jump, desc, sort} = q
    const limit=Math.min(250,position(q.limit))
    const cursor=typeof q.position==='object'?q.position:{block:0}
    const tests=[filter,after(sort,desc,cursor)]
    if (jump) tests.push('_pos >= '+position(q.position))
    const where=tests.filter(Boolean).map(test=>'('+test+')').join(' AND ')
    const order=sort ? quote(sort)+(desc?' DESC':' ASC')+' NULLS LAST, _pos' : '_pos'
    const sql = `SELECT _pos, _id, * FROM ${quote(table)}${where?' WHERE '+where:''} ORDER BY ${order} LIMIT ${limit+1}`
    const opts=sort?{}:{block:position(cursor.block),position:jump?q.position:undefined}
    const page=await read(sql,opts,signal)
    const info=page.snapshot.tables[table]
    if(!info || page.snapshot.commit!==commit) throw Error('Stored output is unavailable at this revision')
    const more=page.rows.length>limit
    const rows=page.rows.slice(0,limit)
    const last=rows.at(-1)
    const next=more?{block:info.block,pos:position(last._pos),value:sort?last[sort]:undefined}:
      info.next<info.blocks?{block:info.next}:null
    // Media handles expire with the visible page.
    if(!q.continuation) values.clear()
    const schema=page.columns.map(c=>{
      if (c.type.includes('Binary')) for(const row of rows) {
        const v=row[c.name], mime=rich(v)
        if (!mime) continue
        const media=crypto.randomUUID()
        values.set(media,v)
        row[c.name]={media,mime,length:v.length/2}
      }
      const field=info.columns[c.name]
      return {...c,type:field?.display_type||c.type,node:field?.producer??info.producer,version:field?.version,key:field?.key}
    })
    return {rows,columns:schema.map(c=>c.name),schema,total:info.rows,next,scanned:null}
  }
  return {
    async request(route,body,signal) {
      if(route==='rows') return rows(body,signal)
      if(route==='trace') return lineage(read,commit,body,signal)
      if(route==='media') {
        const hex=values.get(body.ticket)
        if (!hex) throw Error('Reopen the row for a fresh media preview')
        return hex.slice(body.start*2,(body.end+1)*2)
      }
      if(route!=='sql') throw Error('Unknown inspection method')
      const result=await read(body.sql,{},signal)
      return {columns:result.columns.map(c=>c.name),rows:result.rows}
    },
    async compare(table,other,signal) {
      const sql='SELECT _pos FROM '+quote(table)+' LIMIT 0'
      const get=async commit=>(await client.inspect(sql,{commit,block:0,live:false},signal)).snapshot.tables[table]
      const a=await get(other), b=await get(commit)
      if(!a || !b) throw Error('Table unavailable in one of the selected snapshots')
      const fields=[...new Set([...Object.keys(a.columns),...Object.keys(b.columns)])]
      return {other,commit,before:a.rows,after:b.rows,domain:a.domain===b.domain,changes:fields.map(name=>{
        const x=a.columns[name], y=b.columns[name]
        const status=!x?'Added':!y?'Removed':!x.version||!y.version?'Unavailable':x.version!==y.version?'Changed':
          x.producer===y.producer?'Unchanged':'Producer changed'
        return {name,status}
      })}
    }
  }
}
