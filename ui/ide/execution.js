// A failed assignment can stop before it reports any row failures. Counters
// describe recorded progress. They never identify the input that threw.
export function executionSummary(job) {
  const p=job.progress||job
  const status=job.status || (typeof p.state==='string'?p.state:Object.keys(p.state||{})[0]) || 'Unknown'
  const failed=/^(failed|partial)$/i.test(status)
  const failedRows=failed && !Number(p.failed_rows)?null:p.failed_rows
  const cause=job.error?.Runtime ?? job.error
  const raw=typeof cause==='string'?cause:cause?JSON.stringify(cause,null,2):''
  // A worker diagnostic: one message line, Python's marker, then one
  // indented call site per line (tl_core::TRACEBACK).
  const sep='\nTraceback (most recent call last):\n'
  const split=raw.indexOf(sep)
  const message=split<0?raw:raw.slice(0,split)
  const trace=split<0?'':raw.slice(split+sep.length).split('\n').map(line=>line.trim()).join('\n')
  return {status,failed,failedRows,message,trace}
}
