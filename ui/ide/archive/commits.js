// A revision page is a slice of a single immutable parent chain. Only "Latest"
// resolves the branch again. Keep one page of entries and a bounded trail of IDs.
export function commitPage(reader,entries,trail=[]) {
  const start=entries[0]?.commit
  const older=entries.at(-1)?.parent
  const newer=trail.at(-1)
  async function move(direction,signal) {
    const id=direction==='older'?older:direction==='newer'?newer:undefined
    if(!id) throw Error('No '+direction+' commits on this page')
    const rows=await reader.historyPage(id,signal)
    signal?.throwIfAborted()
    let expected=id
    if(!rows.length) throw Error('The saved commit is unavailable. Refresh history.')
    for(const entry of rows) {
      if(!expected || entry.commit!==expected) throw Error('The owner returned a different history. Refresh to reconnect.')
      expected=entry.parent
    }
    const back=direction==='older'?[...trail.slice(-31),start]:trail.slice(0,-1)
    return commitPage(reader,rows,back)
  }
  return {entries,start,older,newer,move}
}
