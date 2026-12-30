// Long-lived, read-only client for native editor hosts. Each channel has one
// in-flight request. Aborting closes that connection and cancels its SQL stream.
import { spawn, execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { createInterface } from 'node:readline'
export { commitPage } from './archive/commits.js'

/** JSON of the owner, with integers beyond 2^53 as their digits. */
function decode(text) {
  return JSON.parse(text, (_key,value,context) => {
    if (typeof value !== 'number' || !Number.isInteger(value) || Number.isSafeInteger(value)) return value
    if (context?.source) return context.source
    throw Error('This host cannot display large integers losslessly')
  })
}
function ownerError(message) {
  if(/^(?:error: )?(?:early eof|unexpected host protocol|peer cancelled stream|host disconnected)$/i.test(message))
    return Error('The local owner disconnected. Refresh to reconnect. After a CLI upgrade, finish active runs and close clients for this store for 60 seconds before reopening. Check run history before retrying.')
  return Error(message)
}

function channel(binary, cwd, args) {
  let process, line, current, serial = 0, error = ''
  const queue = []
  function stop() {
    line?.close()
    process?.kill()
    process = undefined
  }
  function finish(err, value) {
    if (!current) return
    const entry = current
    current = undefined
    clearTimeout(entry.timer)
    entry.signal?.removeEventListener('abort',entry.abort)
    if (err) entry.reject(err)
    else entry.resolve(value)
    next()
  }
  function start() {
    error = ''
    const child = process = spawn(binary,[...args,'__editor'],{cwd,windowsHide:true})
    function lost(e) {
      if (process !== child) return
      stop()
      finish(ownerError(/unrecognized subcommand.*__editor/.test(error) ?
        'This CLI predates editor sessions. Build tl from the same revision and set tensorlane.executable.' :
        error.trim() || e?.message || 'Connection to tl closed. Refresh the project to reconnect.'))
    }
    child.on('error',lost).on('close',() => lost())
    child.stdin.on('error',lost)
    child.stderr.on('data',data => { error = (error + data).slice(-2000) })
    line = createInterface({input:child.stdout})
    line.on('line',text => {
      if (process !== child) return
      try {
        const response = decode(text)
        if (response.id !== current?.id) throw Error('Unexpected editor reply')
        if (response.reconnect) stop()
        finish(response.error ? ownerError(response.error) : null, response.result)
      } catch (e) { lost(e) }
    })
  }
  function next() {
    if (current || !queue.length) return
    const entry = current = queue.shift()
    if (entry.signal?.aborted) return finish(entry.signal.reason)
    if (!process) start()
    entry.timer = setTimeout(() => {
      stop()
      finish(Error('Tensorlane timed out. Check the project and coordinator.'))
    }, 30000)
    process.stdin.write(JSON.stringify({id:entry.id,...entry.body}) + '\n')
  }
  function request(body,signal) {
    return new Promise((resolve,reject) => {
      if (queue.length >= 16) throw Error('Too many pending requests')
      const entry = { body, signal, resolve, reject, id:++serial }
      entry.abort = () => {
        if (current === entry) {
          stop()
          finish(signal.reason)
        } else {
          const i = queue.indexOf(entry)
          if (i !== -1) queue.splice(i,1)
          reject(signal.reason)
        }
      }
      signal?.addEventListener('abort',entry.abort,{once:true})
      queue.push(entry)
      next()
    })
  }
  return {request, close() {
    const aborted = new DOMException('Session closed','AbortError')
    for (const e of queue.splice(0)) {
      e.signal?.removeEventListener('abort',e.abort)
      e.reject(aborted)
    }
    stop()
    finish(aborted)
  }}
}

// The session handshake also works with owners predating history requests.
// A cancelled stream can mean an older owner or a disconnect. Never replay a write.
function historyError(error) {
  if(/unknown variant .(tables|tags|failures|history_page).|missing field .file.|unrecognized subcommand.*__(un)?tag/.test(error.message))
    throw Error('This CLI lacks run history support. Set tensorlane.executable to the CLI built with this extension.')
  throw error
}

export function localClient(binary,cwd,store,branch) {
  const args = [...(store ? ['--store',store] : []), ...(branch ? ['--branch',branch] : [])]
  const control = channel(binary,cwd,args), reader = channel(binary,cwd,args)
  async function execute(verb,params,signal) {
    try {
      const {stdout} = await promisify(execFile)(binary,[...args,'--json',verb,...params],
        {cwd,signal,windowsHide:true,maxBuffer:2<<20})
      return decode(stdout)
    } catch(e) {
      signal?.throwIfAborted()
      // A terminal failed run has a nonzero exit code and a complete
      // observation on stdout. Preserve its ID for the run inspector.
      if(e.stdout?.trim()) {
        const info=decode(e.stdout)
        if(info.run_id && info.status) return info
        if(typeof info.error==='string') throw ownerError(info.error)
      }
      throw ownerError(e.stderr?.trim() || e.message)
    }
  }
  return {
    project: signal => control.request({method:'project'},signal),
    historyPage: (start,signal) => reader.request({method:'history_page',start},signal).catch(historyError),
    history: (branches,signal) => reader.request({method:'history',branches},signal),
    status: run => control.request({method:'status',run}),
    failures: (prefix='',after,signal) => reader.request({method:'failures',prefix,after},signal).catch(historyError),
    failure: (run,signal) => reader.request({method:'source',run,failure:true},signal).catch(historyError),
    sources: (run,after,signal) => reader.request({method:'source',run,after},signal).catch(historyError),
    source: (run,file,signal) => reader.request({method:'source',run,file},signal),
    plan: (target,options = {},signal) => control.request({method:'plan',target,...options},signal),
    inspect: (statement,read,signal) => reader.request({method:'inspect',statement,read},signal),
    async execute(verb,params,signal) {
      if (!['run','cancel','retry','wait'].includes(verb)) throw Error('Unsupported execution')
      return execute(verb,params,signal)
    },
    tags: (after,signal) => reader.request({method:'tags',after},signal).catch(historyError),
    tables: (commit,after,signal) => reader.request({method:'tables',commit,after},signal).catch(historyError),
    createTag: (name,commit,run) => execute('__tag',['--',name,commit,run]).catch(historyError),
    removeTag: (tag,version) => execute('__untag',['--',tag.name,tag.commit,version]).catch(historyError),
    close() {control.close(); reader.close()}
  }
}
