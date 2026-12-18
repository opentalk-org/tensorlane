// Long-lived, read-only client for native editor hosts. Each channel has one
// in-flight request. Aborting closes that connection and cancels its SQL stream.
import { spawn, execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { createInterface } from 'node:readline'

function decode(text) {
  return JSON.parse(text, (_key,value,context) => {
    if (typeof value !== 'number' || !Number.isInteger(value) || Number.isSafeInteger(value)) return value
    if (context?.source) return context.source
    throw Error('This host cannot display large integers losslessly')
  })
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
      finish(Error(/unrecognized subcommand.*__editor/.test(error) ?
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
        finish(response.error ? Error(response.error) : null, response.result)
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

export function localClient(binary,cwd,store,branch) {
  const args = [...(store ? ['--store',store] : []), ...(branch ? ['--branch',branch] : [])]
  const control = channel(binary,cwd,args), reader = channel(binary,cwd,args)
  return {
    project: signal => control.request({method:'project'},signal),
    history: (branches,signal) => reader.request({method:'history',branches},signal),
    status: run => control.request({method:'status',run}),
    source: (run,file,signal) => reader.request({method:'source',run,file},signal),
    plan: (target,options = {},signal) => control.request({method:'plan',target,...options},signal),
    inspect: (statement,read,signal) => reader.request({method:'inspect',statement,read},signal),
    async execute(verb,params,signal) {
      if (!['run','cancel','retry'].includes(verb)) throw Error('Unsupported execution')
      try {
        const {stdout} = await promisify(execFile)(binary,[...args,'--json',verb,...params],
          {cwd,signal,windowsHide:true,maxBuffer:2<<20})
        return decode(stdout)
      } catch(e) {
        // A terminal failed run has a nonzero exit code and a complete
        // observation on stdout. Preserve its ID for the run inspector.
        if(e.stdout?.trim()) {
          const info=decode(e.stdout)
          if(info.run_id && info.status) return info
        }
        throw Error(e.stderr?.trim() || e.message)
      }
    },
    close() {control.close(); reader.close()}
  }
}
