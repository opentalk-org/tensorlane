import { api } from './ide/services.js'

async function connect() {
  const service = navigator.serviceWorker
  if (!service || !location.pathname.endsWith('/') && !location.pathname.endsWith('/index.html')) return false
  await service.register('/playback.js')
  await service.ready
  if (!service.controller) {
    await new Promise(resolve => {
      service.addEventListener('controllerchange',resolve,{once:true})
      setTimeout(resolve,2000)
    })
  }
  return Boolean(service.controller)
}

export async function play(el, ticket, signal) {
  if (!await connect().catch(() => false) || signal.aborted) return false
  const id = crypto.randomUUID()
  const worker = navigator.serviceWorker
  async function send({source, data, ports}) {
    if (source !== worker.controller || data.id !== id || !ports[0]) return
    try {
      const r = await api('media/' + ticket,{headers:{Range:data.range}, signal})
      const bytes = await r.arrayBuffer()
      const headers = {}
      for (const key of ['content-length','content-type','content-range','accept-ranges','cache-control'])
        headers[key] = r.headers.get(key)
      ports[0].postMessage({bytes, headers, status:r.status}, [bytes])
    } catch { ports[0].postMessage(null) }
  }
  worker.addEventListener('message',send)
  signal.addEventListener('abort', () => {
    worker.removeEventListener('message',send)
    el.pause()
    el.removeAttribute('src')
    el.load()
  }, {once:true})
  el.preload = 'metadata'
  el.src = '/preview/' + id
  return true
}
