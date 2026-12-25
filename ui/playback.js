// The native player has no API to attach the Workbench bearer token. Ask only
// the tab that owns this request to read the selected range. Neither the
// credential nor the media ticket enters a player URL or a browser cache.
self.addEventListener('install', event => event.waitUntil(self.skipWaiting()))
self.addEventListener('activate', event => event.waitUntil(self.clients.claim()))

async function serve(event, id) {
  const page = await self.clients.get(event.clientId)
  if (!page) return new Response(null, {status:403})
  const range = event.request.headers.get('Range') || 'bytes=0-'
  const { port1, port2 } = new MessageChannel()
  const data = await new Promise(resolve => {
    const timer = setTimeout(() => resolve(null), 30000)
    port1.onmessage = event => {
      clearTimeout(timer)
      resolve(event.data)
    }
    page.postMessage({id,range},[port2])
  })
  port1.close()
  if (!data) return new Response(null, {status:404})
  return new Response(data.bytes, {status:data.status, headers:data.headers})
}

self.addEventListener('fetch', event => {
  const url = new URL(event.request.url)
  const match = /^\/preview\/([a-f0-9-]+)$/.exec(url.pathname)
  if (match && url.origin === self.location.origin && event.request.method === 'GET')
    event.respondWith(serve(event, match[1]))
})
