export function decode(text) {
  return JSON.parse(text, (_key,value,context) => {
    if (typeof value !== 'number' || !Number.isInteger(value) || Number.isSafeInteger(value)) return value
    if (context?.source) return context.source
    throw Error('This host cannot display large integers losslessly')
  })
}

// How a page reaches the owner. A browser fetches over HTTP. An embedding
// host whose page cannot reach the owner (a VS Code webview) installs a
// fetch-shaped transport before the Workbench starts; the host keeps the
// owner's address and credential, so the page never sees either.
let transport = (url, init) => fetch(url, init)
export function useFetch(fetcher) { transport = fetcher }
export const send = (url, init) => transport(url, init)

// Shared by Workbench and editor hosts. Credentials stay with the caller.
export function connection(base, authorization) {
  async function api(route, init = {}) {
    const headers = new Headers(init.headers)
    if (authorization) headers.set('Authorization', 'Bearer ' + authorization)
    const r = await transport(base + route, { ...init, headers, redirect: 'error' })
    if (!r.ok) {
      const raw = await r.text()
      let message
      try { message = JSON.parse(raw) } catch { message = raw }
      // A failed app also sends the end of its output.
      throw Object.assign(Error(message?.error ?? (typeof message === 'string' ? message : JSON.stringify(message))), message?.output ? { output: message.output } : {})
    }
    return r
  }

  async function post(route,payload,signal,limit=16<<20,parse=decode) {
    const response=await api(route,{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify(payload),signal})
    const parts=[]
    let size=0
    for await(const part of response.body) {
      size+=part.length
      if(size>limit) throw Error('Open the inspector for large values or reduce the projection')
      parts.push(part)
    }
    return parse(await new Blob(parts).text())
  }
  function request(route,{branch,commit,head},body,signal) {
    return post(route,{branch,commit:commit||undefined,...body},signal)
  }
  return { api, post, request }
}
