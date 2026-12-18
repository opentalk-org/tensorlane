// Shared by Workbench and editor hosts. Credentials stay with the caller.
export function connection(base, authorization) {
  async function api(route, init = {}) {
    const headers = new Headers(init.headers)
    if (authorization) headers.set('Authorization', 'Bearer ' + authorization)
    const r = await fetch(base + route, { ...init, headers, redirect: 'error' })
    if (!r.ok) {
      const raw = await r.text()
      let message
      try { message = JSON.parse(raw) } catch { message = raw }
      throw Error(message?.error ?? (typeof message === 'string' ? message : JSON.stringify(message)))
    }
    return r
  }

  async function post(route, payload, signal) {
    return (await api(route, { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload), signal })).json()
  }
  return { api, post }
}
