// What a view may ask of its project. Its scripts come from the repository, and
// this page may be allowed far more than that: secrets, tokens, deleting data.
import { sessionToken, projectName } from '../../host.js'

const READS = new Set(['Sql', 'Inspect', 'Schema', 'Log', 'Observe', 'Watch', 'BlobSign', 'Health'])
const WATCHED = new Set(['Observe', 'Subscribe'])
const CHANGES = new Set(['Edit', 'BlobPut', 'Run', 'RunContinuous', 'CancelRun'])

/** Why the request is refused, or null. */
export function refusal({ path, method, body }, project, historical) {
  const [, root, name, operation, ticket, ...more] = String(path).split('/')
  if (root !== 'v1' || name !== encodeURIComponent(project) || more.length) return 'a view reaches only its own project'
  if (operation === 'File') return method === 'GET' && /^[\w-]+$/.test(ticket) ? null : 'unknown file link'
  if (method !== 'POST' || ticket !== undefined) return 'unknown request'
  if (CHANGES.has(operation)) return historical ? 'an older version is read-only' : null
  if (!READS.has(operation)) return `a view may not use ${operation}`
  if (operation !== 'Watch') return null
  let watched
  try { watched = JSON.parse(body) } catch { return 'invalid watch' }
  const allowed = Array.isArray(watched) && watched.every(one => one && Object.keys(one).length === 1 && WATCHED.has(Object.keys(one)[0]))
  return allowed ? null : 'a view watches only runs and tables'
}

/** Answers the requests of one view. `reply` sends to it. */
export function bridge(reply, historical) {
  const running = new Map()
  async function answer({ id, path, method, headers = {}, body }) {
    const project = projectName(), denied = refusal({ path, method, body }, project, historical)
    if (denied) {
      reply({ id, answer: { status: 403, headers: [] } })
      reply({ id, chunk: new TextEncoder().encode(JSON.stringify({ Failed: { code: 'PermissionDenied', message: denied } })) })
      return reply({ id, end: true })
    }
    const stop = new AbortController(), token = sessionToken()
    running.set(id, stop)
    const sent = new Headers()
    for (const name of ['Accept', 'Idempotency-Key', 'Range']) if (headers[name]) sent.set(name, headers[name])
    if (token) sent.set('Authorization', `Bearer ${token}`)
    try {
      const response = await fetch(path, { method, headers: sent, body, signal: stop.signal, redirect: 'error' })
      reply({ id, answer: { status: response.status, headers: [...response.headers] } })
      const reader = response.body?.getReader()
      for (let part; reader && !(part = await reader.read()).done;) reply({ id, chunk: part.value })
      reply({ id, end: true })
    } catch (error) {
      if (!stop.signal.aborted) reply({ id, error: error.message })
    } finally { running.delete(id) }
  }
  return {
    fetch: answer,
    stop: id => running.get(id)?.abort(),
    close: () => { for (const stop of running.values()) stop.abort() },
  }
}
