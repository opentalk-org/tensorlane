// Passes on what a view asks of its project, with the token that only this page holds.
import { sessionToken, projectName } from '../../host.js'
import { admit } from './access.js'

/** Answers the requests of one view. `reply` sends to it. */
export function bridge(reply, historical) {
  const running = new Map()
  async function answer({ id, path, method, headers = {}, body }) {
    const { route, denied } = admit({ path, method, body }, { project: projectName(), historical, origin: location.origin })
    if (denied) {
      reply({ id, answer: { status: 403, headers: [] } })
      reply({ id, chunk: new TextEncoder().encode(JSON.stringify({ Failed: { code: 'PermissionDenied', message: denied } })) })
      return reply({ id, end: true })
    }
    const stop = new AbortController(), token = sessionToken()
    running.set(id, stop)
    try {
      const sent = new Headers()
      for (const name of ['Accept', 'Idempotency-Key', 'Range']) if (headers[name]) sent.set(name, headers[name])
      if (token) sent.set('Authorization', `Bearer ${token}`)
      const response = await fetch(route, { method, headers: sent, body, signal: stop.signal, redirect: 'error' })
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
