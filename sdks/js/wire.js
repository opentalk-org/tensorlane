// One request and its answer as JSON lines. A stream that ends without its
// final record is an error, never a short result.
import { encode } from './values.js'
import { ConnectionLost, DefinitionError, TensorlaneError, failure } from './errors.js'

const LINES = 'application/x-ndjson', ARROW = 'application/vnd.apache.arrow.stream'
/** Tries for a request that is safe to send again. */
const TRIES = 3
/** Node says when there was no connection. A browser never tells. */
const UNSENT = new Set(['ECONNREFUSED', 'ENOENT', 'ENOTFOUND', 'EAI_AGAIN'])
export const unsent = error => UNSENT.has(error.code ?? error.cause?.code)
const known = error => error instanceof TensorlaneError || error?.name === 'AbortError' || error?.name === 'TimeoutError'
const LOOPBACK = new Set(['localhost', '127.0.0.1', '[::1]'])
const pause = tries => new Promise(done => setTimeout(done, 100 * tries))

export const newKey = () => [...crypto.getRandomValues(new Uint8Array(16))].map(b => b.toString(16).padStart(2, '0')).join('')

/** The place, unless its token would cross a network in plain text. A page's own address is `''`. */
export function guarded(place) {
  const { protocol, hostname } = place.token && place.url ? new URL(place.url) : {}
  if (protocol && protocol !== 'https:' && !LOOPBACK.has(hostname)) throw new DefinitionError(`a token is not sent over plain http to ${hostname}; use https`, { code: 'Definition' })
  return place
}

async function* lines(body) {
  const decoder = new TextDecoder()
  // Join only when a line ends, so a long line costs its length once.
  let parts = []
  for await (const chunk of body) {
    const ends = decoder.decode(chunk, { stream: true }).split('\n')
    parts.push(ends[0])
    if (ends.length === 1) continue
    yield parts.join('')
    yield* ends.slice(1, -1)
    parts = [ends.at(-1)]
  }
}

/** A project as requests reach it. `find` returns `{ url, project, token, fetch }` and is asked again once its owner left. `opaque` marks a page that reaches nothing but `fetch`. */
export class Wire {
  constructor(find) {
    this.find = find
    this.place = null
    /** Whether rows of an edit go straight to storage. Every answer says so. */
    this.direct = null
  }

  where() {
    return this.place ??= Promise.resolve(this.find()).then(guarded).catch(error => { this.place = null; throw error })
  }

  /** A request as text. A branch that nobody named is the one the project selects. */
  async text(body) {
    if (body === undefined) return undefined
    const { branch = 'main' } = await this.where()
    const named = value => !value || typeof value !== 'object' || value.constructor !== Object && !Array.isArray(value) ? value
      : Array.isArray(value) ? value.map(named)
      : Object.fromEntries(Object.entries(value).map(([key, one]) => [key, key === 'branch' && one === undefined ? branch : named(one)]))
    return encode(named(body))
  }

  /** `read` marks a request that changes nothing and `key` a change the owner does once: both may be sent again. */
  async send(operation, body, { read = false, key = null, signal, arrow = false } = {}) {
    for (let tries = 1; ; tries++) {
      const { url, project, token, fetch } = await this.where()
      const headers = { Accept: arrow ? ARROW : LINES, ...token && { Authorization: `Bearer ${token}` }, ...key && { 'Idempotency-Key': key } }
      let answer
      try {
        answer = await fetch(`${url}/v1/${encodeURIComponent(project)}${operation && '/' + operation}`, { method: 'POST', headers, signal, body })
      } catch (error) {
        if (known(error)) throw error
        this.place = null
        const sent = !unsent(error)
        if (tries < TRIES && (read || key || !sent)) { await pause(tries); continue }
        throw new ConnectionLost(`no answer from ${url}: ${error.cause?.message ?? error.message}`, { mayHaveHappened: sent && !read, cause: error })
      }
      const upload = answer.headers.get('tl-upload')
      if (upload) this.direct = upload === 'direct'
      if (answer.ok) return answer
      const text = await answer.text()
      // An owner that is leaving started nothing, so this is always safe.
      if (answer.status === 503 && tries < TRIES) { this.place = null; await pause(tries); continue }
      let fault
      try { fault = JSON.parse(text).Failed } catch { /* a proxy answered */ }
      throw failure(fault ?? { code: 'Runtime', message: `HTTP ${answer.status}: ${text.slice(0, 200)}` })
    }
  }

  /** The answer's records, without the final one. */
  async *stream(operation, body, options = {}) {
    const { parse = JSON.parse } = options, answer = await this.send(operation, body, options)
    const cut = cause => new ConnectionLost('the answer was cut short', { mayHaveHappened: !options.read, cause })
    let ended = false
    try {
      // Reading to the end lets the next call use the same connection.
      for await (const text of lines(answer.body)) {
        const line = parse(text)
        if (line.Failed) throw failure(line.Failed)
        ended = line === 'Done' || Boolean(line.Continue)
        if (line !== 'Done') yield line
      }
    } catch (error) {
      throw known(error) ? error : cut(error)
    }
    if (!ended) throw cut()
  }

  async all(operation, body, options) {
    const records = []
    for await (const line of this.stream(operation, body, options)) records.push(line)
    return records
  }
}
