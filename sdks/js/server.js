// What spans projects: the list of a hosted server, and for a window over a
// folder of them (`tl ui --scan`) also search, dependencies and its open tabs.
import { Project } from './index.js'
import { ConnectionLost, ExecutionError, NotFound, PermissionDenied, SchemaError, failure } from './errors.js'
import { Wire, guarded, unsent } from './wire.js'

const env = name => globalThis.process?.env?.[name] || undefined

/** `address` is that of the server or window, without a project. A token opens one project of a hosted server, `tokens` several. */
export function server(address = env('TL_URL') ?? globalThis.location?.origin, { token = env('TL_TOKEN'), tokens = [], ca } = {}) {
  if (!/^https?:/.test(address ?? '')) throw TypeError('which server? expected https://host')
  const url = new URL(address).href.replace(/\/$/, '')
  const find = async token => ca ? (await import('./node.js')).remote(url, undefined, token, ca) : { url, token, fetch: (...given) => fetch(...given) }
  return new Server(find, tokens.length ? tokens : [token])
}

/** The same for whoever enters without a token. `TL_TOKEN` is not read, and no request carries a token. */
export const anonymous = (address, { ca } = {}) => server(address, { token: null, tokens: [null], ca })

const REFUSED = { 400: 'Definition', 401: 'PermissionDenied', 403: 'PermissionDenied', 404: 'NotFound', 429: 'RateLimited' }

/** Whether `one` says what `known`, of another token, could not: its upstream (`to`), or an answer where that one failed. */
const better = (one, known) => (known.to ?? null) === null && (one.to ?? null) !== null || Boolean(known.error) && !one.error
/** Lists of several tokens as one, each entry once. The first stays unless a later one is better. */
function union(lists, key) {
  const found = new Map()
  for (const one of lists.flat()) if (!found.has(key(one)) || better(one, found.get(key(one)))) found.set(key(one), one)
  return [...found.values()]
}

export class Server {
  constructor(find, tokens) {
    this.find = find
    this.tokens = tokens
    this.screen = {
      /** One request to the window itself. The routes are `tabs`, `ask` and `page`, which takes HTML. */
      window: (route, body) => this.window(route, body),
      /** The open Workbench tabs, the one used last first. */
      tabs: async () => (await this.window('tabs', {})).tabs.sort((a, b) => a.focused_s - b.focused_s),
      /** What a tab shows. `full` adds the visible rows and text. */
      state: ({ tab, full = false } = {}) => this.tell(tab, { kind: 'state', full }, 5000),
      /** Open `target`, a table, file or operation, or `{ page: 'errors' }` and the like, as `tl ui show` does. */
      show: (target, { tab, ...options } = {}) =>
        this.tell(tab, { kind: 'show', ...typeof target === 'object' ? target : { target }, ...options }, 25000),
    }
  }

  async ask(route, body, token) {
    const wire = new Wire(async () => ({ ...await this.find(token), project: 'projects' }))
    return (await wire.all(route, JSON.stringify(body), { read: true }))[0]
  }
  each(route, body = {}) { return Promise.all(this.tokens.map(token => this.ask(route, body, token))) }
  /** `fingerprints` names projects whose checkout to compare with an earlier plan. */
  async projects({ fingerprints = [] } = {}) {
    const lists = await this.each('', { fingerprints })
    return lists.flatMap(list => list.projects)
  }
  project(name, { branch, commit } = {}) {
    let token
    // A failure is not kept, so the next request asks again.
    const opened = () => token ??= this.opens(name).catch(error => { token = undefined; throw error })
    return new Project(new Wire(async () => ({ ...await this.find(await opened()), project: name })), branch, commit)
  }
  /** Which token opens a project. */
  async opens(name) {
    for (const token of this.tokens.slice(0, -1)) {
      try {
        await new Project(new Wire(async () => ({ ...await this.find(token), project: name }))).permissions()
        return token
      } catch (error) {
        if (!(error instanceof PermissionDenied || error instanceof NotFound)) throw error
      }
    }
    return this.tokens.at(-1)
  }
  /** Tables, columns and operations by name. `pending` projects are not indexed yet: ask again. */
  async search(query) {
    if (this.tokens.length === 1) return this.ask('search', { query }, this.tokens[0])
    // An answer only counts its projects. Their names tell which of them several tokens see.
    const [all, lists] = await Promise.all([this.each('search', { query }), this.each('')])
    const names = lists.map(list => list.projects.map(one => one.name)), projects = new Set(names.flat()).size
    const results = union(all.map(one => one.results), JSON.stringify), apart = projects === names.flat().length
    // An answer lists only its best results. Those left out are counted once where no project is shared, and else at least.
    const total = field => all.reduce((most, one) => apart ? most + one[field] : Math.max(most, one[field]), 0)
    return { results, failed: union(all.map(one => one.failed), one => one.project),
      matches: Math.max(results.length, total('matches')), projects, pending: total('pending') }
  }
  async dependencies() {
    const all = await this.each('dependencies')
    return { projects: union(all.map(one => one.projects), one => one.name), edges: union(all.map(one => one.edges), one => JSON.stringify([one.from, one.alias])) }
  }
  /** What the checkout of `project` would recompute in the projects that use it. */
  async impact(project) {
    // A token that does not open the project knows nothing of it.
    const asked = await Promise.allSettled(this.tokens.map(token => this.ask('impact', { project }, token)))
    const refused = asked.filter(one => one.status === 'rejected').map(one => one.reason)
    const known = asked.filter(one => one.status === 'fulfilled').map(one => one.value)
    const broken = refused.find(error => !(error instanceof NotFound || error instanceof PermissionDenied))
    if (broken || !known.length) throw broken ?? refused[0]
    return { ...known[0], projects: union(known.map(one => one.projects), one => one.project) }
  }

  async window(route, body) {
    const { url, token, fetch } = guarded(await this.find(this.tokens[0]))
    const type = route === 'page' ? 'text/html; charset=utf-8' : 'application/json'
    const headers = { 'Content-Type': type, ...token && { Authorization: `Bearer ${token}` } }
    const lost = cause => { throw new ConnectionLost(`no answer from ${url}: ${cause.cause?.message ?? cause.message}`, { mayHaveHappened: !unsent(cause), cause }) }
    const answer = await fetch(`${url}/screen/${route}`, { method: 'POST', headers, body: typeof body === 'string' ? body : JSON.stringify(body) }).catch(lost)
    const text = await answer.text().catch(lost)
    let value
    try { value = JSON.parse(text) } catch { /* said in words */ }
    if (answer.ok) {
      if (value === undefined) throw new SchemaError(`the window did not answer in JSON: ${text.slice(0, 200)}`, { code: 'Schema' })
      return value
    }
    const unknown = answer.status === 404 ? 'only `tl ui` has open tabs' : `the window answered ${answer.status}`, pause = answer.headers.get('Retry-After')
    throw failure({ code: REFUSED[answer.status] ?? 'Runtime', message: value?.error ?? (text || unknown), ...Number(pause) && { retry_after_ms: pause * 1000 } })
  }

  async tell(tab, ask, wait_ms) {
    const to = tab ?? (await this.screen.tabs())[0]?.tab
    if (!to) throw new NotFound('no Workbench tab is open', { code: 'NotFound' })
    const answer = (await this.window('ask', { tabs: [to], ask, wait_ms })).answers[to]
    if (answer.error) throw new ExecutionError(answer.error, { code: 'Runtime' })
    return answer
  }
}
