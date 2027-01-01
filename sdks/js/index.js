// The Tensorlane client for browsers and Node. Its calls are
// listed in sdks/js/README.md. Permissions, limits and all logic are the server's.
import { Actor } from './actor.js'
import { DefinitionError, ExecutionError, NotFound, SchemaError } from './errors.js'
import { Files, Table, inspect, sql } from './data.js'
import { Run, again, isCommit, recorded, target } from './runs.js'
import { parseExact } from './values.js'
import { Watching } from './watch.js'
import { Wire, newKey } from './wire.js'

export * from './errors.js'
export { Actor, ActorError } from './actor.js'
export { Run } from './runs.js'
export { FileRef } from './values.js'
export { Wire } from './wire.js'
export { Server, anonymous, server } from './server.js'

const SECONDS = { s: 1, m: 60, h: 3600, d: 86400 }
const env = name => globalThis.process?.env?.[name] || undefined

/**
 * Open a project. `address` is `https://host/project`, or in Node also a
 * folder, `cluster:project` of a saved login or `unix:/path/api.sock`.
 */
export function connect(address, options) {
  if (address && typeof address === 'object') [address, options] = [undefined, address]
  const { token = env('TL_TOKEN'), branch = env('TL_BRANCH'), commit, project = env('TL_PROJECT'), ca } = options ?? {}
  const from = address ?? env('TL_URL') ?? (globalThis.process?.versions?.node ? '.' : `${location.origin}${location.pathname}`)
  const web = /^https?:/.test(from)
  const find = async () => {
    if (!web || ca) return (await import('./node.js')).find(from, { token, project, ca, branch })
    const url = new URL(from), named = url.pathname.split('/').filter(Boolean).at(-1)
    const [name, base] = project ? [project, url.pathname] : [named && decodeURIComponent(named), url.pathname.replace(/\/[^/]*\/?$/, '')]
    if (!name) throw TypeError(`which project? expected ${url.origin}/<project>`)
    return { url: url.origin + base.replace(/\/$/, ''), project: name, token, fetch: (...given) => fetch(...given) }
  }
  return new Project(new Wire(find), branch, commit)
}

// Calls that send one request and return what its answer holds. A list means
// the answer has a record for each entry.
const READS = {
  schema: ['Schema', 'Schema', (db, { at } = {}) => db.place(at)],
  planFingerprint: ['PlanFingerprint', 'PlanFingerprint', db => ({ branch: db.at })],
  planFiles: ['PlanFiles', 'PlanFiles', (db, { commit = null, sourceOnly = false } = {}) => ({ branch: db.at, commit, ...sourceOnly && { source_only: true } })],
  health: ['Health', 'Health', () => ({ watch: false })],
  resources: ['Resources', 'Resources'],
  permissions: ['Permissions', 'Permissions'],
  telemetry: ['Telemetry', 'Telemetry'],
  services: ['OnlineServices', 'OnlineServices'],
  doctor: ['Doctor', 'Resources', db => ({ branch: db.at })],
  changes: ['Changes', 'Changes', (db, from, to, { path, oldPath = null, line = 0 } = {}) =>
    ({ branch: db.at, from: revision(from), to: revision(to), ...path && { file: { path, old_path: oldPath, from: line } } })],
  tags: ['Tags', 'Tags', (_, { after = null } = {}) => ({ after })],
  diff: ['Maintenance', ['Change'], (_, before, after) => ({ Diff: { range: `${before}..${after}` } })],
  snapshotTables: ['SnapshotTables', 'SnapshotTables', (db, commit, { after = null } = {}) => ({ branch: db.at, commit, after })],
  log: ['Log', ['History'], (db, { at, limit = 20 } = {}) => {
    const { branch, commit } = db.place(at)
    return { branch, limit, ...commit && { start: commit } }
  }],
}
const CHECKOUT = 'Checkout'
const revision = at => at === null ? 'Empty' : at === CHECKOUT || at?.checkout ? CHECKOUT : at === undefined || typeof at === 'object' ? at ?? 'Head' : { Commit: at }
/** The most requests that a server takes for one version at once. */
const EDITOR_REQUESTS = 512

export class Project {
  constructor(wire, branch, commit) {
    this.wire = wire
    this.watching = new Watching(wire)
    /** The branch of every call without `at`. Without one, what `tl` selects for the folder, or main. */
    this.at = branch
    /** The version that reads without `at` see, instead of the branch's newest. */
    this.commit = commit
    this.files = new Files(this)
    this.code = {
      editor: async (requests, { at, signal } = {}) => {
        const { branch, commit } = this.place(at), answers = []
        for (let from = 0; from < requests.length; from += EDITOR_REQUESTS) {
          const asked = requests.slice(from, from + EDITOR_REQUESTS)
          const found = await this.one('Editor', 'Editor', { branch, at: revision(commit), requests: asked }, { signal })
          if (found?.length !== asked.length) throw new SchemaError(`the server answered ${found?.length ?? 0} of ${asked.length} editor requests`, { code: 'Schema' })
          answers.push(...found)
        }
        return answers
      },
      ask: async (method, path, params, options) => {
        const [{ result, error }] = await this.code.editor([{ path, method, params }], options)
        if (error) throw new DefinitionError(error, { code: 'Definition' })
        return result
      },
      files: options => this.code.ask('tensorlane/files', '', {}, options),
      read: (path, options) => this.code.ask('tensorlane/source', path, { path }, options),
      /** `[{ path, diagnostics }]` for each pipeline that has any. */
      check: async options => {
        const paths = (await this.code.files(options)).filter(path => path.endsWith('.tlane'))
        const answers = await this.code.editor(paths.map(path => ({ path, method: 'textDocument/diagnostic', params: {} })), options)
        return answers.map(({ result, error }, i) => ({ path: paths[i], diagnostics: error ? [{ message: error }] : result.items })).filter(one => one.diagnostics.length)
      },
      types: (language, options) => this.code.ask('tensorlane/types', '', { language }, options),
      format: (path, options) => this.code.ask('textDocument/formatting', path, {}, options),
    }
    const observe = async (run, mode, signal) => this.runs.of(await this.one('Observe', 'Run', { branch: this.at, run, mode }, { signal }))
    this.runs = {
      /** A handle on a run that something else told of. Nothing is asked. */
      of: info => new Run(this, info),
      get: run => observe(run, 'Once'),
      latest: () => this.runs.get(null),
      /** A run, or the latest, once it ends or `timeoutMs` is over. A failed one is no error here. */
      wait: (run = null, { timeoutMs = null, signal } = {}) => observe(run, { Wait: { timeout_ms: timeoutMs } }, signal),
      /** False when it had ended. */
      cancel: run => this.one('CancelRun', 'Cancelled', run),
      /** As `Run.retry`. Without a run, the latest that failed. */
      retry: (run = null, options) => again(this, this.at, run, options),
      failed: ({ after = null, prefix = '' } = {}) => this.one('Failures', 'Failures', { branch: this.at, prefix, after }),
    }
    this.storage = {
      usage: () => this.one('Storage', 'Storage', { Usage: { branch: this.at } }),
      evicted: async ({ at } = {}) => this.one('Storage', 'Storage', { Evicted: { commit: (await this.pinned(at)).commit } }),
      collect: async ({ dryRun = false, drop = null, policy = null, stamp = null, mode = 'manual', candidates = false } = {}) => {
        const changes = await this.one('Maintenance', ['Change'],
          { Gc: { dry_run: dryRun, drop, policy: policy && JSON.stringify(policy), stamp, mode, brief: !candidates, branch: this.at } }, { read: dryRun })
        const { Collection: found } = changes.find(change => change.Collection)
        return candidates ? { ...found, candidates: changes.flatMap(change => change.Candidate ?? []) } : found
      },
      candidates: async () => (await this.storage.collect({ dryRun: true, candidates: true })).candidates,
      policy: async () => (await this.one('Maintenance', 'Change', { Policy: null })).Policy,
      setPolicy: async policy => (await this.one('Maintenance', 'Change', { Policy: JSON.stringify(policy) }, { read: false })).Policy,
    }
    this.secrets = {
      list: () => this.one('Secrets', 'Secrets', 'List', { read: true }),
      get: name => this.one('Secrets', 'Secret', { Get: { name } }, { read: true }),
      set: (name, value) => this.one('Secrets', null, { Set: { name, value } }),
      remove: name => this.one('Secrets', null, { Remove: { name } }),
    }
    this.tokens = {
      list: () => this.one('Tokens', 'Tokens', 'List', { read: true }),
      /** `{ token, secret }`. The secret is shown only here. */
      create: (name, options) => this.one('Tokens', 'Token', { Create: access(name, options) }),
      revoke: token => this.one('Tokens', null, { Revoke: { token } }),
    }
    this.apps = {
      list: options => this.code.ask('tensorlane/apps', '', {}, options),
      /** The paths of its HTML pages. `db.code.read` reads one. */
      views: options => this.code.ask('tensorlane/views', '', {}, options),
      /** The port at the project's address where its page answers. */
      start: async name => {
        const { port, error, output } = await this.program(name, 'Start')
        if (port === null) throw new ExecutionError(error ?? 'the app has no page', { code: 'Runtime', output })
        return port
      },
      stop: async name => { await this.program(name, 'Stop') },
      /** Its port, or null while it does not run. */
      status: async name => (await this.program(name, 'Status')).port,
    }
  }

  /** The same project with another branch for every call without one. */
  on(branch) { return Object.assign(new Project(this.wire, branch), { watching: this.watching }) }

  // A removal has no key: sent again, it would only find nothing left.
  /** One request and the record its answer holds, a list of them for `[record]`, or null when it has none. */
  async one(operation, record, body, { read = !CHANGES.has(operation), signal, parse } = {}) {
    const lines = await this.wire.all(operation, await this.wire.text(body), { read, key: read || operation === 'Remove' ? null : newKey(), signal, parse })
    if (Array.isArray(record)) return lines.map(line => line[record[0]])
    return lines.find(line => record in line)?.[record] ?? null
  }

  program(name, change) { return this.one('Program', 'Program', { branch: this.at, name, change }, { read: change === 'Status' }) }
  /** Delete all data of the project. Without `confirm`, its name, and the `preview` it is based on, only say what would go. */
  delete({ confirm = null, preview = null, force = false } = {}) {
    return this.one('Remove', 'Removal', { confirm, token: preview?.token ?? preview, force }, { read: !confirm })
  }

  /** A branch or tag by its name, a commit by its ID, or the `source` of a plan. */
  place(at) {
    if (at === undefined && this.commit) return { branch: this.at, commit: this.commit }
    return typeof at === 'object' || at === CHECKOUT || isCommit(at) ? { branch: this.at, commit: at } : { branch: at ?? this.at }
  }
  async pinned(at) {
    const { branch, commit } = this.place(at)
    if (commit) return { branch, commit }
    const [newest] = await this.log({ at: branch, limit: 1 })
    if (!newest) throw new NotFound(`branch '${branch}' has no run yet`)
    return { branch, commit: newest.commit }
  }

  sql(statement, params, { at, signal } = {}) { return sql(this, statement, params, at, signal) }
  inspect(statement, read) { return inspect(this, statement, read) }
  table(address) { return new Table(this, address) }
  actor(name, options) { return new Actor(this, name, options) }

  async request(what, { branch = this.at, commit, cache = null, from = null, locked = false } = {}) {
    // The server knows the branch of a preset, and its own default.
    branch ??= (await this.wire.where()).branch ?? null
    return { ...recorded(commit), selection: { target: target(what), from_ref: from, cache },
      branch, local_branch: null, user_branch: null, locked }
  }
  async plan(what, { signal, ...options } = {}) { return this.one('Plan', 'Plan', await this.request(what, options), { signal }) }
  /** A handle on the started run. With `continuous` it runs again as inputs change. */
  async run(what, { message = '', plan = null, continuous = false, debounceMs = 200, idleTtlS = null, tryRows = null, ...options } = {}) {
    const run = { plan: await this.request(what, options), expected_plan_hash: plan?.plan_hash ?? plan, message, detach: true,
      ...tryRows !== null && { trial: { rows: tryRows } } }
    return new Run(this, continuous ? await this.one('RunContinuous', 'Run', { run, options: { debounce_ms: debounceMs, idle_ttl_s: idleTtlS } })
      : await this.one('Run', 'Run', run))
  }

  /** Branches, or with `compare` how far each is ahead of and behind that one. */
  branches({ compare } = {}) { return compare ? this.one('BranchHeads', 'BranchHeads', { branch: compare }) : this.one('Branches', ['Branch']) }
  branch(name) {
    const change = what => this.one('ChangeBranch', 'Moved', { branch: name, change: what })
    return { delete: () => change('Delete'), reset: to => change({ Reset: to }), fastForward: to => change({ FastForward: to }) }
  }
  async tag(name, run) {
    const commit = run.commit ?? run.info?.commit
    if (!commit) throw new DefinitionError('only a finished run can be tagged', { code: 'Definition' })
    return this.changeTag(name, commit, { Create: { run: run.id } })
  }
  async untag(name) {
    for (let after = null; ;) {
      const { version, entries } = await this.tags({ after }), tag = entries.find(tag => tag.name === name)
      if (tag) return this.changeTag(name, tag.commit, { Remove: { version } })
      if (!entries.length) throw new NotFound(`no tag ${name}`, { code: 'NotFound' })
      after = [version, entries.at(-1).name]
    }
  }
  /** Change exactly the tag that a page of `tags` or a run told of: `{ Create: { run } }` or `{ Remove: { version } }`. */
  changeTag(name, commit, change) { return this.one('ChangeTag', null, { name, commit, change }) }
  async pins() { return (await this.one('Maintenance', ['Change'], 'Pins')).map(change => change.Pin) }
  async pin(what, { at = null } = {}) { return (await this.one('Maintenance', 'Change', { Pin: { target: what, reference: at } }, { read: false })).Pin }
  unpin(id) { return this.one('Maintenance', null, { Unpin: id }, { read: false }) }
  service(name) {
    const change = what => this.one('Service', null, { name, change: what })
    return { scale: count => change({ Scale: count }), drain: () => change('Drain') }
  }

  // Shares, transfers between stores and the move of refs have routes of their own instead of an operation.

  async command(route, record, body) {
    const done = await this.one(route, record, body, { read: false, parse: parseExact })
    if (done === null) throw new ExecutionError(`the answer has no ${record}`, { code: 'Runtime' })
    return done
  }
  /** Copy a table of a branch, tag or commit for others to read. All its columns, if none are named. `filter` is a condition in SQL. */
  async share(table, { at = this.at, columns = [], filter = null } = {}) {
    at ??= (await this.wire.where()).branch ?? 'main'
    // The server leaves out what is empty.
    return { columns: [], filter_sql: null, ...await this.command('share', 'Share', { at, table, columns, filter }) }
  }
  /** False when there was no such share. */
  revokeShare(shareId) { return this.command('revoke_share', 'Revoked', { share_id: shareId }) }
  /**
   * Read a branch of another store without copying it. `url` is where the server reaches that store, and `remote`
   * is what this project calls it. `slice` is a query over one table that selects rows.
   */
  fetch(remote, url, branch, { slice = null } = {}) { return this.command('fetch', 'Transferred', { remote, url, branch, slice }) }
  /** Copy a branch of another store into this one, as `fetch` names it. */
  pull(remote, url, branch, { slice = null } = {}) { return this.command('pull', 'Transferred', { remote, url, branch, slice }) }
  /** Copy a branch of this store into another, as `fetch` names it. */
  push(remote, url, branch, { slice = null } = {}) { return this.command('push', 'Transferred', { remote, url, branch, slice }) }
  /** Keep the refs in `object` storage or in `postgres`. */
  migrateRefs(to) { return this.command('migrate_refs', 'Migrated', { to }) }
}

const CHANGES = new Set(['Run', 'RunContinuous', 'Retry', 'CancelRun', 'ChangeBranch', 'ChangeTag', 'Service', 'Secrets', 'Tokens', 'Edit', 'BlobPut', 'Program', 'Remove'])
for (const [name, [operation, record, body = () => undefined]] of Object.entries(READS))
  Project.prototype[name] = function (...given) { return this.one(operation, record, body(this, ...given)) }

/** `allow` maps a permission to its items, or to true for all of them. */
function access(name, { preset = null, allow = {}, branches, origins = [], expires, limits = {} } = {}) {
  let ends = null
  if (expires !== undefined && expires !== null) {
    if (typeof expires !== 'string' || !/^\d+[smhd]$/.test(expires)) throw TypeError('expires is a number with s, m, h or d, such as "30d"')
    const lifetime = Number.parseInt(expires) * SECONDS[expires.at(-1)]
    ends = Math.floor(Date.now() / 1000) + lifetime
    if (lifetime <= 0 || !Number.isSafeInteger(ends)) throw new RangeError(`expires is out of range: ${expires}`)
  }
  return { name, preset, access: {
    allow: Object.fromEntries(Object.entries(allow).map(([permission, items]) => [permission, items === true ? null : items])),
    ...branches && { branches }, origins, ...ends !== null && { expires_at_s: ends }, limits } }
}
