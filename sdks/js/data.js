import { ConnectionLost, DefinitionError, ExecutionError } from './errors.js'
import { FileRef, encode, parameters, restorer, toHex } from './values.js'
import { newKey } from './wire.js'

const quote = name => `"${name.replaceAll('"', '""')}"`
/** The bytes of rows in one part of a hosted edit. */
const PART_BYTES = 7 << 20

/** The last value of a page in SQL, with its parameter, which holds no bytes, NaN or infinity. */
function boundary(value) {
  if (typeof value === 'number' && !Number.isFinite(value)) return ['CAST(:tl_value AS DOUBLE)', String(value)]
  if (value instanceof Uint8Array) return ["decode(:tl_value, 'hex')", toHex(value)]
  if (typeof value === 'object') throw TypeError('pages cannot follow the order of lists, records or files; sort by another column')
  return [':tl_value', value]
}

/** Rows of a query. Iterate to stream them, or collect with `all`. A second read runs it again. */
export class Rows {
  constructor(start, signal) { Object.assign(this, { start, signal, columns: null }) }

  async *batches() {
    let restore
    for await (const line of await this.start(false)) {
      if (line.Snapshot) this.snapshot = line.Snapshot
      if (line.Columns) restore = restorer(this.columns = line.Columns)
      else if (line.Rows) yield restore(line.Rows)
    }
  }
  async *[Symbol.asyncIterator]() { for await (const rows of this.batches()) yield* rows }
  async all() {
    const rows = []
    for await (const batch of this.batches()) for (const row of batch) rows.push(row)
    return rows
  }
  async first() { for await (const row of this) return row; return null }
  /** An Arrow table. Needs the package apache-arrow. */
  async arrow() {
    const [{ tableFromIPC }, answer] = await Promise.all([import('apache-arrow'), this.start(true)])
    try { return tableFromIPC(new Uint8Array(await answer.arrayBuffer())) } catch (cause) {
      if (this.signal?.aborted) throw cause
      throw new ConnectionLost('the answer was cut short', { cause })
    }
  }
}

export const sql = (db, statement, given, at, signal) => new Rows(async arrow => {
  const { branch, commit } = db.place(at)
  const body = await db.wire.text({ branch, query: { statement, parameters: parameters(given) }, pin: commit ? [null, commit] : null })
  const options = { read: true, signal, arrow }
  return arrow ? db.wire.send('Sql', body, options) : db.wire.stream('Sql', body, options)
}, signal)

/** Rows of one version, or of one block of a table. `snapshot` then describes the version's tables. */
export const inspect = (db, statement, { commit, live = false, block = null, position = null, trace = false, trace_column = null, signal }) =>
  new Rows(async arrow => {
    const read = { commit, live, block, position, trace, ...trace_column && { trace_column } }
    const body = await db.wire.text({ branch: db.at, query: { statement, parameters: parameters() }, read })
    const options = { read: true, signal, arrow }
    return arrow ? db.wire.send('Inspect', body, options) : db.wire.stream('Inspect', body, options)
  }, signal)

/** What follows a page that ended on a zero. `=` holds between 0.0 and -0.0, but the order puts -0.0 first. */
function afterZero(key, past, negative) {
  const [same, other] = negative ? '<>' : '><'
  const crossing = past === other ? ` OR 1e0 / ${key} ${other} 0` : ''
  return `(${key} IS NULL OR (abs(${key}) <> 0 AND ${key} ${past} 0)`
    + ` OR (abs(${key}) = 0 AND ((1e0 / ${key} ${same} 0 AND _pos > :tl_pos)${crossing})))`
}

export class Table {
  constructor(db, address) { Object.assign(this, { db, address }) }

  /** A page: `{ rows, columns, next }`. Pass `next` as `after` for the following one. `sort` is a column, `-column` downward. */
  async rows({ where = null, params = {}, sort = null, columns = null, after = null, limit = 100, at, signal } = {}) {
    const down = sort?.startsWith('-'), key = sort && quote(down ? sort.slice(1) : sort)
    const conditions = where ? [`(${where})`] : [], given = { ...params }
    if (after) {
      given.tl_pos = after.pos
      if (!key) conditions.push('_pos > :tl_pos')
      else if (after.value === null) conditions.push(`(${key} IS NULL AND _pos > :tl_pos)`)
      else {
        const past = down ? '<' : '>'
        if (after.value === 0) conditions.push(afterZero(key, past, Object.is(after.value, -0)))
        else {
          const [last, value] = boundary(after.value)
          given.tl_value = value
          conditions.push(`(${key} IS NULL OR ${key} ${past} ${last} OR (${key} = ${last} AND _pos > :tl_pos))`)
        }
      }
    }
    const statement = `SELECT ${columns ? columns.map(quote).join(', ') : '*'}, _pos AS tl_pos${key ? `, ${key} AS tl_value` : ''} FROM ${quote(this.address)}`
      + (conditions.length ? ` WHERE ${conditions.join(' AND ')}` : '')
      + ` ORDER BY ${key ? `${key} ${down ? 'DESC' : 'ASC'} NULLS LAST, ` : ''}_pos LIMIT ${Number(limit)}`
    const found = sql(this.db, statement, given, at, signal), rows = await found.all(), last = rows.at(-1)
    const next = rows.length === limit && last ? { pos: last.tl_pos, value: last.tl_value ?? null } : null
    for (const row of rows) { delete row.tl_pos; delete row.tl_value }
    return { rows, columns: found.columns.filter(column => !['tl_pos', 'tl_value'].includes(column.name)), next }
  }

  append(rows, options) { return this.edit('Append', rows, options) }
  upsert(rows, options) { return this.edit('Upsert', rows, options) }
  delete(keys, options) { return this.edit('Delete', keys, options) }

  /** `{ commit, rows }`. `action` is `Append`, `Upsert`, `Delete`, `UpsertId` or `DeleteId`. Sent again after a lost answer, it still happens once. */
  async edit(action, given, { branch = this.db.at, coalesceMs, signal } = {}) {
    const colon = this.address.lastIndexOf(':'), path = this.address.slice(0, Math.max(colon, 0)), name = this.address.slice(colon + 1)
    const rows = [given].flat(), key = newKey()
    const request = await this.db.wire.text({ path, name, branch, local_branch: null, user_branch: null, action, data_only: true,
      ...coalesceMs !== undefined && { coalesce_ms: coalesceMs } })
    const lines = rows.map(row => encode(row) + '\n')
    // Every answer says how this server takes rows, so only a first edit asks.
    // Storage lets no opaque page in, so that one always sends them along.
    const { opaque } = await this.db.wire.where()
    if (!opaque && this.db.wire.direct === null) await this.db.permissions()
    const again = error => { if (!(error instanceof ConnectionLost)) throw error; return this.upload(request, lines, key, signal) }
    const answer = !opaque && this.db.wire.direct ? await this.upload(request, lines, key, signal).catch(again)
      : await this.db.wire.all('Edit', `${request}\n${lines.join('')}`, { key, signal })
    const { Edited: edited } = answer.at(-1)
    return { commit: edited.commit_id, rows: edited.rows }
  }

  /** Rows go to storage with a grant for each part, and only their receipts to the server. */
  async upload(request, lines, key, signal) {
    const { wire } = this.db, text = new TextEncoder(), parts = [[]]
    let size = 0
    for (const line of lines.map(line => text.encode(line))) {
      if (size && size + line.length > PART_BYTES) { parts.push([]); size = 0 }
      parts.at(-1).push(line)
      size += line.length
    }
    const steps = parts.map(part => new Blob(part))
    let answer = await wire.all('Edit', `${request}\n${JSON.stringify({ Rows: steps[0].size })}\n`, { key, signal })
    for (const [i, part] of steps.entries()) {
      const grants = answer.find(line => line.Grants)?.Grants
      // This key was answered before, so nothing is uploaded again.
      if (!grants) return answer
      let sent = 0
      const ranges = grants.map(grant => {
        if (!Number.isSafeInteger(grant.len) || grant.len < 0 || sent + grant.len > part.size) {
          throw new Error(`upload grant length ${grant.len} is out of bounds for ${part.size} bytes`)
        }
        const slice = part.slice(sent, sent + grant.len)
        sent += grant.len
        return { grant, slice }
      })
      if (sent !== part.size) throw new Error(`upload grants covered ${sent} of ${part.size} bytes`)
      const receipts = await Promise.all(ranges.map(({ grant: { url, headers }, slice }) => put(url, slice, headers, signal)))
      const then = i + 1 < steps.length ? { Rows: steps[i + 1].size } : { End: lines.length }
      const next = answer.find(line => line.Continue).Continue
      answer = await wire.all('Continue', [next, receipts, then].map(step => JSON.stringify(step) + '\n').join(''), { signal })
    }
    return answer
  }

  /** The rows and code that made a value. `row` is its position, `_pos` in SQL. */
  async trace(row, { column = null, at } = {}) {
    const { branch, commit } = await this.db.pinned(at)
    const query = { statement: `SELECT _pos${column ? `, ${quote(column)}` : ''} FROM ${quote(this.address)} LIMIT 0`, parameters: parameters() }
    const read = { commit, live: false, block: 0, position: row, trace: true, ...column && { trace_column: column } }
    return this.db.one('Inspect', 'Snapshot', { branch, query, read })
  }

  /** Each change of the table's rows after the commit `since`, or else from its first one on. */
  async *watch({ since = null, branch = this.db.at, signal } = {}) {
    const operation = position => ({ Subscribe: { branch, table: this.address, since: position } })
    for await (const { Delta: delta } of this.db.watching.follow(operation, { position: since, signal })) yield delta
  }
}

async function put(url, body, headers, signal) {
  const answer = await fetch(url, { method: 'PUT', body, signal, headers: { 'Content-Type': 'application/octet-stream', ...headers } }).catch(error => {
    if (signal?.aborted) throw error
    throw new ConnectionLost("storage did not answer. A page also needs its site in the bucket's CORS rules")
  })
  if (!answer.ok) throw new ExecutionError(`storage refused the rows: HTTP ${answer.status}`, { code: 'Runtime' })
  const tag = answer.headers.get('etag')
  if (!tag) throw new ExecutionError("storage hid its receipt from this page: the bucket's CORS rules must expose ETag", { code: 'Runtime' })
  return [tag, null]
}

/** Files that rows refer to. */
export class Files {
  constructor(db) { this.db = db }

  /** Upload bytes, text, a Blob or a stream. The result goes into a row. */
  async put(data, { ttlS } = {}) {
    const stream = data instanceof ReadableStream || (data?.[Symbol.asyncIterator] && !(data instanceof Blob))
    const body = data instanceof Blob ? data : new Blob(stream ? await Array.fromAsync(data) : [data])
    const request = JSON.stringify({ length: body.size, ...ttlS !== undefined && { ttl_s: ttlS } })
    const [{ Blob: { descriptor, length, hash } }] = await this.db.wire.all('BlobPut', new Blob([request, '\n', body]), { key: newKey() })
    return new FileRef(Uint8Array.from(descriptor), length, hash)
  }

  async sign(file, ttlS) {
    const { ticket, length } = await this.db.one('BlobSign', 'SignedMedia', { descriptor: [...FileRef.from(file).descriptor], ttl_s: ttlS })
    const { url, project } = await this.db.wire.where()
    return { url: `${url}/v1/${encodeURIComponent(project)}/File/${ticket}`, length }
  }

  /** A link for `<audio>`, `<img>` or `<video>` that opens this one file for a while. */
  async url(file, { ttlS = 600 } = {}) {
    const { local, opaque } = await this.db.wire.where()
    // A page without an origin can open no link of the project.
    if (opaque) return URL.createObjectURL(await this.blob(file))
    if (local) throw new DefinitionError('a unix: address has no links that a page could open; send the bytes of files.read', { code: 'Definition' })
    return (await this.sign(file, ttlS)).url
  }

  /** The bytes of `[start, end)`, or all of them. */
  async read(file, range) { return new Uint8Array(await (await this.blob(file, range)).arrayBuffer()) }

  /** The same as a Blob, with the kind of file it is. */
  async blob(file, { start = 0, end = Infinity } = {}) {
    if (file instanceof Uint8Array) return new Blob([file.slice(start, end)])
    const { url, length } = await this.sign(file, 600), { fetch } = await this.db.wire.where(), parts = []
    const cut = cause => { throw new ConnectionLost('the file was cut short', { cause }) }
    let type = ''
    end = Math.min(end, length)
    for (let at = start; at < end;) {
      const answer = await fetch(url, { headers: { Range: `bytes=${at}-${end - 1}` } }).catch(cut)
      if (!answer.ok) throw new ExecutionError(`could not read the file: HTTP ${answer.status}`, { code: 'Runtime' })
      const part = await answer.arrayBuffer().catch(cut)
      if (!part.byteLength) cut()
      type = answer.headers.get('content-type') ?? ''
      parts.push(part)
      at += part.byteLength
    }
    return new Blob(parts, { type })
  }
}
