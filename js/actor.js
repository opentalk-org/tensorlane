// A warm actor. Its session is one handler at the owner that waits between
// calls, and each request continues the one before it.
import { ExecutionError, NotFound, TensorlaneError } from './errors.js'
import { parseExact, whole } from './values.js'
import { newKey } from './wire.js'

/** Values sent in one request. */
const PART = 256

/** What a method raised. `type` is the exception's own name. */
export class ActorError extends ExecutionError {}

/** An argument or input as JSON. A value JSON would change is refused, since the method would get another one. */
function exact(value) {
  const check = one => {
    if (one === null || typeof one === 'string' || typeof one === 'boolean' || typeof one === 'bigint' || Number.isFinite(one)) return
    if (Array.isArray(one)) return one.forEach(check)
    if (typeof one === 'object' && [Object.prototype, null].includes(Object.getPrototypeOf(one))) return Object.values(one).forEach(check)
    throw new TypeError(`an actor takes text, numbers, booleans, null, lists and plain objects, not ${one?.constructor?.name ?? typeof one}`)
  }
  check(value)
  return JSON.stringify(value, (_, one) => typeof one === 'bigint' ? whole(one) : one)
}

export class Actor {
  constructor(db, name, { at, commit } = {}) {
    Object.assign(this, { db, name, at, commit })
    this.next = null
    this.methods = null
    this.turn = Promise.resolve()
    /** Every use of this handle, also after `close`, has the same state. */
    this.lifetime = newKey()
    this.used = false // null once a call was cut off
  }

  /** Records of the next step, keeping where the session goes on. */
  async *step(operation, body, signal) {
    this.next = null
    for await (const line of this.db.wire.stream(operation, body, { signal, parse: parseExact }))
      if (line.Continue) this.next = line.Continue
      else yield line
  }

  async open(signal) {
    if (this.next) return
    const request = { lifetime: this.lifetime, resume: this.used, name: this.name, branch: this.at ?? this.db.at,
      user_branch: null, ...this.commit && { source: { Commit: this.commit } } }
    for await (const line of this.step('OpenActor', await this.db.wire.text(request), signal)) this.methods = line.Actor.methods
  }

  /** What a call answers. A session that ended while it waited started nothing, so another one takes over. */
  async *send(call, signal) {
    let waited = this.next !== null
    await this.open(signal)
    try {
      this.used ||= null
      for await (const line of this.step('Continue', `${JSON.stringify(this.next)}\n${call}\n`, signal)) {
        if ('Returned' in line || 'Raised' in line) this.used = true
        waited = false
        yield line
      }
    } catch (error) {
      if (waited && !signal?.aborted && error instanceof NotFound) return yield* this.send(call, signal)
      // It ended in the middle of the call.
      if (error instanceof TensorlaneError && !(error instanceof NotFound)) error.mayHaveHappened = true
      throw error
    }
  }

  /** Calls on one handle keep their order. */
  async call(method, ...args) {
    let result
    for await (const _ of this.run(method, args, {}, value => { result = value })) { /* a yielding method: its last word counts */ }
    return result
  }

  /** The values a method yields. One argument may be an async iterable, whose values are sent as they come. */
  stream(method, ...args) { return this.run(method, args, {}) }

  async *run(method, args, { signal } = {}, returned = () => {}) {
    const before = this.turn
    let done
    this.turn = new Promise(resolve => { done = resolve })
    await before
    // Input that fails ends the call, which would otherwise wait for more.
    const failed = new AbortController(), ending = { signal: signal ? AbortSignal.any([signal, failed.signal]) : failed.signal }
    let raised = null, broken = null
    try {
      await this.open(signal)
      const at = args.findIndex(value => value?.[Symbol.asyncIterator])
      const call = { method, args }
      if (at >= 0) {
        const parameters = this.methods[method]?.params ?? []
        call.args = args.slice(0, at)
        call.kwargs = Object.fromEntries(args.slice(at + 1).map((value, i) => [parameters[at + 1 + i][0], value]))
        call.input = parameters[at][0]
      }
      for await (const line of this.send(exact({ Call: call }), ending.signal)) {
        if (line.Feed) this.feed(line.Feed, args[at], ending.signal).catch(error => { broken ??= error; failed.abort() })
        else if ('Yield' in line) yield line.Yield
        // The session goes on after what a method raised, so read how.
        else if (line.Raised) raised = new ActorError(line.Raised.message, { code: 'Call', type: line.Raised.type })
        else returned(line.Returned)
      }
      // Input the method did not wait for is no longer wanted.
      if (raised) throw raised
    } catch (error) {
      throw broken ?? error
    } finally {
      failed.abort()
      done()
    }
  }

  async feed(feed, values, signal) {
    const send = async (part, end) => {
      const [line] = await this.db.wire.all('Feed', exact({ feed, values: part, end }), { signal })
      return line.Fed
    }
    let part = [], sending = Promise.resolve(true), idle = true, wanted = true
    const flush = () => {
      if (!part.length || !idle) return
      const now = part
      part = []
      idle = false
      sending = send(now, false).then(more => { idle = true; wanted &&= more; flush(); return more })
      sending.catch(() => {}) // reported where it is awaited
    }
    for await (const value of values) {
      part.push(value)
      flush()
      if (part.length >= PART) await sending
      if (!wanted) return
    }
    while (!idle || part.length) await sending
    if (wanted) await send([], true)
  }

  async close() {
    await this.turn
    if (!this.next) return
    try {
      for await (const _ of this.step('Continue', `${JSON.stringify(this.next)}\n"Close"\n`)) { /* nothing follows */ }
    } catch (error) {
      if (!(error instanceof NotFound)) throw error // an idle session that made room is closed already
    }
  }
}
