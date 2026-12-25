// Everything one client watches shares one connection, because a browser
// opens only six to one address. Each watcher resumes after its position.
import { ConnectionLost, failure } from './errors.js'

const REOPEN_MS = 250

export class Watching {
  constructor(wire) {
    Object.assign(this, { wire, watchers: new Set(), stream: null, queued: false })
  }

  /** The answers of one operation. `operation(position)` is the request that continues after it. */
  async *follow(operation, { position = null, signal } = {}) {
    const watcher = { operation, position, events: [], wake: null, ended: false, error: null }
    const stop = () => { watcher.error = signal.reason; watcher.ended = true; watcher.wake?.() }
    signal?.throwIfAborted()
    signal?.addEventListener('abort', stop)
    this.watchers.add(watcher)
    this.reopen()
    try {
      for (;;) {
        while (watcher.events.length) yield watcher.events.shift()
        if (watcher.error) throw watcher.error
        if (watcher.ended) return
        await new Promise(wake => { watcher.wake = wake })
      }
    } finally {
      signal?.removeEventListener('abort', stop)
      this.watchers.delete(watcher)
      this.reopen()
    }
  }

  /** Watchers that start or stop together cost one request. */
  reopen(delay = 0) {
    if (this.queued) return
    this.queued = true
    setTimeout(() => { this.queued = false; this.read() }, delay)
  }

  /** Why this one alone cannot be watched, or null. */
  async refused(watcher) {
    const probe = new AbortController()
    try {
      await this.wire.send('Watch', await this.wire.text([watcher.operation(watcher.position)]), { read: true, signal: probe.signal })
      return null
    } catch (error) { return error } finally { probe.abort() }
  }

  async read() {
    const before = this.stream, watchers = [...this.watchers].filter(watcher => !watcher.ended)
    before?.abort()
    if (!watchers.length) { this.stream = null; return }
    const stream = this.stream = new AbortController()
    const end = (watcher, error) => { watcher.error = error; watcher.ended = true; watcher.wake?.() }
    try {
      const body = await this.wire.text(watchers.map(watcher => watcher.operation(watcher.position)))
      for await (const { Event: event } of this.wire.stream('Watch', body, { read: true, signal: stream.signal })) {
        if (stream !== this.stream) return
        const watcher = watchers[event.of]
        if (event.reply === 'Done') end(watcher, null)
        else if (event.reply.Failed) end(watcher, failure(event.reply.Failed))
        else if (event.position === undefined || event.position !== watcher.position) {
          watcher.position = event.position ?? null
          watcher.events.push(event.reply)
          watcher.wake?.()
        }
      }
    } catch (error) {
      if (stream !== this.stream) return
      // An owner that left has a successor, which `find` reaches or starts.
      // An address that never answered is wrong, not restarting.
      if (error instanceof ConnectionLost && this.wire.direct !== null) return this.reopen(REOPEN_MS)
      if (watchers.length < 2) return end(watchers[0], error)
      // One that is refused must not end the others.
      const refused = await Promise.all(watchers.map(watcher => this.refused(watcher)))
      watchers.forEach((watcher, i) => { if (refused[i]) end(watcher, refused[i]) })
      if (refused.some(Boolean)) this.reopen()
      else for (const watcher of watchers) end(watcher, error)
    }
  }
}
