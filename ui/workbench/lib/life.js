// Shared lifecycle and async-cancellation helper for Workbench views.
// Owns store subscriptions, DOM listeners, timers and latest-wins async tasks
// so each view returns `sc.dispose` and superseded requests never paint stale state.
import { on as onStore } from './store.js'

/** @param {unknown} err @returns {boolean} */
export const isAbort = err => Boolean(err && typeof err === 'object' && /** @type {{ name?: string }} */ (err).name === 'AbortError')

/**
 * Create a disposable lifecycle scope for one mounted view or widget.
 */
export function scope() {
  let closed = false
  /** @type {Array<() => void>} */
  const cleanups = []

  /** Register any cleanup callback to run when this scope disposes. @param {(() => void) | null | undefined} fn */
  function add(fn) {
    if (!fn) return
    if (closed) { fn(); return }
    cleanups.push(fn)
  }

  /** Subscribe to store keys until this scope disposes. @param {string[]} keys @param {(state: any) => void} fn */
  function on(keys, fn) {
    const off = onStore(keys, fn)
    add(off)
    return off
  }

  /** Attach a DOM/Window event listener and remove it on dispose. @param {EventTarget} target @param {string} type @param {EventListenerOrEventListenerObject} fn @param {boolean | AddEventListenerOptions} [opts] */
  function listen(target, type, fn, opts) {
    target.addEventListener(type, fn, opts)
    const off = () => target.removeEventListener(type, fn, opts)
    add(off)
    return off
  }

  /** Schedule a timeout that is automatically cleared on dispose. @param {() => void} fn @param {number} ms */
  function timeout(fn, ms) {
    if (closed) return () => {}
    const id = setTimeout(() => { if (!closed) fn() }, ms)
    const cancel = () => clearTimeout(id)
    add(cancel)
    return cancel
  }

  /**
   * Wrap an async task with latest-wins sequencing and AbortController management.
   * Each invocation aborts any previous in-flight run and receives `{ signal, active }`.
   * @template R
   * @param {(ctx: { signal: AbortSignal, active: () => boolean }, ...args: any[]) => Promise<R>} task
   * @returns {((...args: any[]) => Promise<R | undefined>) & { abort: () => void }}
   */
  function latest(task) {
    let serial = 0
    /** @type {AbortController | null} */
    let ctrl = null
    const abort = () => {
      serial++
      ctrl?.abort()
      ctrl = null
    }
    add(abort)
    /** @param {any[]} args */
    async function run(...args) {
      if (closed) return undefined
      const id = ++serial
      ctrl?.abort()
      const current = ctrl = new AbortController()
      const active = () => !closed && id === serial && !current.signal.aborted
      try {
        return await task({ signal: current.signal, active }, ...args)
      } finally {
        if (ctrl === current) ctrl = null
      }
    }
    run.abort = abort
    return run
  }

  /** Run every cleanup once and mark the scope closed. */
  function dispose() {
    if (closed) return
    closed = true
    while (cleanups.length) {
      try { cleanups.pop()?.() } catch { /* ignore cleanup error on teardown */ }
    }
  }

  return { add, on, listen, timeout, latest, dispose, get disposed() { return closed } }
}
