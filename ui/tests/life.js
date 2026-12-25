// Unit tests for the Workbench lifecycle helper (ui/workbench/lib/life.js).
// Run: node ui/tests/life.js
import assert from 'node:assert/strict'
import { scope, isAbort } from '../workbench/lib/life.js'

// 1. Latest-wins aborts previous in-flight run and marks it inactive.
{
  const sc = scope()
  const events = []
  let resolveFirst, resolveSecond
  const run = sc.latest(async ({ signal, active }, tag) => {
    signal.addEventListener('abort', () => events.push('abort:' + tag))
    const val = await new Promise(r => { if (tag === 'first') resolveFirst = r; else resolveSecond = r })
    events.push(`done:${tag}:${active()}:${val}`)
    return val
  })
  const p1 = run('first')
  const p2 = run('second')
  resolveFirst('A')
  resolveSecond('B')
  await Promise.all([p1, p2])
  assert.deepEqual(events, ['abort:first', 'done:first:false:A', 'done:second:true:B'])
  sc.dispose()
}

// 2. Dispose aborts in-flight work, clears timers, removes listeners, and is idempotent.
{
  const sc = scope()
  let fired = 0, cleaned = 0, aborted = false
  const target = new EventTarget()
  sc.listen(target, 'ping', () => fired++)
  sc.add(() => cleaned++)
  let timerFired = false
  sc.timeout(() => { timerFired = true }, 20)
  const task = sc.latest(async ({ signal }) => {
    signal.addEventListener('abort', () => { aborted = true })
    await new Promise(r => setTimeout(r, 50))
  })
  target.dispatchEvent(new Event('ping'))
  assert.equal(fired, 1)
  const pending = task()
  sc.dispose()
  sc.dispose() // idempotent
  target.dispatchEvent(new Event('ping'))
  await pending
  await new Promise(r => setTimeout(r, 35))
  assert.equal(fired, 1, 'listener must be removed on dispose')
  assert.equal(cleaned, 1, 'cleanup must run exactly once')
  assert.equal(aborted, true, 'in-flight latest() must abort on dispose')
  assert.equal(timerFired, false, 'scheduled timeout must be cleared on dispose')
  assert.equal(sc.disposed, true)
  assert.equal(await task(), undefined, 'disposed scope refuses new runs')
}

// 3. isAbort detects DOMException/Error with name AbortError.
{
  const ctrl = new AbortController()
  ctrl.abort()
  assert.equal(isAbort(ctrl.signal.reason), true)
  assert.equal(isAbort(new Error('other')), false)
  assert.equal(isAbort(null), false)
}

console.log('Workbench lifecycle scope() and latest() tests passed')
