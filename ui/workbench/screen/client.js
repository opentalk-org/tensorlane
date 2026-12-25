// This browser's one connection to its `tl ui`: it tells the server which
// tabs are open and passes on what `tl ui state` and `tl ui show` ask them.
// It runs in a shared worker (hub.worker.js), so any number of tabs hold one
// waiting request and hidden tabs answer at once. A browser without shared
// workers runs it inside each tab.
import { randomId } from './id.js'

const RETRY = [500, 5000]
const client = randomId(12)
/** @type {Map<any, any>} */
const tabs = new Map()      // port → what its tab last said
/** @type {Map<any, () => void>} */
const pings = new Map()     // port → called when it answers a ping
let me = { browser: '', name: null, label: '' }
let answers = [], received = 0, polling = false
/** @type {Promise<void> | null} */
let queued = null, last = Promise.resolve()

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))
async function post(route, body) {
  const r = await fetch('/screen/' + route, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) })
  if (!r.ok) throw Error(`HTTP ${r.status}`)
  return r.json()
}

/** Serve one tab over its message port. */
export function attach(port) {
  port.onmessage = ({ data }) => {
    if (data.hello) { me = data.me; claim(port, data.hello) }
    if (data.bye) { tabs.delete(port); changed() }
    if (data.answer) { answers.push(data.answer); changed() }
    if (data.pong) pings.get(port)?.()
    // Timers in a hidden tab run once a second or less; here they do not.
    if (data.tick) setTimeout(() => port.postMessage({ ticked: data.tick }), data.ms)
  }
}

/** A duplicated tab copies its session storage, so the newcomer takes another id. */
async function claim(port, tab) {
  const holder = [...tabs].find(([other, t]) => other !== port && t.id === tab.id)?.[0]
  if (holder) {
    const alive = await new Promise(resolve => {
      pings.set(holder, () => resolve(true))
      holder.postMessage({ ping: true })
      setTimeout(() => resolve(false), 300)
    })
    pings.delete(holder)
    if (alive) return port.postMessage({ id: randomId(5) })
    tabs.delete(holder)
  }
  tabs.set(port, tab)
  changed()
}

function changed() {
  report().catch(() => {})   // the poll below reports again once the server is back
  poll()
}

/** Reports go one at a time; changes made meanwhile go in the next. */
function report() {
  return queued ??= last = last.catch(() => {}).then(async () => {
    await sleep(30)
    const sent = answers, now = Date.now()
    answers = []
    queued = null
    const list = [...tabs.values()].map(({ used, ...tab }) => ({ ...tab, idle_ms: Math.max(0, Math.min(2 ** 31, now - used)) }))
    try { await post('report', { client, ...me, tabs: list, answers: sent }) } catch (error) { answers.unshift(...sent); throw error }
  })
}

async function poll() {
  if (polling) return
  polling = true
  let wait = RETRY[0]
  while (tabs.size) {
    try {
      const answer = await post('poll', { client, received })
      if (answer.unknown) { received = 0; await report() }
      for (const command of answer.commands || []) deliver(command)
      if (answers.length) await report()
      wait = RETRY[0]
    } catch {
      await sleep(wait)
      wait = Math.min(wait * 2, RETRY[1])
    }
  }
  polling = false
}

function deliver(command) {
  if (command.id <= received) return
  received = command.id
  const port = [...tabs].find(([, tab]) => tab.id === command.tab)?.[0]
  if (port) port.postMessage({ command })
  else { answers.push([command.id, { error: 'the tab is closed', closed: true }]); changed() }
}
