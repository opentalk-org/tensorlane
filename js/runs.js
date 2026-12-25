import { ExecutionError, failure } from './errors.js'

/** What `tl run` accepts: a preset, `file.tlane`, `file.tlane:name` or a list of the last. */
export function target(given) {
  const all = [given].flat().map(one => one.split(':'))
  const [[path, first]] = all
  if (first === undefined) {
    if (all.length === 1) return path.endsWith('.tlane') ? { File: { path, names: [] } } : { Preset: path }
  } else if (all.every(([file, name]) => file === path && name)) {
    return { File: { path, names: all.map(([, name]) => name) } }
  }
  throw TypeError('a target is a preset, a file.tlane or names of one file such as flow.tlane:metrics')
}

/** Progress with `state` as a word and `commit` once there is one. */
function status(info) {
  const { state, ...progress } = info.progress
  const [word, commit = null] = typeof state === 'string' ? [state] : Object.entries(state)[0]
  return { ...info, ...progress, state: word.toLowerCase(), commit }
}
const running = info => info.state === 'queued' || info.state === 'running'

export class Run {
  constructor(db, info) {
    Object.assign(this, { db, info: status(info) })
    this.id = this.info.run
    this.branch = this.info.branch
  }

  async observe(mode, signal) {
    const info = await this.db.one('Observe', 'Run', { branch: this.branch, run: this.id, mode }, { signal })
    return this.info = status(info)
  }
  status() { return this.observe('Once') }

  async *watch({ signal } = {}) {
    const operation = () => ({ Observe: { branch: this.branch, run: this.id, mode: 'Watch' } })
    for await (const { Run: info } of this.db.watching.follow(operation, { signal })) yield this.info = status(info)
  }

  /** Ends with the run, or with a run still going once `timeoutMs` is over. */
  async wait({ timeoutMs = null, signal } = {}) {
    const info = await this.observe({ Wait: { timeout_ms: timeoutMs } }, signal)
    if (running(info) || info.commit) return info
    if (info.error) {
      const [[code, detail]] = typeof info.error === 'string' ? [[info.error, null]] : Object.entries(info.error)
      throw failure({ code, message: typeof detail === 'string' ? detail : `run ${this.id} failed: ${code}`, run: this.id })
    }
    throw new ExecutionError(`run ${this.id} ${info.state === 'cancelled' ? 'was cancelled' : 'failed'}`, { code: info.state, run: this.id })
  }

  cancel() { return this.db.one('CancelRun', 'Cancelled', this.id) }
  async retry({ onlyErrors = false, filter = null, workers = null } = {}) {
    return new Run(this.db, await this.db.one('Retry', 'Run', { branch: this.branch, run: this.id, workers, only_errors: onlyErrors, filter }))
  }
  /** Failed rows by operation. */
  async errors() { return (await this.status()).failures ?? {} }
  /** What workers printed, as rows. */
  logs() { return this.db.sql('SELECT * FROM logs WHERE job = :run ORDER BY time, line', { run: this.id }, { at: this.branch }) }
}
