// The runs that `tl ui show` names: a word for one, a branch, a tag, or a run,
// commit or git ID. `--run` opens one and `--changes` compares two.
import { NotFound } from '../sdk/index.js'
import { state, set } from '../lib/store.js'
import { someOf } from '../lib/format.js'
import { db, load, followRun, live, revisionOf, LOCAL } from '../host.js'
import { ACTIVE, rows, refresh, more, openRun, status } from '../views/runs/commits.js'
import { openLiveRun } from '../views/changes/live.js'
import { parentOf } from '../views/changes/model.js'
import { arrived, until } from './wait.js'
import { tick } from './port.js'

/** @typedef {{ commit: string | null, branch: string, run_id?: string, latest?: boolean, follows?: boolean, active?: boolean, info?: any }} Named
 * `follows` is a branch, whose newest run stays shown. Anything else names one version for good. */

/** How many runs of each branch to read at once in search of one. */
const WALK = 500

/** Show another branch or commit. */
export async function revise(change) {
  // A commit change loads by itself (begin.js); anything else must ask.
  const loads = change.commit !== state.commit
  set({ ...change, view: 'run', sel: change.branch !== state.branch ? {} : state.sel })
  if (!loads) await load()
  else await tick(0)
  await arrived()
}

const knownBranches = (list = state.data?.branches) => [...new Set([
  state.branch, ...(list || []).map(b => typeof b === 'string' ? b : b.name),
].filter(Boolean))]
const toActive = (info, fallback) => ({ commit: ACTIVE, active: true, branch: info.branch || fallback, run_id: info.progress.run, info })
const isExactly = (c, name) => c.commit === name || c.run_id === name
const matches = (c, name) => isExactly(c, name)
  || name.length >= 6 && [c.commit, c.run_id, c.git_sha].some(x => x?.startsWith(name))
/** Null for a run that is not there. Any other failure is told, as it says nothing of the run. */
const absent = error => { if (error instanceof NotFound) return null; throw error }

/** The active runs that `name` can mean: one by its whole ID, else each with that start. */
async function findActive(name, list) {
  const branches = knownBranches(list), found = new Map()
  const latestOf = branch => db(branch).runs.latest().then(r => r.info, absent)
  const byId = branch => db(branch).runs.get(name).then(r => r.info, absent)
  const note = (infos, on) => infos.forEach((info, i) => { if (live(info) && !found.has(info.progress.run)) found.set(info.progress.run, toActive(info, on[i])) })
  const meant = () => { const hits = [...found.values()].filter(c => matches(c, name)), exact = hits.find(c => isExactly(c, name)); return exact ? [exact] : hits }
  note(await Promise.all(branches.map(latestOf)), branches)
  if (meant().length) return meant()
  // Another one can run beside the latest. `try/<branch>` is asked only when the known branches have none.
  note(await Promise.all(branches.map(byId)), branches)
  const tried = `try/${state.branch}`
  if (!meant().length && !branches.includes(tried)) note(await Promise.all([latestOf(tried), byId(tried)]), [tried, tried])
  return meant()
}

/**
 * The only run that `name` or its start names, or null. The IDs that `tl run` gives begin with the time, so runs
 * made one after the other start alike: only the whole history tells that a start is of one run. A whole ID ends the reading.
 */
async function byStart(name, list) {
  const running = await findActive(name, list)
  if (running[0] && isExactly(running[0], name)) return running[0]
  for (;;) {
    const exact = rows().find(c => isExactly(c, name))
    if (exact) return exact
    if (status().failed) throw Error(`the run history could not be read: ${status().failed.message}`)
    if (!status().more) break
    await more(WALK)
    await until(() => !status().busy)
  }
  const hits = rows().filter(c => matches(c, name)), kept = hits.filter(c => !c.active)
  // One that ended meanwhile is in the history too.
  const going = new Map([...hits.filter(c => c.active), ...running].filter(c => !kept.some(s => s.run_id === c.run_id)).map(c => [c.run_id, c]))
  const all = [...going.values(), ...kept]
  if (all.length > 1) throw Error(`${name} matches several runs: ${someOf(all.map(c => c.active ? c.run_id : c.commit), 6)}`)
  return all[0] ?? null
}

/** The commit that a tag names, or null. */
async function tagged(name) {
  for (let after = null; ;) {
    const { version, entries } = await db().tags({ after }), tag = entries.find(t => t.name === name)
    if (tag || !entries.length) return tag?.commit ?? null
    after = [version, entries.at(-1).name]
  }
}
/** A stored commit, also one that no branch leads to. It is shown on its branch while that exists. */
async function stored(commit, list) {
  const [entry] = await db().log({ at: commit, limit: 1 })
  if (entry?.commit !== commit) throw Error(`no commit ${commit} in this project`)
  return { ...entry, branch: knownBranches(list).includes(entry.branch) ? entry.branch : state.branch }
}

/** A run by a word, branch, tag, or its run, commit or git ID or the start of one. @returns {Promise<Named>} */
async function runNamed(name) {
  if (name === 'latest') return { commit: state.data.head, latest: true, branch: state.branch }
  if (name === LOCAL) {
    if (!state.local) throw Error('there are no local changes: the checkout matches the latest run')
    return { commit: LOCAL, branch: state.branch }
  }
  if (name === 'parent') {
    const shown = revisionOf(state.data), parent = shown && await parentOf(shown)
    if (!parent) throw Error('the shown run has no parent: nothing ran before it')
    return rows().find(c => c.commit === parent) ?? stored(parent)
  }
  // A branch can have moved since this page loaded.
  const branches = await db().branches()
  const branch = branches.find(b => b.name === name)
  if (branch) return { commit: branch.commit, branch: name, follows: true }
  await refresh(branches)
  await until(() => !status().busy)
  const loaded = rows().find(c => isExactly(c, name))
  if (loaded) return loaded
  const tag = await tagged(name)
  if (tag) return rows().find(c => c.commit === tag) ?? stored(tag, branches)
  // A whole commit ID needs no walk through the history.
  if (/^[0-9a-f]{64}$/.test(name)) return stored(name, branches)
  const hit = await byStart(name, branches)
  if (hit) return hit
  throw Error(`no run, branch or tag ${name} in this project's history`)
}

/** Show the run `name`. `plain`: nothing else is asked for, so an active one opens its progress. */
export async function openRevision(name, plain = false) {
  const run = await runNamed(name)
  if (run.latest) {
    if (state.commit) await revise({ branch: state.branch, commit: null })
  } else if (run.follows) {
    if (run.branch !== state.branch || state.commit) await revise({ branch: run.branch, commit: null })
    else set({ view: 'run' })
  } else if (run.active) {
    const targetBranch = run.branch === `try/${state.branch}` ? state.branch : run.branch
    if (targetBranch !== state.branch || state.commit) await revise({ branch: targetBranch, commit: null })
    else set({ view: 'run' })
    const info = run.info ?? (live(state.run) && state.run.progress.run === run.run_id ? state.run : null)
    if (info && (!live(state.run) || state.run.progress.run !== run.run_id || state.data?.mode !== 'live')) followRun(info)
  } else openRun(run, false, true)   // only a branch moves on
  await arrived()
  await tick(0)
  await arrived()
  if (run.active && plain) openLiveRun()
}

/** The version that one side of a comparison names. */
async function side(name) {
  const { active, commit } = await runNamed(name)
  if (active) throw Error(`run ${name} is still running and has no commit to compare yet`)
  if (!commit) throw Error(`${name} has no run to compare yet`)
  return commit
}
/**
 * The versions that `--changes` compares: two named ones, one with its parent, or without names
 * the local changes, else the shown run with its parent. `a` is null before the first run.
 * @param {string[]} names
 */
export async function comparison(names) {
  if (names.length > 2) throw Error('changes are between two runs at most')
  if (!names.length) {
    const b = state.local && !state.commit ? LOCAL : revisionOf(state.data)
    if (!b) throw Error('there is no run to compare yet')
    return { a: await parentOf(b), b }
  }
  const b = await side(names.at(-1)), before = names.length > 1 ? names[0] : 'parent'
  const a = before === 'none' ? null : before === 'parent' ? await parentOf(b) : await side(before)
  if (a === b) throw Error('both names are the same run')
  return { a, b }
}
