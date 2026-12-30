// Dependencies between the projects of one `tl ui --scan` window. The owner
// reads every tl.toml, tl.lock and tl.local.toml and the local Git metadata;
// the browser only asks for the map, for Impact and each project itself.
import { otherProject, sessionToken, site } from '../../host.js'
import { listProjects, projectUrl } from '../../shell/projects.js'

/** Whether an edge reads a pinned revision, not a local checkout. `git` and `pin` both say so. */
export const pinned = edge => edge.kind !== 'dev'
/** Whether the lock trails its upstream, as far as the server compared them. */
export const trails = edge => pinned(edge) && edge.newer > 0 && ['behind', 'diverged'].includes(edge.lag)

/** The project this page shows, or null in a single-project `tl ui`. */
export const currentProject = () => new URLSearchParams(location.search).get('project')

let cached = null
/**
 * `{projects: [{name, deps, behind, used_by, error}], edges: [{from, to, alias,
 * git, rev, sha, kind: 'git'|'pin'|'dev', store, lag, newer, runs}]}`. One request per page
 * unless `fresh`; a failed answer is not kept.
 */
export function depMap(fresh = false) {
  if (fresh || !cached) cached = site().dependencies().catch(error => { cached = null; throw error })
  return cached
}

/**
 * For the projects overview's "deps behind" column: project name → number of
 * pins older than their upstream's head, or null when a pin cannot be compared.
 */
export async function depsBehind(bearer = sessionToken()) {
  const answer = await site(bearer).dependencies()
  return new Map(answer.projects.map(p => [p.name, p.behind]))
}

/** Plan every scanned consumer of `name` against its checkout (bounded by the owner). */
export const impactOf = name => site().impact(name)

/** The branch a listed project opens on. */
async function branchOf(name) {
  const listed = await listProjects(sessionToken())
  return listed.find(p => p.name === name)?.branch ?? 'main'
}

/**
 * Tables a consumer imports through `alias`: the editor graph of the
 * consumer's head, read by its own owner (opening it if needed).
 */
export async function importedTables(consumer, alias) {
  const branch = await branchOf(consumer)
  const db = otherProject(consumer, branch), [head] = await db.log({ limit: 1 })
  if (!head) return { tables: [], note: 'This project has no run yet' }
  const editor = requests => db.code.editor(requests, { at: head.commit })
  const [files] = await editor([{ path: '', method: 'tensorlane/files', params: {} }])
  if (files.error) throw Error(files.error)
  const own = files.result.filter(p => p.endsWith('.tlane') && !p.startsWith('@'))
  const graphs = await editor(own.map(path => ({ path, method: 'tensorlane/graph', params: {} })))
  const names = new Set()
  for (const g of graphs) for (const t of g.result?.tables || []) if (t.dep === alias) names.add(t.name)
  return { tables: [...names].sort(), note: graphs.some(g => g.error) ? 'Some files did not compile at this run' : null }
}

/** History pages searched for a run of the pinned Git commit. */
const PAGES = 4, PAGE = 16

/**
 * The upstream's data commit that ran the pinned Git commit, newest first,
 * or null when none of its recent runs did.
 */
async function pinnedCommit(name, branch, sha, runs) {
  // A run records its own Git commit; the map lists the clean runs of the pin.
  const wanted = new Set([sha, ...runs])
  const db = otherProject(name, branch)
  let from
  for (let page = 0; page < PAGES; page++) {
    const entries = await db.log({ at: from, limit: PAGE })
    const hit = entries.find(e => wanted.has(e.git_sha))
    if (hit) return hit.commit
    const last = entries.at(-1)
    if (!last?.parent || entries.length < PAGE) return null
    from = last.parent
  }
  return null
}

/**
 * Open `upstream` at the run of the pinned commit, remembering where we came
 * from for the back crumb. Without such a run its head opens with a note.
 */
export async function openUpstream(upstream, sha, runs = []) {
  const from = currentProject()
  const branch = await branchOf(upstream)
  const commit = sha ? await pinnedCommit(upstream, branch, sha, runs) : null
  const url = new URL(projectUrl(upstream), location.origin)
  url.searchParams.set('branch', branch)
  if (commit) url.searchParams.set('commit', commit)
  else if (sha) url.searchParams.set('norun', '1')   // for the back crumb's note
  if (from) url.searchParams.set('from', from)
  if (sha) url.searchParams.set('pin', sha)
  location.assign(url.pathname + url.search)
}

/** The edge from this page's project through `alias`, if the scan knows it. */
export async function edgeOf(alias) {
  const from = currentProject()
  if (!from) return null
  const map = await depMap()
  return map.edges.find(e => e.from === from && e.alias === alias) ?? null
}
