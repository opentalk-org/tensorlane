// What a view may ask of its project. Its scripts come from the repository, and
// this page may be allowed far more than that: secrets, tokens, deleting data.
const READS = new Set(['Sql', 'Inspect', 'Schema', 'Log', 'Observe', 'Watch', 'BlobSign', 'Health'])
const WATCHED = new Set(['Observe', 'Subscribe'])
const CHANGES = new Set(['Edit', 'BlobPut', 'Run', 'RunContinuous', 'CancelRun'])

/** The path as `fetch` would send it, without `..` and the like, or null when it leads anywhere but to a path of this origin. */
function canonical(path, origin) {
  // Also a bare `?` or `#`, which a parsed URL does not show.
  if (typeof path !== 'string' || /[?#]/.test(path) || !URL.canParse(path, origin)) return null
  const url = new URL(path, origin)
  return url.origin === origin ? url.pathname : null
}

/**
 * `{ route }`, the only path to fetch for this request, or `{ denied }`, which says why not.
 * @param {{ path: string, method: string, body?: any }} request
 * @param {{ project: string, historical: boolean, origin: string }} page
 * @returns {{ route?: string, denied?: string }}
 */
export function admit({ path, method, body }, { project, historical, origin }) {
  const route = canonical(path, origin), denied = refusal(route, method, body, project, historical)
  return denied ? { denied } : { route }
}

function refusal(route, method, body, project, historical) {
  const [, root, name, operation, ticket, ...more] = (route ?? '').split('/')
  if (root !== 'v1' || name !== encodeURIComponent(project) || more.length) return 'a view reaches only its own project'
  if (operation === 'File') return method === 'GET' && typeof ticket === 'string' && /^[\w-]+$/.test(ticket) ? null : 'unknown file link'
  if (method !== 'POST' || ticket !== undefined) return 'unknown request'
  if (CHANGES.has(operation)) return historical ? 'an older version is read-only' : null
  if (!READS.has(operation)) return `a view may not use ${operation}`
  if (operation !== 'Watch') return null
  let watched
  try { watched = JSON.parse(body) } catch { return 'invalid watch' }
  const allowed = Array.isArray(watched) && watched.every(one => one && Object.keys(one).length === 1 && WATCHED.has(Object.keys(one)[0]))
  return allowed ? null : 'a view watches only runs and tables'
}
