// Retrying a run. The owner answers a retry only when it is over. Until then the page finds it as the newest
// run of its branch, but only once that run says what it repeats: any other one is somebody else's.
import { live } from './modes.js'

const POLL_MS = 300

/**
 * Repeat what failed in run `id`: what is known of the new run, as soon as it goes on or once it is over.
 * Throws what refused the retry. Looking for it ends once `here` says that the page went elsewhere.
 * @param {any} project @param {string} id
 */
export async function retried(project, id, here = () => true) {
  const over = Symbol('over'), retry = project.runs.retry(id), ended = retry.then(() => over, () => over)
  while (here()) {
    if (await Promise.race([ended, new Promise(done => setTimeout(done, POLL_MS))]) === over || !here()) break
    const latest = await Promise.race([ended, project.runs.latest().catch(() => null)])
    if (latest === over) break
    if (latest?.info.retry_of === id && live(latest.info)) return latest.info
  }
  return (await retry).info
}
