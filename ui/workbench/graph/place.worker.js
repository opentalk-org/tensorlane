// The lineage graph's layout runs off the main thread (layered/place.js),
// so a large pipeline never blocks input. Module worker.
import { layout } from './layered/place.js'

self.onmessage = ({ data: { id, input } }) => {
  try { self.postMessage({ id, out: layout(input) }) }
  catch (error) { self.postMessage({ id, error: String(error?.stack ?? error) }) }
}
