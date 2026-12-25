// ELK runs off the main thread so a large pipeline never blocks input.
// Classic worker: elk.js is a UMD bundle that defines `self.ELK`.
importScripts('/assets/elk.js')
const elk = new self.ELK()
self.onmessage = async ({ data: { id, graph } }) => {
  try { self.postMessage({ id, graph: await elk.layout(graph) }) }
  catch (error) { self.postMessage({ id, error: String(error?.message ?? error) }) }
}
