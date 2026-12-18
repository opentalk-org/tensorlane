// Keep ELK off both the extension host and the webview rendering thread.
const {parentPort,workerData}=require('node:worker_threads')
const ELK=require('elkjs/lib/elk.bundled.js')
import('../media/shared/ide/layout.js')
  .then(({layoutDag})=>layoutDag(workerData.nodes,workerData.edges,new ELK()))
  .then(result=>parentPort.postMessage({result}),e=>parentPort.postMessage({error:e.message}))
