// Check the real producer references, projected fields and sockets together.
// Only LSP requests are sent. The benchmark operations must never execute here.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { readdir, readFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { pathToFileURL } from 'node:url'
import { model } from '../../ui/ide/topology.js'

const require = createRequire(new URL('../vscode/package.json',import.meta.url))
const rpc = require('vscode-jsonrpc/node')
const directory = 'pipelines/tts-benchmark/graph/'
const files = (await readdir(directory)).filter(f=>f.endsWith('.tlane')).sort()
assert(files.includes('metrics.tlane'))
const server = spawn(process.argv[2],['lsp'],{stdio:['pipe','pipe','inherit']})
const exit = once(server,'exit')
const client = rpc.createMessageConnection(
  new rpc.StreamMessageReader(server.stdout),new rpc.StreamMessageWriter(server.stdin))
client.listen()
const times = []
let links = 0
try {
  await client.sendRequest('initialize',{rootUri:pathToFileURL(process.cwd()).href,
    capabilities:{},initializationOptions:{tensorlane:{watchFiles:true}}})
  await client.sendNotification('initialized',{})
  for (const file of files) {
    const textDocument = {uri:pathToFileURL(directory+file).href}
    const text = await readFile(directory+file,'utf8')
    const start = performance.now()
    await client.sendNotification('textDocument/didOpen',{
      textDocument:{...textDocument,languageId:'tlane',version:1,text}})
    const report = await client.sendRequest('textDocument/diagnostic',{textDocument})
    times.push(performance.now()-start)
    assert.deepEqual(report.items.filter(d=>d.severity===1),[],file)
    const graph = await client.sendRequest('tensorlane/graph',{textDocument})
    assert(graph.nodes?.length,file)
    for (const expanded of [false,true]) {
      const {nodes,edges} = model(graph,new Set(),expanded)
      const ports = new Map(nodes.map(n=>[n.id,new Set(n.columns.map(c=>c.name))]))
      const labels = nodes.flatMap(n=>n.columns.map(c=>c.label||c.name))
      for (const label of labels) assert.doesNotMatch(label,/^(?:\d+\.)?value$/,file)
      if (file==='metrics.tlane') {
        for (const label of ['seeds.value','stability.value','ipa_edits','ipa_chars'])
          assert(labels.includes(label),file+' missing '+label)
      }
      for (const edge of edges) {
        if (edge.fromPort) assert(ports.get(edge.from).has(edge.fromPort.slice('outCol:'.length)),edge.title)
        if (edge.toPort) assert(ports.get(edge.to).has(edge.toPort.slice('inCol:'.length)),edge.title)
      }
      links += edges.length
    }
    await client.sendNotification('textDocument/didClose',{textDocument})
  }
  await client.sendRequest('shutdown')
  await client.sendNotification('exit')
  assert.equal((await exit)[0],0)
  const cold = times.shift()
  times.sort((a,b)=>a-b)
  console.log(files.length+' TTS files, both graph views, '+links+' links, diagnostics cold '+
    cold.toFixed(1)+' ms, median clean switch '+times[Math.floor(times.length/2)].toFixed(2)+' ms')
} finally {
  client.dispose()
  if (server.exitCode===null) server.kill()
}
