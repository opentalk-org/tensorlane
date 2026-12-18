import { graph, highlight } from './shared/graph.js'
import { S } from './shared/presentation.js'

const host = acquireVsCodeApi()
S.embedded = true
window.addEventListener('message', ({ data }) => {
  S.data = data.graph
  S.active = data.active
  graph()
})
document.querySelector('#graph').addEventListener('click', event => {
  const card = event.target.closest('[data-node]')
  if (!card) return
  S.active = card.dataset.node
  graph()
  highlight(false)
  host.postMessage({ type: 'reveal', node: S.active })
})
host.postMessage({ type: 'ready' })
