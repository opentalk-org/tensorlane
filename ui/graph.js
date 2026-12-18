import { $, S, esc, icon, fmt, empty, actions, status, label, badge } from './presentation.js'

const width = 270
let watching, layout, x = 0, y = 0, zoom = 1, renderKey
function arrange(nodes) {
  const ops = new Map(nodes.map(n => [n.id, n]))
  const layers = [], byId = new Map(), pending = new Set()
  function place(n) {
    if (pending.has(n.id)) return -1
    if (byId.has(n.id)) return byId.get(n.id).depth
    pending.add(n.id)
    // A row-domain dependency is implicit when the same producer also
    // supplies named columns. Draw each column once, preserving its slots.
    const named = new Set(n.inputs.filter(i => i.column).map(i => i.id))
    const edges = new Map()
    for (const input of n.inputs) {
      if (!ops.has(input.id) || pending.has(input.id) || (!input.column && named.has(input.id))) continue
      const key = JSON.stringify([input.id, input.port, input.column])
      if (edges.has(key)) edges.get(key).slot += ', ' + input.slot
      else edges.set(key, { ...input })
    }
    const inputs = [...edges.values()]
    const depth = 1 + Math.max(-1, ...inputs.map(i => place(ops.get(i.id))))
    pending.delete(n.id)
    const ports = [...new Set(n.outputs)]
    const height = 114 + Math.max(1, Math.ceil(ports.length / 2)) * 23
    const box = { n, depth, inputs, ports, height }
    byId.set(n.id, box)
    ;(layers[depth] ||= []).push(box)
    return depth
  }
  nodes.forEach(place)
  let bottom = 0
  const gap = 38, max = Math.max(...layers.map(l => l.length))
  const span = max * (width + gap) - gap
  for (const layer of layers) {
    const rowWidth = layer.length * (width + gap) - gap
    let left = (span - rowWidth) / 2
    for (const box of layer) {
      box.x = left
      box.y = bottom
      left += width + gap
    }
    bottom += Math.max(...layer.map(b => b.height)) + 74
  }
  return { byId, width: span, height: bottom - 74 }
}

function outlet(input) {
  const parent = layout.byId.get(input.id)
  const port = parent.ports.indexOf(input.column)
  return parent.x + (port === -1 || parent.ports.length === 1 ? width / 2 : width * (.3 + (port % 2) * .4))
}

function edge(box, input, i) {
  const parent = layout.byId.get(input.id)
  const column = input.column || ''
  const a = outlet(input)
  const b = parent.y + parent.height
  const c = box.x + width * (i + 1) / (box.inputs.length + 1)
  const d = box.y
  const text = column || input.slot
  const middle = (b + d) / 2
  const side = i < box.inputs.length / 2 ? Math.min(parent.x, box.x) - 42 - i * 18
    : Math.max(parent.x, box.x) + width + 42 + (box.inputs.length - i - 1) * 18
  const skip = box.depth - parent.depth > 1
  const path = skip
    ? `M${a} ${b} C${a} ${b + 40} ${side} ${b + 8} ${side} ${b + 46} V${d - 46} C${side} ${d - 8} ${c} ${d - 40} ${c} ${d}`
    : `M${a} ${b} C${a} ${middle} ${c} ${middle} ${c} ${d}`
  return `<g data-from="${esc(input.id)}" data-to="${esc(box.n.id)}" data-column="${esc(column)}">
    <title>${esc(parent.n.name)}.${esc(column || '*')} → ${esc(box.n.name)} · ${esc(input.slot)}</title>
    <path d="${path}"/>
    <circle cx="${a}" cy="${b}" r="3"/><circle cx="${c}" cy="${d}" r="3"/>
    <text x="${skip ? side : (a + c) / 2}" y="${middle + 3}">${esc(text?.slice(0, 20))}</text></g>`
}
function card({ n, x, y, ports, height }) {
  const symbol = n.tables[0]?.split(':').pop()
  const name = (n.kind === 'Compute' ? n.name : symbol) || n.name || label(n)
  const detail = S.embedded && symbol && symbol !== name ? label(n) + ' → ' + symbol : label(n)
  const portList = ports.map(p => `<span data-column="${esc(p)}" title="${esc(p)}">${esc(p)}</span>`).join('')
  return `<article class="card" data-node="${esc(n.id)}"
      style="left:${x}px;top:${y}px;width:${width}px;height:${height}px">
    <div class="head">${badge(n)}
      <div class="flex"><button class="name" title="${esc(name)}">${esc(name)}</button>
        <small>${esc(detail)}${n.rows != null ? ' · ' + fmt(n.rows) + ' rows' : ''}</small>
      </div>${status(n)}</div>
    <div class="ports">${portList || '<small>No output columns</small>'}</div>
    ${actions(n)}</article>`
}

function draw() {
  const scene = $('#scene')
  if (!scene) return
  scene.style.transform = `translate(${x}px, ${y}px) scale(${zoom})`
  $('#zoom-size').textContent = Math.round(zoom * 100) + '%'
  const canvas = $('#graph')
  canvas.style.backgroundPosition = `${x}px ${y}px`
  canvas.style.backgroundSize = `${20 * zoom}px ${20 * zoom}px`
}
function resize(scale, anchorX, anchorY) {
  const r = $('#graph').getBoundingClientRect()
  const ratio = Math.min(2.4, Math.max(.12, scale)) / zoom
  zoom *= ratio
  x += ((anchorX ?? r.width / 2) - x) * (1 - ratio)
  y += ((anchorY ?? r.height / 2) - y) * (1 - ratio)
  draw()
}
function fit(initial = false) {
  const r = $('#graph').getBoundingClientRect()
  zoom = Math.max(initial ? .78 : .12,
    Math.min(1, (r.width - 64) / layout.width, (r.height - 110) / layout.height))
  x = (r.width - layout.width * zoom) / 2
  y = Math.max(38, (r.height - layout.height * zoom) / 2 - 20)
  const first = layout.byId.get(S.active)
  if (initial && first && layout.width * zoom > r.width)
    x = r.width / 2 - (first.x + width / 2) * zoom
  draw()
}
function pan(canvas) {
  let drag
  canvas.onpointerdown = e => {
    if (e.target.closest('button, article') || e.button !== 0) return
    canvas.setPointerCapture(e.pointerId)
    drag = [e.clientX - x, e.clientY - y]
    canvas.classList.add('panning')
  }
  canvas.onpointermove = e => {
    if (!drag) return
    x = e.clientX - drag[0]
    y = e.clientY - drag[1]
    draw()
  }
  canvas.onlostpointercapture = () => { drag = null; canvas.classList.remove('panning') }
  canvas.onwheel = e => {
    e.preventDefault()
    if (e.ctrlKey || e.metaKey) {
      const r = canvas.getBoundingClientRect()
      resize(zoom * Math.exp(-e.deltaY * .01), e.clientX - r.left, e.clientY - r.top)
    } else {
      x -= e.deltaX
      y -= e.deltaY
      draw()
    }
  }
}

export function highlight(focus, column) {
  if (!layout) return
  for (const g of document.querySelectorAll('#links g')) {
    const active = g.dataset.from === S.active
      ? (!column || column === g.dataset.column) : g.dataset.to === S.active
    g.classList.toggle('active', active)
  }
  const b = layout.byId.get(S.active)
  if (focus && b) {
    const r = $('#graph').getBoundingClientRect()
    x = r.width / 2 - (b.x + width / 2) * zoom
    y = r.height / 2 - (b.y + b.height / 2) * zoom
    draw()
  }
}

export function graph() {
  const canvas = $('#graph')
  if (!watching) {
    let last = canvas.clientWidth
    watching = new ResizeObserver(() => {
      if (!layout || !canvas.clientWidth || canvas.clientWidth === last) return
      last = canvas.clientWidth
      fit(true)
    })
    watching.observe(canvas)
  }
  const nodes = S.data.nodes
  if (!nodes.length) {
    layout = null
    canvas.innerHTML = empty('No operations found in this snapshot')
    return
  }
  if (renderKey !== nodes) {
    renderKey = nodes
    layout = arrange(nodes)
    const boxes = [...layout.byId.values()]
    // Keep wires in visual port order even when arguments were bound in a different order.
    for (const box of boxes) box.inputs.sort((a, b) => outlet(a) - outlet(b))
    const edges = boxes.flatMap(b => b.inputs.map((i, j) => edge(b, i, j))).join('')
    canvas.innerHTML = `<div id="scene"><svg id="links" width="${layout.width}" height="${layout.height}">
        ${edges}</svg>${boxes.map(card).join('')}</div>
      <span class="legend">${fmt(nodes.length)} operations · ${fmt(S.data.tables.length)} tables</span>
      <div class="zoom">
        <button id="minus" title="Zoom out">${icon('minus')}</button>
        <button id="zoom-size" title="Actual size"></button>
        <button id="plus" title="Zoom in">${icon('plus')}</button>
        <button id="fit" title="Fit graph">${icon('expand')}</button>
      </div>`
    $('#minus').onclick = () => resize(zoom / 1.2)
    $('#plus').onclick = () => resize(zoom * 1.2)
    $('#zoom-size').onclick = () => resize(1)
    $('#fit').onclick = () => fit()
    pan(canvas)
    canvas.onpointerover = e => {
      const port = e.target.closest('.selected .ports span')
      highlight(false, port?.dataset.column)
    }
    fit(true)
  }
  for (const card of canvas.querySelectorAll('.card'))
    card.classList.toggle('selected', card.dataset.node === S.active)
  const box = layout.byId.get(S.active)
  if (box) {
    const left = box.x * zoom + x, top = box.y * zoom + y
    highlight(left < 0 || top < 0 || left + width * zoom > canvas.clientWidth ||
      top + box.height * zoom > canvas.clientHeight - 36)
  }
}
