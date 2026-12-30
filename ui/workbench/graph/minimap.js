// Overview of the whole graph with the visible area; click or drag to move.
import { h } from '../lib/h.js'

const W = 168, H = 108
export function minimap(goto) {
  const canvas = h('canvas', { width: W * devicePixelRatio, height: H * devicePixelRatio })
  const el = h('div.minimap.float', canvas)
  const back = h('canvas', { width: canvas.width, height: canvas.height })   // the cards, drawn once; the visible area moves over them
  let accent = '', rect = null, scale = 1, ox = 0, oy = 0

  function paintCards(boxes, size) {
    const ctx = back.getContext('2d'), css = getComputedStyle(el)
    const color = Object.fromEntries(['--accent', '--bg-4', '--fail', '--stale', '--new'].map(name => [name, css.getPropertyValue(name)]))
    accent = color['--accent']
    ctx.setTransform(devicePixelRatio, 0, 0, devicePixelRatio, 0, 0)
    ctx.clearRect(0, 0, W, H)
    scale = Math.min((W - 12) / size.width, (H - 12) / size.height)
    ox = (W - size.width * scale) / 2
    oy = (H - size.height * scale) / 2
    for (const b of boxes) {
      ctx.fillStyle = color[b.sel ? '--accent' : '--bg-4']
      ctx.fillRect(ox + b.x * scale, oy + b.y * scale, Math.max(2, b.w * scale), Math.max(2, b.h * scale))
      const status = { failed: '--fail', stale: '--stale', new: '--new' }[b.status]
      if (status) {
        ctx.fillStyle = color[status]
        ctx.fillRect(ox + b.x * scale, oy + b.y * scale, Math.max(2, b.w * scale), 2)
      }
    }
  }
  function paint() {
    const ctx = canvas.getContext('2d')
    ctx.setTransform(1, 0, 0, 1, 0, 0)
    ctx.clearRect(0, 0, canvas.width, canvas.height)
    ctx.drawImage(back, 0, 0)
    ctx.setTransform(devicePixelRatio, 0, 0, devicePixelRatio, 0, 0)
    if (rect) {
      ctx.strokeStyle = accent
      ctx.lineWidth = 1.5
      ctx.strokeRect(ox + rect.x * scale, oy + rect.y * scale, rect.w * scale, rect.h * scale)
    }
  }
  const toWorld = e => {
    const r = canvas.getBoundingClientRect()
    return { x: (e.clientX - r.left - ox) / scale, y: (e.clientY - r.top - oy) / scale }
  }
  canvas.addEventListener('pointerdown', e => {
    e.stopPropagation()
    canvas.setPointerCapture(e.pointerId)
    goto(toWorld(e))
    canvas.onpointermove = m => goto(toWorld(m))
    canvas.onpointerup = canvas.onpointercancel = () => { canvas.onpointermove = canvas.onpointerup = canvas.onpointercancel = null }
  })
  return {
    el,
    draw(boxes, size, view) { paintCards(boxes, size); rect = view; paint() },
    view(view) { rect = view; paint() },
  }
}
