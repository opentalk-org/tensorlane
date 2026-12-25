// Overview of the whole graph with the visible area; click or drag to move.
import { h } from '../lib/h.js'

const W = 168, H = 108
export function minimap(goto) {
  const canvas = h('canvas', { width: W * devicePixelRatio, height: H * devicePixelRatio })
  const el = h('div.minimap.float', canvas)
  let boxes = [], size = { width: 1, height: 1 }, rect = null, scale = 1, ox = 0, oy = 0

  function paint() {
    const ctx = canvas.getContext('2d'), css = getComputedStyle(el)
    ctx.setTransform(devicePixelRatio, 0, 0, devicePixelRatio, 0, 0)
    ctx.clearRect(0, 0, W, H)
    scale = Math.min((W - 12) / size.width, (H - 12) / size.height)
    ox = (W - size.width * scale) / 2
    oy = (H - size.height * scale) / 2
    for (const b of boxes) {
      ctx.fillStyle = css.getPropertyValue(b.sel ? '--accent' : '--bg-4')
      ctx.fillRect(ox + b.x * scale, oy + b.y * scale, Math.max(2, b.w * scale), Math.max(2, b.h * scale))
      const status = { failed: '--fail', stale: '--stale', new: '--new' }[b.status]
      if (status) {
        ctx.fillStyle = css.getPropertyValue(status)
        ctx.fillRect(ox + b.x * scale, oy + b.y * scale, Math.max(2, b.w * scale), 2)
      }
    }
    if (rect) {
      ctx.strokeStyle = css.getPropertyValue('--accent')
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
    canvas.onpointerup = () => { canvas.onpointermove = canvas.onpointerup = null }
  })
  return {
    el,
    draw(next, nextSize, view) { boxes = next; size = nextSize; rect = view; paint() },
    view(view) { rect = view; paint() },
  }
}
