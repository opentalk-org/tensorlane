// Images: a thumbnail in the grid cell, a zoom-and-pan viewer when opened.
// Object URLs are cached per ticket and revoked when they fall out of the LRU.
import { h, mount } from '../lib/h.js'
import { whole } from './load.js'
import { bytes } from '../lib/format.js'

const urls = new Map()   // ticket → Promise<string>
function url(v) {
  let p = urls.get(v.media)
  if (p) return p
  p = whole(v).then(b => URL.createObjectURL(new Blob([b], { type: v.mime })))
  p.catch(() => urls.delete(v.media))
  urls.set(v.media, p)
  if (urls.size > 200) {
    const [k, old] = urls.entries().next().value
    urls.delete(k)
    old.then(u => URL.revokeObjectURL(u), () => {})
  }
  return p
}

export function imageCell(v) {
  const el = h('span.img-cell', h('span.img-thumb'), h('span.faint', bytes(v.length)))
  url(v).then(u => {
    const img = h('img', { src: u, alt: '' })
    img.onload = () => el.lastChild.textContent = `${img.naturalWidth}×${img.naturalHeight}`
    el.firstChild.replaceChildren(img)
  }, e => { el.firstChild.classList.add('bad'); el.title = e.message })
  return el
}

/** Wheel zooms around the pointer, drag pans, double click toggles fit / 100%
 *  (fit / 400% when the image already fits at 100%). */
export function imageViewer(v) {
  const stage = h('div.iv-stage')
  const info = h('span.faint')
  const zoomLabel = h('span.mono')
  const el = h('div.iv', stage, h('div.iv-bar', info, h('span.grow'),
    h('button.btn.ghost.small', { onClick: () => fit() }, 'Fit'), h('button.btn.ghost.small', { onClick: () => set(1) }, '100%'), zoomLabel))
  let img = null, k = 1, x = 0, y = 0, fitted = 1
  const apply = () => { img.style.transform = `translate(${x}px, ${y}px) scale(${k})`; zoomLabel.textContent = Math.round(k * 100) + '%' }
  function set(next, cx = stage.clientWidth / 2, cy = stage.clientHeight / 2) {
    next = Math.min(32, Math.max(.05, next))
    x = cx - (cx - x) * next / k
    y = cy - (cy - y) * next / k
    k = next
    apply()
  }
  function fit() {
    const w = stage.clientWidth, hgt = stage.clientHeight
    k = fitted = Math.min(1, w / img.naturalWidth, hgt / img.naturalHeight)
    x = (w - img.naturalWidth * k) / 2
    y = (hgt - img.naturalHeight * k) / 2
    apply()
  }
  url(v).then(u => {
    img = h('img', { src: u, alt: '', draggable: false })
    img.onload = () => { info.textContent = `${img.naturalWidth}×${img.naturalHeight}, ${v.mime}, ${bytes(v.length)}`; fit() }
    mount(stage, img)
    stage.addEventListener('wheel', e => { e.preventDefault(); const r = stage.getBoundingClientRect(); set(k * Math.exp(-e.deltaY / 300), e.clientX - r.left, e.clientY - r.top) }, { passive: false })
    stage.addEventListener('dblclick', e => {
      const r = stage.getBoundingClientRect()
      k === fitted ? set(fitted < 1 ? 1 : 4, e.clientX - r.left, e.clientY - r.top) : fit()
    })
    stage.addEventListener('pointerdown', e => {
      stage.setPointerCapture(e.pointerId)
      const sx = e.clientX - x, sy = e.clientY - y
      stage.onpointermove = m => { x = m.clientX - sx; y = m.clientY - sy; apply() }
      stage.onpointerup = () => { stage.onpointermove = null }
    })
  }, e => mount(stage, h('p.err', e.message)))
  return el
}
