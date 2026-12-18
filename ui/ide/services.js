// Workbench host boundary. Only the host holds the authenticated connection.
import { $, esc, icon } from '../presentation.js'
export * from '../presentation.js'
let clock
export let api, post, choose
export function bindServices(host) {
  ;({ api, post, choose } = host)
}
export function notify(message) {
  const el = $('#notice')
  el.textContent = message
  el.hidden = false
  clearTimeout(clock)
  clock = setTimeout(() => { el.hidden = true }, 6500)
}
export function modal(title, content, popover = false) {
  const d = $('#dialog')
  if (d.open) d.close()
  d.classList.toggle('popover', popover)
  d.innerHTML = `<div class="toolbar"><h2>${esc(title)}</h2><div class="flex"></div>
    <button id="dismiss" title="Close">${icon('close')}</button></div><div class="body">${content}</div>`
  $('#dismiss').onclick = () => d.close()
  d.onclick = e => { if (e.target === d) d.close() }
  d.showModal()
  return d
}
