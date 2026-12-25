// "Connect agent": the name of the person at this browser, and the command that
// makes an agent use their tabs. One person alone needs neither.
import { h, icon } from '../lib/h.js'
import { dialog } from '../shell/dialog.js'
import { connected, me, rename } from './port.js'

const quoted = name => /^[\w.-]+$/.test(name) ? name : "'" + name.replaceAll("'", "'\\''") + "'"

/** Copy without `navigator.clipboard`, which plain http does not have. */
async function copy(field, button) {
  try { await navigator.clipboard.writeText(field.value) } catch {
    field.select()
    document.execCommand('copy')
  }
  button.replaceChildren(icon('check'))
}

function connectAgent() {
  const who = me()
  const name = h('input.field', { value: who.name ?? '', placeholder: who.label, spellcheck: 'false', autocomplete: 'off', maxlength: 40, 'aria-label': 'Your name' })
  const command = (label, make) => {
    const field = h('input.field.mono', { readOnly: true, 'aria-label': label })
    const button = h('button.btn.outline.icon', { title: 'Copy', 'aria-label': 'Copy the command', onClick: e => copy(field, e.currentTarget) }, icon('copy'))
    return { paint: () => { field.value = make(quoted(name.value.trim() || who.label)); button.replaceChildren(icon('copy')) }, row: h('label.agent-row', h('span', label), h('span.agent-line', field, button)) }
  }
  const here = command('On this server', n => `tl ui link ${n}`)
  const away = command('On another machine', n => `tl ui link ${n} --url ${location.origin}`)
  // This address reaches the window from elsewhere only if it is not the machine's own.
  const own = /^(localhost|127\.|\[::1\])/.test(location.hostname)
  const paint = () => { here.paint(); away.paint() }
  name.addEventListener('input', () => { rename(name.value); paint() })
  paint()
  dialog('Connect agent', h('label.agent-row', h('span', 'Your name'), name), here.row, !own && away.row)
  name.focus()
}

/** The top bar's button; nothing where tabs cannot be reached (hosted, VS Code). */
export const agentButton = () => connected() && h('button.btn.ghost.icon', { 'data-tool': 'agent', title: 'Connect agent', 'aria-label': 'Connect agent', 'aria-haspopup': 'dialog', onClick: connectAgent }, icon('agent'))
