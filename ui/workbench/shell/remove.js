// "Remove data" on a project: the preview `tl store rm` shows, then removal
// once the project name is typed. The host binds the removal to the
// previewed token, so a run in between refuses instead of deleting more. A
// hosted server serves it per project, for the project's owners.
import { h, mount } from '../lib/h.js'
import { bytes, count } from '../lib/format.js'
import { otherProject } from '../host.js'
import { dialog } from './dialog.js'
import { toast } from './toast.js'

/** Open the removal dialog for project `name`; `after` runs once it is gone. */
export async function removeData(token, name, after, hosted) {
  const db = otherProject(name, 'main', token)
  let preview
  try {
    preview = await db.delete()
  } catch (error) { return toast(error.message, 'error') }
  if (!preview) return toast(`${name} has no Tensorlane store yet`)
  const p = preview
  const typed = h('input.input', { placeholder: name, autocomplete: 'off', spellcheck: 'false' })
  const go = h('button.btn.primary.danger', { disabled: true }, 'Remove data')
  const status = h('span.sub.faint')
  const used = p.consumers.length > 0
  const force = used || hosted ? h('input', { type: 'checkbox' }) : null
  const ready = () => { go.disabled = typed.value !== name || (used && !force.checked) }
  typed.addEventListener('input', ready)
  force?.addEventListener('change', ready)
  const d = dialog('Remove data: ' + name,
    h('p', `This deletes all Tensorlane data of ${name}: ${bytes(p.bytes)} in ${count(p.files)} files, `,
      `${count(p.runs)} runs, ${count(p.branches)} branches and ${count(p.commits)} commits, with every payload, log and value index. `,
      hosted ? 'Sessions and grants end immediately. Payloads are deleted in the background, with a final pass 16 minutes later.'
        : 'Git, sources and secrets stay. The next tl command creates a new store.'),
    p.bucket && !hosted && h('p.faint', `Its payloads in ${p.bucket} go too: run tl store rm in the project folder for them.`),
    p.active_count > 0 && h('p.stale', `${count(p.active_count)} runs are active: ${p.active_runs.join(', ')}. Data can be removed once they finish.`),
    p.live && h('p.faint', 'The process using this data will be asked to stop first. Removal fails while it is busy.'),
    hosted && h('label', force, ' Remove even if a backup export relies on its payloads (the backups themselves stay)'),
    used && h('label', force, ` Used by ${p.consumers.map(c => `${c.project} (@${c.alias}, ${c.kind})`).join(', ')}. Remove anyway`),
    h('label', 'Type ', h('strong', name), ' to confirm ', typed),
    h('div.row', status, h('span.grow'), go))
  go.onclick = async () => {
    go.disabled = true
    mount(status, 'Removing...')
    try {
      await db.delete({ confirm: typed.value, preview: p, force: Boolean(force?.checked) })
      d.close()
      toast(hosted ? `Removing the Tensorlane data of ${name}` : `Removed the Tensorlane data of ${name}`)
      after()
    } catch (error) { mount(status, error.message); ready() }
  }
  typed.focus()
}
