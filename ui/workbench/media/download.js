// Saving a media value as a file: the stored bytes, unchanged, named after
// their column. Values that came with their row and files stored apart take the
// same path, and neither is bound by the preview limit.
import { h, icon } from '../lib/h.js'
import { db } from '../host.js'
import { mimeOf } from '../inspect.js'
import { range } from './load.js'
import { limiter } from './limit.js'

const EXTENSIONS = new Map([['audio/mpeg', 'mp3'], ['audio/mp4', 'm4a'], ['audio/wave', 'wav'], ['audio/vnd.wave', 'wav'],
  ['image/jpeg', 'jpg'], ['video/quicktime', 'mov'], ['video/x-matroska', 'mkv'], ['application/octet-stream', 'bin']])
const REVOKE_MS = 10_000    // the browser may open the URL some time after the click
const IN_PAGE = 256 << 20   // a larger stored file goes from its link to disk, never through the page
const slot = limiter(2)

/** `wav` for `audio/x-wav`, `mp3` for `audio/mpeg`, `bin` for an unknown or odd kind. */
export function extension(mime) {
  const kind = (mime ?? '').split(';')[0].trim().toLowerCase()
  const name = EXTENSIONS.get(kind) ?? kind.split('/')[1]?.replace(/^x-|\+.*$/g, '') ?? ''
  return /^[a-z0-9]{1,8}$/.test(name) ? name : 'bin'
}

/** The column that shows `el`, in the record card or in the grid, as a file name. */
function columnOf(el) {
  const field = el.closest('.rec-f')?.querySelector('.rec-k')
  const cell = el.closest('.td[data-j]')
  const head = field ?? cell?.closest('.dgrid')?.querySelectorAll('.th .n')[cell.dataset.j]
  return head?.textContent.replace(/[\\/:*?"<>|\x00-\x1f\x7f]+/g, '_').replace(/^[. ]+|[. ]+$/g, '') || 'value'
}

async function save(v, column) {
  const mime = v.mime ?? mimeOf(new Uint8Array(await range(v, 0, Math.min(v.length, 16))))
  const click = href => h('a', { href, download: `${column}.${extension(mime)}` }).click()
  if (v.length > IN_PAGE && !(v.file instanceof Uint8Array)) return click(await db().files.url(v.file))
  const url = URL.createObjectURL(await db().files.blob(v.file))
  try { click(url) } finally { setTimeout(() => URL.revokeObjectURL(url), REVOKE_MS) }
}

/** A button that saves `v`. A failure stays on the button until the next try. */
export function downloadButton(v, cls, props = {}) {
  const show = (glyph, title) => {
    button.replaceChildren(icon(glyph))
    button.title = title
    button.setAttribute('aria-label', title)
  }
  let reset = 0
  const button = h('button.dl', { class: cls, ...props,
    onMousedown: e => e.preventDefault(),
    onDblclick: e => e.stopPropagation(),
    onClick: async e => {
      e.stopPropagation()
      if (button.classList.contains('busy')) return
      clearTimeout(reset)
      button.classList.remove('failed')
      button.classList.add('busy')
      try {
        const column = columnOf(button)     // the grid may rebuild the cell while the save waits
        await slot(() => save(v, column))
        show('check', 'Downloaded')
        reset = setTimeout(() => show('input', 'Download'), 1200)
      } catch (error) {
        button.classList.add('failed')
        show('alert', `Download failed: ${error?.message ?? error}`)
      } finally { button.classList.remove('busy') }
    } })
  show('input', 'Download')
  return button
}
