// Bytes with no viewer: a hex dump of the first 4 KiB, read with one range request.
import { h, mount, loading, failure } from '../lib/h.js'
import { range } from './load.js'
import { downloadButton } from './download.js'
import { bytes } from '../lib/format.js'

const HEAD = 4096
export function hexViewer(v) {
  const body = h('div.hex', loading())
  range(v, 0, Math.min(v.length, HEAD)).then(b => {
    const u = new Uint8Array(b), rows = []
    for (let i = 0; i < u.length; i += 16) {
      const line = [...u.subarray(i, i + 16)]
      rows.push(h('div.hex-row', h('span.hex-off', i.toString(16).padStart(6, '0')),
        h('span.hex-bytes', line.map(x => x.toString(16).padStart(2, '0')).join(' ')),
        h('span.hex-asc', line.map(x => x >= 32 && x < 127 ? String.fromCharCode(x) : '.').join(''))))
    }
    mount(body, rows)
  }, e => mount(body, failure(e)))
  return h('div', body, h('div.hex-more',
    h('span.faint', v.length > HEAD ? `First ${bytes(HEAD)} of ${bytes(v.length)}` : bytes(v.length)), downloadButton(v, 'btn ghost small')))
}
