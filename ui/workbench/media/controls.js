// The record card's audio toolbar: transport, time, loop, speed, volume and
// download, with the format badges below. Settings live in sound.js, so they
// carry over from row to row; `paint` shows them on every open card.
import { h, s, icon } from '../lib/h.js'
import { bytes } from '../lib/format.js'
import { prefs, setPrefs, RATES } from './sound.js'
import { downloadButton, extension } from './download.js'

const RESTART = 'M6 5v14M19 5L9 12l10 7z'

/** What is known of a clip, in short: `WAV`, `16 kHz`, `mono`, `16-bit`, `19 KiB`. `info` is null until it decodes. */
export const facts = (v, info) => [
  extension(v.mime).toUpperCase(),
  info?.rate && `${+(info.rate / 1000).toFixed(2)} kHz`,
  info && (info.channels === 1 ? 'mono' : info.channels === 2 ? 'stereo' : `${info.channels} ch`),
  info?.bits && `${info.bits}-bit`,
  bytes(v.length),
].filter(Boolean)

const audible = () => !prefs.muted && prefs.volume > 0
export const toggleLoop = () => setPrefs({ loop: !prefs.loop })
export const toggleMute = () => setPrefs(audible() ? { muted: true } : { muted: false, volume: prefs.volume || 0.5 })
function stepRate(by) {
  const at = RATES.indexOf(prefs.rate) + by
  setPrefs({ rate: RATES[(at + RATES.length) % RATES.length] })
}

/**
 * `play` is the shared play button and `time` its clock; `restart` jumps to the start.
 * @returns {{ el: HTMLElement, paint: () => void, describe: (info: any) => void, disable: () => void }}
 */
export function controls(v, { play, time, restart }) {
  const tool = (cls, title, onClick, ...kids) => h('button.au-tool', { class: cls, title, 'aria-label': title,
    onMousedown: e => e.preventDefault(), onClick }, ...kids)
  const back = tool('au-restart', 'Restart (0)', restart, s('svg.i', { viewBox: '0 0 24 24', 'aria-hidden': 'true' }, s('path', { d: RESTART })))
  const loop = tool('au-loop', 'Loop (L)', toggleLoop, icon('loop'))
  const rate = tool('au-rate', 'Speed (click: faster, shift+click: slower)', e => stepRate(e.shiftKey ? -1 : 1))
  const mute = tool('au-mute', 'Mute (M)', toggleMute, icon('volume', 'au-on'), icon('muted', 'au-off'))
  const volume = h('input.au-volume', { type: 'range', min: 0, max: 1, step: 0.01, title: 'Volume', 'aria-label': 'Volume',
    onInput: () => setPrefs({ volume: Number(volume.value), muted: false }),
    // The card's keys (Esc among them) skip inputs: hand the focus back after a drag.
    onPointerup: () => /** @type {HTMLElement} */ (volume.closest('.au'))?.focus({ preventScroll: true }) })
  const meta = h('div.au-meta')
  const describe = info => meta.replaceChildren(...facts(v, info).map(text => h('span', text)))
  describe(null)
  return {
    el: h('div.au-panel', h('div.au-bar', play, back, time, h('span.grow'), loop, rate, h('span.au-level', mute, volume), downloadButton(v, 'au-tool')), meta),
    describe,
    paint() {
      loop.setAttribute('aria-pressed', String(prefs.loop))
      rate.textContent = prefs.rate + '×'
      rate.classList.toggle('on', prefs.rate !== 1)
      mute.classList.toggle('muted', !audible())
      mute.setAttribute('aria-pressed', String(!audible()))
      const level = prefs.muted ? 0 : prefs.volume
      volume.value = level
      volume.style.setProperty('--v', level)
    },
    disable() { for (const b of [back, loop, rate]) b.disabled = true },
  }
}
