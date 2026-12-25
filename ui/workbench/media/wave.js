// Waveform drawing: mirrored peak bars with an RMS core, scaled to the clip's
// own peak. Canvases are sized in device pixels so bars stay crisp on HiDPI.

// Bars under both gates are noise floor and draw as the centre line only; the
// demo clips' lead-in sits near −31 dB (peak) and −39 dB (RMS) below the tone.
const GATE_RMS = 10 ** (-30 / 20)
const GATE_PEAK = 10 ** (-20 / 20)
// Amplitude ratio to height: a power curve between linear (quiet speech
// vanishes) and dB (noise looks loud).
const CURVE = 0.65
const HEADROOM = 0.88       // the clip's peak fills this share of the half-height

/** Peak and RMS levels in [0, 1] for `n` bars. */
function levels(info, n) {
  const count = info.peak.length, peak = new Float32Array(n), rms = new Float32Array(n)
  if (!info.top || !count) return { peak, rms }
  for (let i = 0; i < n; i++) {
    const from = Math.floor(i * count / n), to = Math.max(from + 1, Math.floor((i + 1) * count / n))
    let m = 0, power = 0
    for (let j = from; j < to; j++) { if (info.peak[j] > m) m = info.peak[j]; power += info.power[j] }
    const p = m / info.top, r = Math.sqrt(power / (to - from)) / info.top
    if (p < GATE_PEAK && r < GATE_RMS) continue
    peak[i] = p ** CURVE
    rms[i] = Math.min(peak[i], r ** CURVE)
  }
  return { peak, rms }
}

/**
 * Draw `info` into each canvas in its colour (same geometry, so stacked
 * canvases line up exactly). `bar` and `gap` are CSS pixels.
 */
export function drawWave(canvases, colors, info, width, height, { bar, gap }) {
  const dpr = devicePixelRatio || 1
  const w = Math.max(1, Math.round(width * dpr)), ht = Math.max(1, Math.round(height * dpr))
  const bw = Math.max(1, Math.round(bar * dpr)), pitch = bw + Math.max(1, Math.round(gap * dpr))
  const n = Math.max(1, Math.floor((w + pitch - bw) / pitch))
  const { peak, rms } = levels(info, n)
  const line = Math.max(1, Math.round(dpr)), mid = ht / 2, half = mid * HEADROOM
  canvases.forEach((canvas, k) => {
    canvas.width = w
    canvas.height = ht
    const g = canvas.getContext('2d')
    g.fillStyle = colors[k]
    g.globalAlpha = 0.5
    g.fillRect(0, Math.round(mid - line / 2), w, line)
    // Bars spread over the full width so the box, line and seek fraction agree.
    const step = n > 1 ? (w - bw) / (n - 1) : 0
    for (const [layer, alpha] of [[peak, 0.42], [rms, 1]]) {
      g.globalAlpha = alpha
      g.beginPath()
      for (let i = 0; i < n; i++) {
        if (!layer[i]) continue
        const hh = Math.max(line, Math.round(layer[i] * half) * 2)
        g.roundRect(Math.round(i * step), Math.round(mid - hh / 2), bw, hh, Math.min(bw / 2, hh / 2))
      }
      g.fill()
    }
  })
}
