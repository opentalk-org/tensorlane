"""Artifact detectors: clipping, read at the file's own rate (resampling to 16 kHz rounds off flat
tops); glitches at 16 kHz: dropouts, replayed chunks and loud sound outside the words; and speech
defects: sibilants whose frication sits lower than the voice's own, while the rest of its spectrum
does not (a lisp or a smeared s)."""

import numpy as np

RATE = 16000
STEP_S = 0.002
UNWORDED_S = 0.4  # sound outside the words loud this long is a glitch (hallucinated music, noise)


def clipped_runs(samples, shortest=2):
    """(start, length) of each run of `shortest` or more samples on a flat top at the take's peak
    (within 1e-4 of it, or 1.5 LSB of 16 bits), one sign per run. This catches clipping below full
    scale too: a model that peaks at 0.5 can clip there."""
    x = np.asarray(samples, np.float32)
    peak = float(np.abs(x).max()) if len(x) else 0.0
    if peak < 0.05:
        return np.zeros((0, 2), int)
    top = np.abs(x) >= peak - max(1e-4 * peak, 1.5 / 32768)
    signed = np.where(top, np.sign(x), 0).astype(np.int8)
    edges = np.flatnonzero(np.diff(np.concatenate([[0], signed, [0]])) != 0)
    starts, ends = edges[:-1], edges[1:]
    keep = (signed[starts] != 0) & (ends - starts >= shortest)
    return np.stack([starts[keep], (ends - starts)[keep]], axis=1)


def _worst_window(on, rate, window_s):
    """The largest share of `on` samples in any `window_s` window."""
    w = min(int(window_s * rate), len(on))
    cum = np.concatenate([[0], np.cumsum(on)])
    return float((cum[w:] - cum[:-w]).max() / w)


def clipping_values(samples, rate, window_s=1.0, near=0.9):
    """clipped_share: the share of samples on clipped runs; clipped_share_1s: the same share in the
    worst `window_s` window (a clipped word in a long take is heard though the take's share is small);
    near_peak_share_1s: the share of samples at `near` of the peak or more in the worst window. Soft
    clipping and overdrive (tanh) pile samples up under the peak without a flat top."""
    x = np.abs(np.asarray(samples, np.float32))
    n = len(x)
    peak = float(x.max()) if n else 0.0
    near_share = _worst_window((x >= near * peak).astype(np.int32), rate, window_s) if peak >= 0.05 else 0.0
    runs = clipped_runs(samples)
    if not len(runs):
        return dict(clipped_share=0.0, clipped_share_1s=0.0, near_peak_share_1s=near_share)
    on = np.zeros(n + 1, np.int32)
    np.add.at(on, runs[:, 0], 1)
    np.add.at(on, runs[:, 0] + runs[:, 1], -1)
    on = np.cumsum(on)[:n]
    return dict(
        clipped_share=float(on.sum() / n),
        clipped_share_1s=_worst_window(on, rate, window_s),
        near_peak_share_1s=near_share,
    )


def clipping_spans(samples, rate):
    """Each group of clipped runs less than 50 ms apart."""
    spans = []
    for start, length in clipped_runs(samples):
        a, b = start / rate, (start + length) / rate
        if spans and a - spans[-1][1] <= 0.05:
            spans[-1] = (spans[-1][0], b, spans[-1][2] + 1)
        else:
            spans.append((a, b, 1))
    return [dict(start=a, end=b, note=f"clipped x{n}") for a, b, n in spans]


def _levels(x, step):
    """dB of each `step`-sample frame of x."""
    n = len(x) // step
    return 10 * np.log10(np.mean(x[: n * step].reshape(n, step) ** 2, axis=1) + 1e-10)


def _speech_level(levels, speech, hop_s):
    """The median level of the 2 ms frames inside the VAD's speech, or of the loudest half."""
    on = (
        np.asarray(speech)[np.minimum((np.arange(len(levels)) * STEP_S / hop_s).astype(int), len(speech) - 1)]
        > 0.5
    )
    if on.sum() >= 10:
        return float(np.median(levels[on]))
    return float(np.median(levels[levels >= np.median(levels)]))


def dropouts(levels, level, depth_db=25.0, edge_s=0.004, shortest_s=0.004, longest_s=0.15):
    """Holes in the 2 ms frame `levels`: from `shortest_s` to `longest_s` that sit `depth_db` under
    both sides, entered and left within `edge_s`, from sound no lower than 20 dB under the speech
    `level`. A stop closure fades in over tens of ms; a dropped buffer starts and ends at once.
    (start, end) seconds of each."""
    if len(levels) < 10:
        return []
    loud = levels >= level - 20
    edge, shortest, longest = (int(round(v / STEP_S)) for v in (edge_s, shortest_s, longest_s))
    out, i = [], 1
    while i < len(levels) - 1:
        if loud[i - 1] and levels[i] <= levels[i - 1] - depth_db / 2:
            fall = next(
                (j for j in range(i, min(i + edge, len(levels))) if levels[j] <= levels[i - 1] - depth_db),
                None,
            )
            if fall is not None:
                end = fall
                while end < len(levels) and end - i < longest and levels[end] <= levels[i - 1] - depth_db / 2:
                    end += 1
                back = end + edge
                if shortest <= end - i < longest and back < len(levels) and loud[end:back].any():
                    hole = levels[i:end].max(initial=levels[fall])
                    if hole <= min(levels[i - 1], levels[end:back].max()) - depth_db:
                        out.append((i * STEP_S, end * STEP_S))
                        i = end
        i += 1
    return out


def replayed(x, level, block_s=0.02, lags_s=(0.025, 0.3), match=0.995, periodic=0.9):
    """Replayed chunks: 20 ms blocks no lower than 20 dB under the speech `level` and not a steady
    periodic sound (correlation under `periodic` at every 2.5-25 ms lag), whose waveform comes back
    25-300 ms later with a normalized correlation of at least `match`. A voice never repeats a
    changing stretch sample for sample; a vocoder that replays a buffer does. (start, end) seconds
    from each block to the end of its copy."""
    from scipy import fft

    size = int(block_s * RATE)
    short, low, high = int(0.0025 * RATE), int(lags_s[0] * RATE), int(lags_s[1] * RATE)
    starts = np.flatnonzero(_levels(x, size) >= level - 20) * size
    starts = starts[starts + high + size <= len(x)]
    if not len(starts):
        return []
    n = 1 << int(np.ceil(np.log2(high + 2 * size)))
    blocks = np.stack([x[s : s + size] for s in starts])
    spans = np.stack([x[s : s + high + size] for s in starts])
    corr = fft.irfft(np.conj(fft.rfft(blocks, n)) * fft.rfft(spans, n), n)[:, : high + 1]
    power = np.cumsum(np.pad(spans**2, ((0, 0), (1, 0))), axis=1)
    windows = power[:, size : high + size + 1] - power[:, : high + 1]
    norm = corr / np.sqrt((blocks**2).sum(1, keepdims=True) * windows + 1e-12)
    best = low + norm[:, low:].argmax(1)
    hit = (norm[np.arange(len(starts)), best] >= match) & (norm[:, short:low].max(1) < periodic)
    return [(s / RATE, (s + b + size) / RATE) for s, b in zip(starts[hit], best[hit], strict=True)]


def unworded(x, words, level, margin_s=0.2, shortest_s=0.25, loud_db=-15.0):
    """Sound outside the words the ASR heard: each stretch of at least `shortest_s` more than
    `margin_s` from any word, with how long its 50 ms blocks no lower than `loud_db` under the
    speech `level` last, and the level of its loudest block relative to `level`. Breath and room
    tails stay 20 dB or more under speech; hallucinated music, noise or babble do not.
    (start, end, loud seconds, level dB) of each."""
    duration = len(x) / RATE
    free, at = [], 0.0
    for a, b in sorted((w["start"] - margin_s, w["end"] + margin_s) for w in words):
        if a - at >= shortest_s:
            free.append((at, a))
        at = max(at, b)
    if duration - at >= shortest_s:
        free.append((at, duration))
    out, size = [], int(0.05 * RATE)
    for a, b in free:
        part = x[int(a * RATE) : int(b * RATE)]
        if len(part) >= size:
            levels = _levels(part, size) - level
            out.append((a, b, float((levels >= loud_db).sum() * 0.05), float(levels.max())))
    return out


def glitches(samples, speech, hop_s, words):
    """(values, spans): `dropouts` and `replayed_chunks` counted; `unworded_s` the longest loud
    stretch outside the words; `glitch_events` their sum, a stretch outside the words counting when
    it is loud for UNWORDED_S."""
    x = np.asarray(samples, np.float64)
    levels = _levels(x, int(STEP_S * RATE))
    level = _speech_level(levels, speech, hop_s)
    holes, copies = dropouts(levels, level), replayed(x, level)
    stretches = unworded(x, words, level) if words else []
    loud = [s for s in stretches if s[2] >= UNWORDED_S]
    values = dict(
        dropouts=float(len(holes)),
        replayed_chunks=float(len(copies)),
        unworded_s=max((s[2] for s in stretches), default=0.0),
        glitch_events=float(len(holes) + len(copies) + len(loud)),
    )
    spans = (
        [dict(start=a, end=b, note=f"dropout {1000 * (b - a):.0f} ms") for a, b in holes]
        + [dict(start=a, end=b, note="replayed chunk") for a, b in copies]
        + [
            dict(start=a, end=b, note=f"sound outside the words {s:.2f} s, {db:+.0f} dB")
            for a, b, s, db in loud
        ]
    )
    return values, spans


SIB_HOP, SIB_FRAME, NFFT = 160, 400, 512
HZ = np.fft.rfftfreq(NFFT, 1 / RATE)
SIB_BAND = (HZ >= 2500) & (HZ <= 7800)


def _spectra(x):
    """Power spectra of 25 ms Hann frames every 10 ms, and their level dBFS."""
    x = np.asarray(x, np.float64)
    if len(x) < SIB_FRAME:
        x = np.pad(x, (0, SIB_FRAME - len(x)))
    frames = np.lib.stride_tricks.sliding_window_view(x, SIB_FRAME)[::SIB_HOP]
    power = np.abs(np.fft.rfft(frames * np.hanning(SIB_FRAME), NFFT, axis=1)) ** 2
    return power, 10 * np.log10(np.mean(frames**2, axis=1) + 1e-10)


MUFFLED_OCT = -0.1  # vowels' band edge this far under the reference's: band-limited, not a lisp


def _frames(samples, speech_db):
    power, level = _spectra(samples)
    if speech_db is None:
        speech_db = float(np.percentile(level, 90)) - 6
    hf = power[:, HZ >= 3000].sum(1) / (power.sum(1) + 1e-12)
    band = power[:, SIB_BAND]
    centroid = (band * HZ[SIB_BAND]).sum(1) / (band.sum(1) + 1e-12)
    sib = (hf > 0.6) & (level >= speech_db - 35)
    other = (hf < 0.2) & (level >= speech_db - 20)
    return power, centroid, sib, other


def sibilance(samples, speech_db=None):
    """At 16 kHz: sibilant and other centroid (Hz), and the others' band edge (Hz): the highest
    frequency up to 7.8 kHz where their summed spectrum is within 40 dB of its 1-3 kHz median. Sibilant frames: more than 60% of their power above 3 kHz, within 35 dB of the
    speech level; others: less than 20% there, within 20 dB (vowels and sonorants). A centroid is
    the median over the frames of the 2.5-7.8 kHz power centroid. None without 10 frames of each."""
    power, centroid, sib, other = _frames(samples, speech_db)
    if sib.sum() < 10 or other.sum() < 10:
        return dict(sibilant_hz=None, other_hz=None, other_edge_hz=None)
    db = 10 * np.log10(np.convolve(power[other].sum(0), np.ones(5) / 5, "same") + 1e-20)
    floor = np.median(db[(HZ >= 1000) & (HZ <= 3000)]) - 40
    edge = HZ[np.flatnonzero((db >= floor) & (HZ <= 7800)).max()]
    return dict(
        sibilant_hz=float(np.median(centroid[sib])),
        other_hz=float(np.median(centroid[other])),
        other_edge_hz=float(edge),
    )


def sibilant_values(take, reference):
    """sibilant_shift_oct: the take's sibilant centroid against its voice's reference recording,
    octaves (negative: lower); sibilant_shift_specific: that shift minus the shift of the other
    frames' centroid; band_edge_oct: the other frames' band edge against the reference's. A take
    whose vowels lost their top (MUFFLED_OCT) is band-limited, not lisped: None (it belongs to
    different_room). `take` and `reference` are `sibilance` results."""
    none = dict(sibilant_shift_oct=None, sibilant_shift_specific=None, band_edge_oct=None)
    if take["sibilant_hz"] is None or reference["sibilant_hz"] is None:
        return none
    drop = float(np.log2(take["other_edge_hz"] / reference["other_edge_hz"]))
    if drop < MUFFLED_OCT:
        return none | dict(band_edge_oct=drop)
    shift = float(np.log2(take["sibilant_hz"] / reference["sibilant_hz"]))
    return dict(
        sibilant_shift_oct=shift,
        sibilant_shift_specific=shift - float(np.log2(take["other_hz"] / reference["other_hz"])),
        band_edge_oct=drop,
    )


def sibilant_spans(samples, speech_db, reference, shift_oct=-0.3):
    """Runs of sibilant frames whose centroid sits `shift_oct` or more under the reference's sibilant
    centroid, merged within 50 ms, kept from 30 ms."""
    if reference["sibilant_hz"] is None:
        return []
    _, centroid, sib, _ = _frames(samples, speech_db)
    low = sib & (centroid <= reference["sibilant_hz"] * 2**shift_oct)
    spans = []
    for i in np.flatnonzero(low):
        a, b = i * SIB_HOP / RATE, (i * SIB_HOP + SIB_FRAME) / RATE
        if spans and a - spans[-1][1] <= 0.05:
            spans[-1][1] = b
        else:
            spans.append([a, b])
    return [dict(start=a, end=b, note="sibilant low against the voice") for a, b in spans if b - a >= 0.03]
