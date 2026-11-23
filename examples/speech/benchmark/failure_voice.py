"""Room and voice detectors: noise, echo, breathing, and the room and delivery of a take against its
voice's reference recording.

They read 20 ms energy frames every 10 ms. A take's speech frames come from the VAD; a reference
recording has no VAD, so a take compared with one is read the same way (`energy_voiced`).
"""

import math
from dataclasses import dataclass

import numpy as np

RATE = 16000
HOP = 160  # 10 ms
FRAME = 320  # 20 ms
SILENT_DB = -90.0  # digital silence: padded zeros, not a room
BREATH_S = (0.12, 1.5)
BANDS = 1000 * 2.0 ** (np.arange(-10, 10) / 3)  # 1/3 octaves, 100 Hz to 8 kHz


def energy_db(samples):
    """dBFS of 20 ms frames every 10 ms."""
    x = np.asarray(samples, np.float64)
    if len(x) < FRAME:
        x = np.pad(x, (0, FRAME - len(x)))
    frames = np.lib.stride_tricks.sliding_window_view(x, FRAME)[::HOP]
    return 10 * np.log10(np.mean(frames**2, axis=1) + 1e-10)


def speech_frames(speech, hop_s, count):
    """The VAD's speech flags (probability > 0.5) per 10 ms frame."""
    voiced = np.asarray(speech) > 0.5
    index = np.minimum(((np.arange(count) * HOP + FRAME / 2) / RATE / hop_s).astype(int), len(voiced) - 1)
    return voiced[index]


def energy_voiced(energy):
    """Speech frames of a recording without a VAD: within 30 dB of its loud frames."""
    return energy > np.percentile(energy, 95) - 30


def levels(energy, voiced):
    """(speech level, noise level) dBFS: the median of the speech frames, and the 10th percentile of
    the other frames from 0.5 s before the first speech to 0.5 s after the last (digital silence left
    out), or the 5th percentile of the speech frames when fewer than 0.3 s of others are there."""
    if not voiced.any():
        return None, None
    speech = float(np.median(energy[voiced]))
    first, last = np.flatnonzero(voiced)[[0, -1]]
    inside = np.zeros_like(voiced)
    inside[max(0, first - 50) : last + 51] = True
    quiet = energy[inside & ~voiced & (energy > SILENT_DB)]
    noise = float(np.percentile(quiet, 10)) if len(quiet) >= 30 else float(np.percentile(energy[voiced], 5))
    return speech, noise


def _decays(energy, floor, smooth=3, skip=5):
    """Free decays of the energy envelope: runs falling by at least 10 dB, fitted from `skip` frames
    after their start (past the direct sound) down to `floor` + 6 dB over at least 50 ms and 6 dB.
    (start frame, end frame, RT60 s) of each."""
    e = np.convolve(energy, np.ones(smooth) / smooth, mode="same")
    out, i, n = [], 0, len(e)
    while i < n - 1:
        if e[i + 1] >= e[i]:
            i += 1
            continue
        j = i
        while j + 1 < n and e[j + 1] < e[j] + 0.5 and e[j + 1] > floor + 6:
            j += 1
        a = i + skip
        if j - a >= 4 and e[i] - e[j] >= 10 and e[a] - e[j] >= 6:
            slope = np.polyfit(np.arange(a, j + 1) * HOP / RATE, e[a : j + 1], 1)[0]
            if slope < 0:
                out.append((i, j, -60.0 / slope))
        i = max(j, i + 1)
    return out


def reverb(energy, voiced, share=20):
    """RT60 s: the `share`th percentile of the RT60s of the envelope's free decays that start on speech
    within 20 dB of its level (a room lets no decay be faster than its own). None with fewer than 3
    decays."""
    level, noise = levels(energy, voiced)
    if level is None:
        return None
    found = [
        d
        for d in _decays(energy, max(noise, SILENT_DB))
        if voiced[max(0, d[0] - 2) : d[0] + 1].any() and energy[d[0]] > level - 20
    ]
    return float(np.percentile([d[2] for d in found], share)) if len(found) >= 3 else None


def _shape(samples, count):
    """Per 10 ms frame (40 ms windows): periodicity above 300 Hz (the highest normalized
    autocorrelation at lags of 2.5-16 ms: 1 for a steady voice, near 0 for noise) and the share of
    energy above 4 kHz."""
    from scipy.signal import butter, sosfilt

    x = sosfilt(butter(2, 300, "highpass", fs=RATE, output="sos"), np.asarray(samples, np.float64))
    size = 640
    x = np.pad(x, (size // 2 - FRAME // 2, size))
    frames = np.lib.stride_tricks.sliding_window_view(x, size)[::HOP][:count]
    frames = (frames - frames.mean(1, keepdims=True)) * np.hanning(size)
    power = np.abs(np.fft.rfft(frames, 2 * size)) ** 2
    ac = np.fft.irfft(power)[:, :size]
    norm = ac[:, :1] * (1 - np.arange(size) / size)[None, :] + 1e-12
    periodicity = np.clip((ac / norm)[:, 40:256].max(1), 0, 1)
    hz = np.fft.rfftfreq(2 * size, 1 / RATE)
    high = power[:, hz >= 4000].sum(1) / (power[:, hz >= 100].sum(1) + 1e-20)
    return periodicity, high


def breaths(samples, energy, voiced, words):
    """Breaths: runs of 120 ms to 1.5 s of noisy (periodicity < 0.45), not hissing (under half the
    energy above 4 kHz) frames 6 dB above the noise floor that the VAD and the ASR do not both call
    speech; at least 8 dB below speech, within 0.6 s of a voiced frame (a breath is taken next to a
    phrase) but not within 60 ms of one (a consonant of the word next to it). (start s, end s, level
    dB relative to speech) of each."""
    level, noise = levels(energy, voiced)
    if level is None:
        return []
    periodicity, high = _shape(samples, len(energy))
    t = (np.arange(len(energy)) * HOP + FRAME / 2) / RATE
    in_word = np.zeros(len(energy), bool)
    for w in words:
        in_word |= (t >= w["start"]) & (t <= w["end"])
    candidate = (periodicity < 0.45) & (high < 0.5) & (energy > max(noise, -75) + 6) & ~(voiced & in_word)
    candidate[1:-1] |= candidate[:-2] & candidate[2:]
    vowel = (periodicity > 0.6) & (energy > level - 10)
    out = []
    for a, b in _runs(candidate):
        loud = float(10 * np.log10(np.mean(10 ** (energy[a:b] / 10))) - level)
        touching = vowel[max(0, a - 6) : a].any() or vowel[b : b + 6].any()
        near = vowel[max(0, a - 60) : a].any() or vowel[b : b + 60].any()
        if BREATH_S[0] <= (b - a) * HOP / RATE <= BREATH_S[1] and loud <= -8 and near and not touching:
            out.append((a * HOP / RATE, (b - 1) * HOP / RATE + FRAME / RATE, loud))
    return out


def _runs(mask):
    edges = np.flatnonzero(np.diff(np.concatenate([[0], np.asarray(mask, np.int8), [0]])))
    return list(zip(edges[::2], edges[1::2], strict=True))


def _frames(samples, count):
    x = np.asarray(samples, np.float64)
    return np.lib.stride_tricks.sliding_window_view(np.pad(x, (0, FRAME)), FRAME)[::HOP][:count]


def band_snr(samples, energy, voiced, share=5, smooth=3):
    """Noise under and between the words by minimum statistics per 1/3 octave (200 Hz to 6.3 kHz):
    each band's median over the speech frames minus its `share`th percentile over every frame that
    is not digital silence (speech leaves each band quiet now and then; steady noise never does),
    its power averaged over `smooth` frames; the median over the bands, dB."""
    live = energy > SILENT_DB
    if voiced.sum() < 5 or live.sum() < 10:
        return None
    power = np.abs(np.fft.rfft(_frames(samples, len(energy))[live] * np.hanning(FRAME), 512, axis=1)) ** 2
    hz = np.fft.rfftfreq(512, 1 / RATE)
    centres = BANDS[(BANDS >= 200) & (BANDS <= 6300)]
    bands = np.stack(
        [power[:, (hz >= f / 2 ** (1 / 6)) & (hz < f * 2 ** (1 / 6))].sum(1) for f in centres], 1
    )
    bands = np.apply_along_axis(lambda b: np.convolve(b, np.ones(smooth) / smooth, mode="same"), 0, bands)
    db = 10 * np.log10(bands + 1e-12)
    return float(np.median(np.median(db[voiced[live]], 0) - np.percentile(db, share, 0)))


def spectrum_db(samples, energy, voiced):
    """Long-term spectrum of the speech frames in 1/3-octave bands, dB relative to its mean."""
    frames = _frames(samples, len(energy))[voiced]
    if len(frames) < 10:
        return None
    power = (np.abs(np.fft.rfft(frames * np.hanning(FRAME), 1024, axis=1)) ** 2).mean(0)
    hz = np.fft.rfftfreq(1024, 1 / RATE)
    bands = [power[(hz >= f / 2 ** (1 / 6)) & (hz < f * 2 ** (1 / 6))].mean() for f in BANDS[BANDS < 7900]]
    db = 10 * np.log10(np.array(bands) + 1e-20)
    return db - db.mean()


def _syllable_rate(energy, voiced):
    """Energy peaks 3 dB prominent within 25 dB of the loudest per second of speech."""
    from scipy.signal import find_peaks

    if voiced.sum() < 20:
        return None
    smooth = np.convolve(energy, np.ones(5) / 5, mode="same")
    peaks, _ = find_peaks(smooth, prominence=3, distance=8)
    peaks = peaks[voiced[peaks] & (smooth[peaks] > smooth[voiced].max() - 25)]
    return float(len(peaks) / (voiced.sum() * HOP / RATE))


def _pitch(f0_hz, f0_hop_s, count):
    """The JDC pitch in semitones over 100 Hz per 10 ms frame, NaN where unvoiced."""
    track = np.array([v if v and v > 0 else np.nan for v in f0_hz or []], dtype=np.float64)
    if not len(track):
        return np.full(count, np.nan)
    index = np.minimum((np.arange(count) * HOP / RATE / f0_hop_s).astype(int), len(track) - 1)
    return 12 * np.log2(track[index] / 100)


@dataclass
class Room:
    """A recording's room and delivery from its speech frames (`energy_voiced`)."""

    rt: float | None = None
    snr: float | None = None
    band_snr: float | None = None
    spectrum: list[float] | None = None
    pitch: float | None = None
    energy_spread: float | None = None
    rate: float | None = None
    pitch_spread: float | None = None
    sibilant_hz: float | None = None
    other_hz: float | None = None
    other_edge_hz: float | None = None


def room(samples, f0_hz, f0_hop_s) -> Room:
    from .failure_artifacts import sibilance
    from .failure_prosody import pitch_spread, semitones

    energy = energy_db(samples)
    voiced = energy_voiced(energy)
    level, noise = levels(energy, voiced)
    if level is None:
        return Room()
    spectrum = spectrum_db(samples, energy, voiced)
    pitch = _pitch(f0_hz, f0_hop_s, len(energy))
    good = voiced & np.isfinite(pitch)
    return Room(
        rt=reverb(energy, voiced),
        snr=level - noise,
        band_snr=band_snr(samples, energy, voiced),
        spectrum=None if spectrum is None else spectrum.tolist(),
        pitch=float(np.median(pitch[good])) if good.sum() >= 10 else None,
        energy_spread=float(np.std(energy[good])) if good.sum() >= 10 else None,
        rate=_syllable_rate(energy, voiced),
        pitch_spread=pitch_spread(semitones(f0_hz, f0_hop_s)),
        **sibilance(samples),
    )


def compared(take: Room, reference) -> dict:
    """A take's room and delivery against its reference's, in physical units: |log2| of the RT60
    ratio, the drop of band SNR (dB, each capped at 60), the RMS difference of the long-term spectra
    and of their tilt (dB per octave); semitones of median pitch, dB of voiced energy spread and
    |log2| of the syllable rate ratio."""
    out = {}

    def both(name):
        a = getattr(take, name)
        b = reference.get(name) if isinstance(reference, dict) else getattr(reference, name, None)
        return (a, b) if a is not None and b is not None else None

    if found := both("rt"):
        out["room_rt_change"] = abs(math.log2(found[0] / found[1]))
    if found := both("band_snr"):
        out["room_noise_drop_db"] = min(found[1], 60.0) - min(found[0], 60.0)
    if found := both("spectrum"):
        d = np.asarray(found[0]) - np.asarray(found[1])
        out["room_spectrum_db"] = float(np.sqrt(np.mean((d - d.mean()) ** 2)))
        out["room_tilt_db_oct"] = abs(float(np.polyfit(np.log2(BANDS[: len(d)] / 1000), d, 1)[0]))
    if found := both("pitch"):
        out["style_pitch_change"] = abs(found[0] - found[1])
    if found := both("energy_spread"):
        out["style_energy_change"] = abs(found[0] - found[1])
    if found := both("rate"):
        out["style_rate_change"] = abs(math.log2(max(found[0], 0.1) / max(found[1], 0.1)))
    return out


def noise_spans(energy, voiced, quietest_db=-45.0):
    """The pauses (non-speech runs of 0.2 s or more inside the speech) where the background is heard
    alone, louder than `quietest_db` relative to speech."""
    if not voiced.any():
        return []
    level = float(np.median(energy[voiced]))
    first, last = np.flatnonzero(voiced)[[0, -1]]
    out = []
    for a, b in _runs(~voiced[first : last + 1]):
        db = float(np.median(energy[first + a : first + b]) - level)
        if (b - a) * HOP / RATE >= 0.2 and db > quietest_db:
            out.append(
                dict(
                    start=(first + a) * HOP / RATE,
                    end=(first + b) * HOP / RATE,
                    note=f"background {db:.0f} dB",
                )
            )
    return out


# p90 of each style value on kept takes that can be judged, for texts of under STYLE_SHORT_WORDS words
# and of more: one unit is as different as the 10 % most different takes a listener kept.
STYLE_P90 = {
    "short": dict(style_range_change=0.94, style_energy_change=2.17, style_rate_change=0.64),
    "long": dict(style_range_change=0.61, style_energy_change=0.88, style_rate_change=0.37),
}
STYLE_SHORT_WORDS = 4


def style_distance(values, text_words):
    """The mean of the style values (pitch range and syllable rate in octaves, energy spread in dB,
    each against the reference) over their STYLE_P90 for the text's length; None without values."""
    p90 = STYLE_P90["short" if text_words < STYLE_SHORT_WORDS else "long"]
    parts = [values[k] / p for k, p in p90.items() if values.get(k) is not None]
    return float(np.mean(parts)) if parts else None


# Voice changes: the speaker windows of the take's speech-only audio (`SpeakerWindows`) against each
# other, never against the reference: a bad but steady copy of the voice resembles itself everywhere.


def _contrasts(windows, apart):
    """Over the non-overlapping pairs of unit window embeddings: for every left part (windows before
    `a`) and right part (windows from `b` on, b > a), the mean cosine of the pairs inside a part minus
    that of the pairs across. Returns (contrast[a, b], valid[a, b]) or None."""
    u = np.asarray(windows, np.float64)
    n = len(u)
    if n < 2 * apart + 1:
        return None
    u = u / np.linalg.norm(u, axis=1, keepdims=True)
    i, j = np.indices((n, n))
    keep = (j - i) >= apart
    c, w = np.where(keep, u @ u.T, 0.0), keep.astype(float)

    def cumulative(m):
        return np.pad(m, ((1, 0), (1, 0))).cumsum(0).cumsum(1)

    sc, sw = cumulative(c), cumulative(w)

    def block(s, r0, r1, c0, c1):  # sum over rows [r0, r1), columns [c0, c1)
        return s[r1, c1] - s[r0, c1] - s[r1, c0] + s[r0, c0]

    a, b = np.indices((n + 1, n + 1))
    a, b = np.minimum(a, n), np.minimum(b, n)
    left_c, left_w = sc[a, a], sw[a, a]
    right_c = block(sc, b, np.full_like(b, n), b, np.full_like(b, n))
    right_w = block(sw, b, np.full_like(b, n), b, np.full_like(b, n))
    zero, full = np.zeros_like(a), np.full_like(a, n)
    across_c, across_w = block(sc, zero, a, b, full), block(sw, zero, a, b, full)
    within_w = left_w + right_w
    valid = (b > a) & (a >= 1) & (b < n) & (across_w > 0) & (within_w > 0)
    with np.errstate(invalid="ignore", divide="ignore"):
        contrast = (left_c + right_c) / within_w - across_c / across_w
    return np.where(valid, contrast, -np.inf), valid


def voice_change(windows, window_s, step_s):
    """(contrast, start, end) of the best split: the left part's windows end where the right part's
    begin (the windows straddling the split left out); start and end in seconds of speech. None below
    3 windows' length of speech (one window a side and a non-overlapping pair inside one side): 4.5 s
    with 1.5 s windows, 3 s with 1 s windows."""
    apart = int(round(window_s / step_s))  # windows this many steps apart share no audio
    found = _contrasts(windows, apart)
    if found is None:
        return None
    contrast, _ = found
    n = len(windows)
    a = np.arange(1, n - apart + 1)
    b = a + apart - 1
    values = contrast[a, b]
    if not np.isfinite(values).any():
        return None
    k = int(np.argmax(values))
    at = b[k] * step_s
    return float(values[k]), at, at


def voice_drift(windows, window_s, step_s):
    """(contrast, start, end) of the beginning against the end: like `voice_change`, but the parts may
    leave out any stretch of the middle, so a voice that turns into another over seconds is compared
    from before the turn to after it. Start is where the left part's last window ends, end where the
    right part begins (seconds of speech)."""
    found = _contrasts(windows, int(round(window_s / step_s)))
    if found is None:
        return None
    contrast, _ = found
    if not np.isfinite(contrast).any():
        return None
    a, b = np.unravel_index(int(np.argmax(contrast)), contrast.shape)
    return float(contrast[a, b]), (a - 1) * step_s + window_s, b * step_s


def take_time(speech_s, speech, hop_s):
    """The time in the take of `speech_s` seconds into its speech-only audio."""
    steps = np.flatnonzero(np.asarray(speech, float) > 0.5)
    if not len(steps):
        return 0.0
    return float(steps[min(int(speech_s / hop_s), len(steps) - 1)] * hop_s)


def change_spans(found, speech, hop_s, threshold, label="voice changes"):
    """Where the voice changes, in take time: between the two parts of `voice_change` or
    `voice_drift` (a window either side of a split), when the contrast reaches `threshold`."""
    if not found or found[0] < threshold:
        return []
    contrast, start, end = found
    if end - start < 1.0:
        start, end = (start + end) / 2 - 0.5, (start + end) / 2 + 0.5
    return [
        dict(
            start=take_time(max(0.0, start), speech, hop_s),
            end=take_time(end, speech, hop_s),
            note=f"{label} ({contrast:.2f})",
        )
    ]
