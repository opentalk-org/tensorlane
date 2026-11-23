"""Labels, the NISQA checkpoint and the click detector of the event and artifact checks."""

import hashlib
import tempfile
import urllib.request
from pathlib import Path

import numpy as np

VOCAL_LABELS = {
    "Laughter",
    "Baby laughter",
    "Giggle",
    "Snicker",
    "Belly laugh",
    "Chuckle, chortle",
    "Crying, sobbing",
    "Whimper",
    "Wail, moan",
    "Sigh",
    "Humming",
    "Groan",
    "Grunt",
    "Singing",
}
NISQA_SHA = "7ec4cf937514dd3f8860b21e66fabd8ca87a168572675ef8d979c4c4ad2e805c"


def nisqa_checkpoint():
    target = Path.home() / ".cache" / "fieldgraph-tts-benchmark" / (NISQA_SHA + ".tar")
    if not target.is_file():
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as stream:
            temporary = Path(stream.name)
        try:
            urllib.request.urlretrieve(
                "https://github.com/gabrielmittag/NISQA/raw/refs/heads/master/weights/nisqa.tar", temporary
            )
            if hashlib.sha256(temporary.read_bytes()).hexdigest() != NISQA_SHA:
                raise ValueError("NISQA checkpoint hash differs")
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    if hashlib.sha256(target.read_bytes()).hexdigest() != NISQA_SHA:
        raise ValueError("NISQA checkpoint hash differs")
    return target


def click_prominence(audio, rate):
    from scipy.ndimage import median_filter

    delta = np.diff(audio)
    if len(delta) < 16:
        return 0.0
    local = median_filter(np.abs(delta), size=max(3, int(rate * 0.01) | 1), mode="nearest")
    # An impulse has consecutive opposite derivatives, unlike a sustained high-frequency sound.
    strength = np.minimum(np.abs(delta[:-1]), np.abs(delta[1:]))
    reversal = delta[:-1] * delta[1:] < 0
    candidates = reversal & (strength > 0.08)
    ratios = strength[candidates] / np.maximum(local[:-1][candidates], 0.005)
    return float(np.max(ratios)) if len(ratios) else 0.0
