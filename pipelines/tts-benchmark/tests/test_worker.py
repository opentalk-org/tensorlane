"""Worker weight lifetime, batch identity and ASR normalization regressions."""

import hashlib
import importlib.util
import io
import tarfile
import unittest
import wave
from pathlib import Path
from tempfile import TemporaryDirectory

from ..models.audio.recordings import conditioning, recording_hash
from ..models.common.synthesis import Synthesis
from ..models.speech.analysis.normalization import normalize_words


def recording(sample):
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as stream:
        stream.setparams((1, 1, 16000, 0, "NONE", ""))
        stream.writeframes(bytes([sample]) * 64)
    return buffer.getvalue()


class Recordings:
    def __init__(self, path):
        self.path = path
        self.batches = []

    def __call__(self, text):
        self.batches.append(text)
        return [(self.path / name).read_bytes() for name in text]


class WorkerWeights(unittest.TestCase):
    def test_scoring_checkpoint_cache_is_verified(self):
        from ..models.speech.analysis.assets import checkpoint

        with TemporaryDirectory() as root:
            directory = Path(root)
            source = directory / "source"
            source.write_bytes(b"checkpoint")
            digest = hashlib.sha256(source.read_bytes()).hexdigest()
            cache = directory / "cache"
            target = checkpoint("model", source.as_uri(), digest, ".bin", cache)
            self.assertEqual(target.read_bytes(), source.read_bytes())
            source.unlink()
            self.assertEqual(checkpoint("model", source.as_uri(), digest, ".bin", cache), target)
            target.write_bytes(b"damaged")
            with self.assertRaisesRegex(ValueError, "hash differs"):
                checkpoint("model", source.as_uri(), digest, ".bin", cache)

    def test_local_weights_keep_order_and_lifetime(self):
        with TemporaryDirectory() as root:
            path = Path(root)
            for name, value in (("x", 1), ("long", 2)):
                (path / name).write_bytes(recording(value))
            engine = Synthesis(Recordings)
            output = engine.render([path, str(path)], text=["long", "x"])
            self.assertEqual(engine.session.batches, [["x", "long"]])
            self.assertEqual(output, [recording(2), recording(1)])
            engine.close()
            self.assertTrue((path / "x").exists())

    @unittest.skipUnless(
        importlib.util.find_spec("tensorlane_native"),
        "requires the Python worker environment",
    )
    def test_recording_identity_survives_repacking(self):
        from tensorlane._blob import Blob

        wav = recording(7)
        digest = hashlib.sha256(wav)
        with TemporaryDirectory() as temp:
            handles = []
            for hint in (bytes(12), b"X" * 12):
                descriptor = digest.digest() + hint + len(wav).to_bytes(8, "little")
                handle = Blob(None, descriptor, temp)
                handle.small = wav
                self.assertEqual(recording_hash(handle), digest.hexdigest())
                self.assertIsNone(handle.path)
                handles.append(handle)
            first = Blob(None, descriptor, temp, inline=True)
            second = Blob(None, b"other", temp, inline=True)
            self.assertEqual(handles[0].content_key, handles[1].content_key)
            self.assertNotEqual(first.content_key, handles[-1].content_key)
            self.assertEqual(
                conditioning([None, first, second, *handles, first]),
                [None, descriptor, b"other", wav, wav, descriptor],
            )

    @unittest.skipUnless(
        importlib.util.find_spec("tensorlane_native"),
        "requires the Python worker environment",
    )
    def test_distinct_blob_cells_share_one_unpack_and_one_warm_session(self):
        from tensorlane._blob import Blob

        with TemporaryDirectory() as source:
            (Path(source) / "word").write_bytes(recording(1))
            buffer = io.BytesIO()
            with tarfile.open(fileobj=buffer, mode="w", format=tarfile.USTAR_FORMAT) as archive:
                archive.add(source, arcname=".")
            payload = buffer.getvalue()
        descriptor = hashlib.sha256(payload).digest() + bytes(12) + len(payload).to_bytes(8, "little")
        engine = Synthesis(Recordings)
        self.addCleanup(engine.close)
        for dispatch in range(2):
            with TemporaryDirectory() as temp:
                handles = [Blob(None, descriptor, temp) for _ in range(3)]
                for handle in handles:
                    handle.small = payload
                self.assertEqual(engine.render(handles, text=["word"] * 3), [recording(1)] * 3)
                self.assertEqual(sum(handle.path is not None for handle in handles), 1 - dispatch)
        self.assertEqual(engine.session.batches, [["word"] * 3] * 2)
        retained = engine.session.path
        engine.close()
        self.assertFalse(retained.exists())
        for dispatch in range(2):
            with TemporaryDirectory() as temp:
                handles = [Blob(None, payload, temp, inline=True) for _ in range(3)]
                self.assertEqual(engine.render(handles, text=["word"] * 3), [recording(1)] * 3)
                self.assertEqual(sum(handle.path is not None for handle in handles), 1 - dispatch)


@unittest.skipUnless(importlib.util.find_spec("num2words"), "requires pipeline dependencies")
class TranscriptNumbers(unittest.TestCase):
    def heard(self, value, reference, language):
        words = [{"word": word, "start": i, "end": i + 1} for i, word in enumerate(value.split())]
        return [w["word"] for w in normalize_words(words, reference, language)]

    def test_polish_zero_and_clock(self):
        for value in ("0 5", "0:05", "05"):
            self.assertEqual(self.heard(value, "zero pięć", "pl"), ["zero", "pięć"])
        self.assertEqual(self.heard("8:05", "ósmej zero pięć", "pl"), ["ósmej", "zero", "pięć"])

    def test_unsupported_numbers_remain_in_hypothesis(self):
        self.assertEqual(self.heard("8:05:12", "eight oh five", "en"), ["8", "05", "12"])
        self.assertEqual(self.heard("£20", "dwadzieścia", "pl"), ["20"])
        self.assertEqual(self.heard("9" * 100, "zero", "pl"), ["9" * 100])
