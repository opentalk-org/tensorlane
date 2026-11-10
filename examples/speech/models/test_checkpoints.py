import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from examples.speech.benchmark.types import GenerationLimitError
from examples.speech.models import checkpoints
from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take


class Project:
    """A project whose `mv_checkpoints` holds the row c1 with one blob."""

    def __init__(self, blob):
        self.blob, self.queries = blob, []

    def sql(self, query):
        self.queries.append(query)
        rows = [{"blob": "ab" * 32}] if "_id = 'c1'" in query else []
        return SimpleNamespace(to_pylist=lambda: rows)

    def get(self, digest):
        return self.blob if digest == "ab" * 32 else None


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        checkpoints._fetch.cache_clear()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.blob = Path(directory.name) / "blob"
        self.blob.write_bytes(b"weights")
        self.project, self.opened = Project(self.blob), []

        def project(name, *, store=None, cluster=None):
            self.opened.append((name, store, cluster))
            return self.project

        patcher = patch.dict(sys.modules, {"fieldgraph": SimpleNamespace(project=project)})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_a_spec_without_a_checkpoint_loads_the_published_revision(self):
        self.assertIsNone(checkpoint_file({"model_id": "m", "revision": "r"}))
        self.assertEqual(self.opened, [])

    def test_the_named_row_gives_its_blob_as_a_local_file_once(self):
        spec = {"checkpoint": {"project": "tts", "store": "/store", "id": "c1"}}
        self.assertEqual(checkpoint_file(spec).read_bytes(), b"weights")
        self.assertEqual(checkpoint_file(spec), self.blob)
        self.assertEqual(self.opened, [("tts", "/store", None)])
        self.assertEqual(self.project.queries, ["SELECT blob FROM mv_checkpoints WHERE _id = 'c1'"])

    def test_a_missing_row_fails(self):
        with self.assertRaises(LookupError):
            checkpoint_file({"checkpoint": {"project": "tts", "cluster": "fg://host:1", "id": "it's"}})
        self.assertEqual(self.opened, [("tts", None, "fg://host:1")])
        self.assertIn("_id = 'it''s'", self.project.queries[0])


class TakeTests(unittest.TestCase):
    def test_a_take_is_mono_float32_audio_or_its_failure(self):
        audio = take("Model", [[0.5, -0.5]], 24000)
        self.assertEqual(
            (audio.samples.dtype.name, audio.samples.shape, audio.sample_rate), ("float32", (2,), 24000)
        )
        self.assertIsInstance(take("Model", [0.5], 24000, capped=True), GenerationLimitError)
        empty = take("Model", [], 24000)
        self.assertEqual((type(empty), str(empty)), (RuntimeError, "Model returned no audio"))

    def test_a_failed_take_does_not_stop_the_others(self):
        def generate(request):
            if request == 2:
                raise ValueError("bad")
            return request * 10

        first, failed, last = each([1, 2, 3], generate)
        self.assertEqual((first, last), (10, 30))
        self.assertIsInstance(failed, ValueError)


if __name__ == "__main__":
    unittest.main()
