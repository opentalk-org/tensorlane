import io
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from examples.speech.models.sources import checkout


class SourcesTests(unittest.TestCase):
    def test_a_repository_is_unpacked_once_at_its_commit(self):
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w:gz") as tar:
            member = tarfile.TarInfo("Code-abc/module.py")
            member.size = 5
            tar.addfile(member, io.BytesIO(b"x = 1"))
        archive.seek(0)
        with (
            tempfile.TemporaryDirectory() as home,
            patch("huggingface_hub.constants.HF_HOME", home),
            patch("urllib.request.urlopen", return_value=archive) as fetch,
        ):
            paths = [checkout("owner/Code", "abc"), checkout("owner/Code", "abc")]
            self.assertEqual(Path(paths[0], "module.py").read_text(), "x = 1")
        self.assertEqual(paths, [f"{home}/code/Code-abc"] * 2)
        fetch.assert_called_once_with("https://github.com/owner/Code/archive/abc.tar.gz")


if __name__ == "__main__":
    unittest.main()
