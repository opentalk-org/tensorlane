import shutil
import tarfile
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path


@dataclass
class Member:
    id: str
    size: int
    file: Path


def untar(tar: Path) -> Iterator[Member]:
    """Streams a .tar and yields each regular file in it, identified by its path inside the archive."""
    out = Path(tempfile.mkdtemp())
    with tar.open("rb") as raw, tarfile.open(fileobj=raw, mode="r|*") as tf:
        for n, member in enumerate(tf):
            if not member.isfile():
                continue
            target = out / str(n) / Path(member.name).name
            target.parent.mkdir()
            with tf.extractfile(member) as src, target.open("wb") as dst:
                shutil.copyfileobj(src, dst)
            yield Member(id=member.name, size=member.size, file=target)
