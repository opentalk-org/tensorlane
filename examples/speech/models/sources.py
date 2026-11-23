"""Inference code that a model publishes as a source tree, not as a package."""


def checkout(repository, commit):
    """The directory of a GitHub repository at one commit, unpacked once. It appears whole:
    an unpacking that fails leaves nothing behind."""
    import os
    import tarfile
    import tempfile
    import urllib.request
    from pathlib import Path

    from huggingface_hub import constants

    target = Path(constants.HF_HOME, "code", f"{repository.split('/')[1]}-{commit}")
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=target.parent) as scratch:
            with urllib.request.urlopen(
                f"https://github.com/{repository}/archive/{commit}.tar.gz"
            ) as archive:
                tarfile.open(fileobj=archive, mode="r|gz").extractall(scratch, filter=_inside)
            try:
                os.rename(Path(scratch, target.name), target)
            except OSError:
                # Another worker unpacked it meanwhile.
                if not target.exists():
                    raise
    return str(target)


def _inside(member, path):
    """`tarfile.data_filter` that leaves out a link pointing outside the tree: Matcha-TTS
    holds one to an absolute path."""
    import tarfile

    try:
        return tarfile.data_filter(member, path)
    except (tarfile.AbsoluteLinkError, tarfile.LinkOutsideDestinationError):
        return None
