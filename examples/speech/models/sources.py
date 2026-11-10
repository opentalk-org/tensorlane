"""Inference code that a model publishes as a source tree, not as a package."""


def checkout(repository, commit):
    """The directory of a GitHub repository at one commit, unpacked once."""
    import tarfile
    import urllib.request
    from pathlib import Path

    from huggingface_hub import constants

    target = Path(constants.HF_HOME, "code", f"{repository.split('/')[1]}-{commit}")
    if not target.exists():
        with urllib.request.urlopen(f"https://github.com/{repository}/archive/{commit}.tar.gz") as archive:
            tarfile.open(fileobj=archive, mode="r|gz").extractall(target.parent, filter="data")
    return str(target)
