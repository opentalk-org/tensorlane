"""The package's `fg` script: the CLI of the `fg` binary, run by `fieldgraph._native`."""

import os
import signal
import sys

from fieldgraph import _native


def main() -> None:
    # Workers of a node started here run with this Python, which has fieldgraph.
    os.environ.setdefault("FG_PYTHON", sys.executable)
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    sys.exit(_native.cli(sys.argv))
