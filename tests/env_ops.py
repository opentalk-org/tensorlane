"""Ops that workers with an `env=` run: this module imports only the standard library, so it
imports in any env (a test module imports pytest, which an env lacks)."""

import os
import sys


def pid(x: int) -> int:
    return os.getpid()


def interpreter(x: int) -> str:
    return sys.executable


def six_version(x: int) -> str:
    import six

    return six.__version__
