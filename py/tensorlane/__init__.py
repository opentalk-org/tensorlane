"""Python for Tensorlane. Pipeline definitions live in .tlane files."""

from dataclasses import dataclass
from importlib import import_module


@dataclass(frozen=True)
class Tensor:
    """A row-major float64 tensor with a shape supplied by the value."""

    shape: list[int]
    values: list[float]

    def __post_init__(self):
        size = 1
        for axis in self.shape:
            if type(axis) is not int or axis < 1 or axis > len(self.values) // size:
                raise ValueError("invalid tensor extent")
            size *= axis
        if size != len(self.values):
            raise ValueError("tensor length does not match dimensions")

    def __class_getitem__(cls, axes):
        # A shaped annotation binds a flat vector whose dimensions belong
        # to the pipeline schema. The compiler checks the dtype and axes.
        return list[axes[0]]


def __getattr__(name):
    # Workers import this package too, and need no client.
    sdk = None if name.startswith("_") else import_module(".sdk", __name__)
    if name not in (sdk.__all__ if sdk else ()):
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return getattr(sdk, name)
