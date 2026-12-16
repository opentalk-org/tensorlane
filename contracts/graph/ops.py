from typing import Iterator


def twice(value: int) -> int:
    return value * 2


def expand(value: int) -> Iterator[int]:
    yield value
    yield value + 1


def total(values: Iterator[int]) -> int:
    return sum(values)
