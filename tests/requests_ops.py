"""Ops of tests/test_requests.py in a module of their own: their code bundle differs from the one
`run.cold` stores, so the rows before it never store that one, and each row pays only its own."""


def kids(x: int):
    yield {"v": x}


def inc(x: int) -> int:
    return x + 1
