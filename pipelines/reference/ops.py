"""Finite build graph, test execution and resource-controlled job inputs."""
from collections.abc import Iterator
from struct import iter_unpack, pack
from time import sleep


def assemble(program: str) -> bytes:
    code = bytearray()
    for line in program.split(","):
        operator, operand = line.split()
        opcode = {"add": 0, "mul": 1}[operator]
        code.extend(pack("<Bi", opcode, int(operand)))
    return bytes(code)


def run_cases(programs: Iterator[bytes], xs: Iterator[int], answers: Iterator[int]) -> Iterator[bool]:
    for program, x, expected in zip(programs, xs, answers, strict=True):
        for opcode, operand in iter_unpack("<Bi", program):
            if opcode == 0:
                x += operand
            elif opcode == 1:
                x *= operand
            else:
                raise ValueError("invalid opcode")
        yield x == expected


def advance(values: Iterator[int]) -> int:
    return max(values) * 2


def timed(payload: int, delay_ms: int) -> int:
    if delay_ms < 0:
        raise ValueError("negative delay")
    sleep(delay_ms / 1000)
    return payload * payload
