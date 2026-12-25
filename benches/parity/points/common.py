"""Shared building blocks for point definitions: deterministic generators both contenders use
and a files() factory that substitutes the trial salt into a flow template."""

# Generator module for seeded Tensorlane inputs. `value(i)` matches baselines/jobs/common.py.
GEN = '''from collections.abc import Iterator

from ops._types import Fact, Wide


def value(i: int) -> int:
    return (i * 2654435761) % 1000003


def payloads(n: int, size: int) -> list[bytes]:
    return [value(i).to_bytes(8, "little") * (size // 8) for i in range(n)]


def edited(n: int, delta: int) -> list[int]:
    """`numbers(n)` with row 0 changed by `delta`: exactly one changed row per trial."""
    return [value(i) + (delta if i == 0 else 0) for i in range(n)]


def numbers(n: int) -> list[int]:
    return [value(i) for i in range(n)]


def facts(n: int, keys: int) -> Iterator[Fact]:
    for i in range(n):
        yield Fact(k=i % keys, v=value(i))


def wide(n: int) -> Iterator[Wide]:
    for i in range(n):
        x = value(i)
        yield Wide(**{f"c{c}": x + c for c in range(50)})
'''

TYPES = (
    "type Fact { k: int, v: int }\n"
    "type Wide { " + ", ".join(f"c{c}: int" for c in range(50)) + " }\n"
)


def flow(template: str, modules: dict[str, str]):
    """files(salt) for a flow whose template uses `{salt}`; GEN and TYPES are always present."""
    def files(salt: int) -> dict:
        return {"ops/gen.py": GEN, **modules, "flow.tlane": TYPES + template.replace("{salt}", str(salt))}
    return files
