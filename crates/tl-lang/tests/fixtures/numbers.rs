use tl_source::InMemoryVfs;

pub fn sources() -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "ops.py",
        "from typing import Iterator
def twice(value: int) -> int: return value * 2
def expand(value: int) -> Iterator[int]:
    yield value
    yield value + 1
def total(values: Iterator[int]) -> int: return sum(values)
",
    );
    repo.add(
        "main.tlane",
        r#"from "ops.py" import twice, expand, total
        let data = [2, 4]
        let result = twice(data.value)
        let expanded = expand(data.value)
        let reduced = total(data.value group all)
        tune result { concurrency = 8 }"#,
    );
    repo
}
