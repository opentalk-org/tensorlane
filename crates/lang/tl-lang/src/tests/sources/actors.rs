//! Temporary rows reach an actor only while they are produced.
use super::*;

fn compile(program: &str) -> Result<()> {
    let mut repo = InMemoryVfs::default();
    for (path, text) in [
        (
            "op.py",
            "def inc(x: int) -> int: return x + 1\n\nclass Sum:\n    def __init__(self) -> None: self.n = 0\n    def __call__(self, x: int) -> int:\n        self.n += x\n        return self.n\n",
        ),
        (
            "main.tlane",
            &format!(
                "from \"op.py\" import inc, Sum\nlet n = [1, 2]\nlet m = [3]\ndeterministic actor a = Sum()\ndeterministic actor b = Sum()\n{program}"
            ),
        ),
    ] {
        repo.add(path, text);
    }
    Frontend::new(no_sql).compile(&repo).map(|_| ())
}

#[test]
fn temporary_rows_may_feed_and_leave_actor_calls() {
    for program in [
        "temp let t = inc(n.value) let x = a(t.value)",
        "temp let x = a(n.value) let y = inc(x.value)",
        "temp let x = a(n.value) let y = a(m.value)",
        "temp let t = inc(n.value) let x = a(t.value) let y = b(t.value)",
        "temp let t = inc(n.value) temp let u = inc(m.value) let x = a(t.value) let y = a(u.value)",
        "let t = inc(n.value) let x = a(t.value) let y = a(t.value)",
    ] {
        compile(program).unwrap_or_else(|e| panic!("{program}: {e}"));
    }
}

#[test]
fn an_actor_cannot_reach_rows_its_earlier_call_consumes() {
    // Both calls would have to run at once, yet the second waits for the
    // state of the first. Such a run used to fail after it had started.
    for (program, name) in [
        ("temp let t = inc(n.value) let x = a(t.value) let y = a(t.value)", "temp t "),
        ("temp let x = a(n.value) let y = a(x.value)", "temp x "),
        (
            "temp let t = inc(n.value) temp let u = inc(t.value) let x = a(t.value) let y = a(u.value)",
            "temp t ",
        ),
        (
            "let t = inc(n.value) let x = a(t.value) let y = a(t.value) tune t { persist = \"temp\" }",
            "temp t ",
        ),
    ] {
        let error = compile(program).unwrap_err().to_string();
        assert!(error.contains(name) && error.contains("main.tlane:y"), "{program}: {error}");
    }
}
