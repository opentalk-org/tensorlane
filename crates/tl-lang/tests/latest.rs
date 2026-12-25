mod fixtures;

use tl_core::Result;
use tl_lang::{Frontend, generate};
use tl_source::InMemoryVfs;

fn check(body: &str) -> Result<()> {
    check_leaf("scores.py", body)
}

fn check_leaf(file: &str, body: &str) -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        file,
        "from ops._types import Scores\n\
         def inc(x:int)->int: return x+1\n\
         def read(x:int, s:Scores)->int: return x+s.score\n\
         def add(x:int, y:int)->int: return x+y\n\
         def total(x:int, ys:list[int])->int: return x+sum(ys)",
    );
    repo.add(
        "main.tlane",
        format!(
            "type Scores {{ score:int }}\nfrom \"{file}\" import inc, read, add, total\nlet t=[1,2]\n{body}"
        ),
    );
    for (name, data) in generate(&repo)? {
        repo.add(&name, data);
    }
    Frontend::new(fixtures::no_sql).compile(&repo)?;
    Ok(())
}

#[test]
fn leaf_cannot_load_the_generated_package_it_shadows() {
    let body = "let w=inc(t) tune w {persist=\"auto\"} let out=add(t,latest(w))";
    let error = check_leaf("ops.py", body).unwrap_err();
    assert!(error.to_string().contains("unresolved repository or locked import ops._types"), "{error}");
    check(body).unwrap();
}

#[test]
fn latest_requires_durable_bindings_and_projected_fields() -> Result<()> {
    for case in [
        "temp let w=inc(t) let out=add(t,latest(w))",
        "temp let w=inc(t) let alias=w let out=add(t,latest(alias.value))",
        "let out=add(t,latest(w.score)) let w=t extend { temp score=inc(t) }",
        "let out=read(t,latest(w)) let w=t extend { temp score=inc(t) }",
    ] {
        let error = check(case).unwrap_err();
        assert!(error.to_string().contains("latest requires a committed input"), "{case}: {error}");
    }
    check("let w=t extend { temp ignored=inc(t) score=inc(t) } let out=read(t,latest(w))")?;
    check("temp let w=inc(t) let out=total(t,broadcast(w))")?;
    check("let w=inc(t) tune w {persist=\"auto\"} let out=add(t,latest(w))")?;
    check("temp let w=inc(t) tune w {persist=\"store\"} let out=add(t,latest(w))")
}
