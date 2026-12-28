//! Negative and positive safety tests for Python AST normalization, local
//! binding tracking, docstring stripping, and canonical call argument hashing.
mod fixtures;

use fixtures::no_sql;
use tl_core::Result;
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

fn op_hash(py: &str, tlane: &str) -> Result<String> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", py);
    repo.add("main.tlane", tlane);
    let c = Frontend::new(no_sql).compile(&repo)?;
    Ok(c.graph.nodes[&c.names.tables["main.tlane:out"].row.node].op_hash.clone())
}

#[test]
fn local_and_docstring_normalization_never_hides_semantic_edits() -> Result<()> {
    let tlane = "from \"ops.py\" import f\nlet a=[1,2]\nlet out=f(a)";

    // Negative 1: edited constant or expression bound to a local and then used.
    let c1 = op_hash("def f(x:int)->int:\n    k = 10\n    return x + k\n", tlane)?;
    let c2 = op_hash("def f(x:int)->int:\n    k = 20\n    return x + k\n", tlane)?;
    assert_ne!(c1, c2, "changing a local constant value must change op_hash");
    let c3 = op_hash("def f(x:int)->int:\n    k = x * 2\n    return x + k\n", tlane)?;
    assert_ne!(c1, c3, "changing a local expression must change op_hash");

    // Negative 2: a local that shadows a global or import and is then read.
    let s1 = op_hash("VAL = 1\ndef f(x:int)->int:\n    VAL = 10\n    return x + VAL\n", tlane)?;
    let s2 = op_hash("VAL = 1\ndef f(x:int)->int:\n    VAL = 20\n    return x + VAL\n", tlane)?;
    assert_ne!(s1, s2, "changing a shadowing local value must change op_hash");
    let s3 = op_hash("VAL = 1\ndef f(x:int)->int:\n    return x + VAL\n", tlane)?;
    assert_ne!(s1, s3, "removing shadowing so global is read must change op_hash");

    // Negative 3: default parameter value changed in signature.
    let d1 = op_hash("def f(x:int, y:int=1)->int:\n    return x + y\n", tlane)?;
    let d2 = op_hash("def f(x:int, y:int=2)->int:\n    return x + y\n", tlane)?;
    assert_ne!(d1, d2, "changing a default parameter value must change op_hash");

    // Negative 4: closure, comprehension, or lambda variable whose body changes.
    let cl1 = op_hash("def f(x:int)->int:\n    def inner(n): return n + 1\n    return inner(x)\n", tlane)?;
    let cl2 = op_hash("def f(x:int)->int:\n    def inner(n): return n + 2\n    return inner(x)\n", tlane)?;
    assert_ne!(cl1, cl2, "changing a closure body must change op_hash");
    let cm1 = op_hash("def f(x:int)->int:\n    return sum([i + 1 for i in range(x)])\n", tlane)?;
    let cm2 = op_hash("def f(x:int)->int:\n    return sum([i * 2 for i in range(x)])\n", tlane)?;
    assert_ne!(cm1, cm2, "changing a comprehension body must change op_hash");
    let lm1 = op_hash("def f(x:int)->int:\n    g = lambda n: n + 1\n    return g(x)\n", tlane)?;
    let lm2 = op_hash("def f(x:int)->int:\n    g = lambda n: n - 1\n    return g(x)\n", tlane)?;
    assert_ne!(lm1, lm2, "changing a lambda body must change op_hash");

    // Negative 5: non-docstring string literal (after assignment, or f-string).
    let st1 = op_hash("def f(x:int)->int:\n    a = x\n    \"first\"\n    return a\n", tlane)?;
    let st2 = op_hash("def f(x:int)->int:\n    a = x\n    \"second\"\n    return a\n", tlane)?;
    assert_ne!(st1, st2, "non-docstring string statement must change op_hash");
    let fs1 = op_hash("def f(x:int)->int:\n    s = f\"a={x}\"\n    return len(s)\n", tlane)?;
    let fs2 = op_hash("def f(x:int)->int:\n    s = f\"b={x}\"\n    return len(s)\n", tlane)?;
    assert_ne!(fs1, fs2, "f-string literal change must change op_hash");

    // Positive 1: docstring-only edit preserves hash.
    let p1 = op_hash("def f(x:int)->int:\n    \"\"\"doc one\"\"\"\n    return x + 1\n", tlane)?;
    let p2 = op_hash("def f(x:int)->int:\n    \"\"\"doc two\"\"\"\n    return x + 1\n", tlane)?;
    assert_eq!(p1, p2, "docstring-only edit should preserve op_hash");

    // Positive 2: unreached global shadowed by local does not invalidate hash.
    let sh1 = op_hash("helper = 1\ndef f(x:int)->int:\n    helper = x\n    return helper + 1\n", tlane)?;
    let sh2 = op_hash("helper = 999\ndef f(x:int)->int:\n    helper = x\n    return helper + 1\n", tlane)?;
    assert_eq!(sh1, sh2, "editing an unreached shadowed global should preserve op_hash");

    // Positive 3: positional vs keyword call targeting the same parameter preserves hash.
    let pos = op_hash("def f(x:int)->int:\n    return x + 1\n", tlane)?;
    let kw = op_hash(
        "def f(x:int)->int:\n    return x + 1\n",
        "from \"ops.py\" import f\nlet a=[1,2]\nlet out=f(x=a)",
    )?;
    assert_eq!(pos, kw, "f(x=a) and f(a) should share op_hash");
    Ok(())
}

#[test]
fn root_rust_file_with_absent_generated_types_module_validates() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("worker.rs", "mod types;\npub fn f(x: i64) -> i64 { x }\n");
    let report = Frontend::new(no_sql).check(&repo)?;
    assert!(report.diagnostics.is_empty(), "{:?}", report.diagnostics);
    Ok(())
}
