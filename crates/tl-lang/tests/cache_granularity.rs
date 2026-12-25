//! Regression tests verifying semantic hashing avoids over-invalidation across
//! Python/Rust manifests, locks, AST normalization, calls, unions, SQL, and loops.
mod fixtures;

use fixtures::no_sql;
use tl_core::{Map, Result};
use tl_graph::{Field, OpKind, Schema, SqlSpec, TypeSpec};
use tl_lang::{Frontend, generate};
use tl_source::{InMemoryVfs, Vfs};

fn op_hash(repo: &InMemoryVfs, table: &str) -> Result<String> {
    let c = Frontend::new(no_sql).compile(repo)?;
    Ok(c.graph.nodes[&c.names.tables[table].row.node].op_hash.clone())
}

#[test]
fn python_manifest_and_uv_lock_prune_unrelated_fields_and_packages() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("main.tlane", "from \"ops.py\" import f let a=[1,2] let out=f(a)");
    repo.add("ops.py", "import used_lib\ndef f(x:int)->int: return used_lib.inc(x)");
    repo.add(
        "pyproject.toml",
        "[project]\nname='demo'\ndescription='v1'\nreadme='README.md'\nrequires-python='>=3.12'\n\
         dependencies=['used-lib']\n[dependency-groups]\ndev=['pytest==8']\n\
         [tool.ruff]\nline-length=100\n",
    );
    repo.add(
        "uv.lock",
        "version = 1\n\
         [[package]]\nname = 'used-lib'\nversion = '1.0'\ndependencies = [{ name = 'sub-dep' }]\n\
         [[package]]\nname = 'sub-dep'\nversion = '1.0'\n\
         [[package]]\nname = 'unused-lib'\nversion = '1.0'\n",
    );
    let base = op_hash(&repo, "main.tlane:out")?;

    // Unrelated pyproject metadata, dev groups, tool config, and unreached packages preserve hash.
    repo.add(
        "pyproject.toml",
        "[project]\nname='demo'\ndescription='v2'\nreadme='OTHER.md'\nauthors=[{name='a'}]\n\
         urls={home='https://example.com'}\nrequires-python='>=3.12'\ndependencies=['used-lib']\n\
         [dependency-groups]\ndev=['pytest==9']\n[tool.ruff]\nline-length=120\n",
    );
    repo.add(
        "uv.lock",
        "version = 1\n\
         [[package]]\nname = 'used-lib'\nversion = '1.0'\ndependencies = [{ name = 'sub-dep' }]\n\
         [[package]]\nname = 'sub-dep'\nversion = '1.0'\n\
         [[package]]\nname = 'unused-lib'\nversion = '2.0'\n",
    );
    assert_eq!(base, op_hash(&repo, "main.tlane:out")?);

    // Transitive runtime dependency change DOES invalidate.
    let changed = repo
        .text("uv.lock")?
        .replace("name = 'sub-dep'\nversion = '1.0'", "name = 'sub-dep'\nversion = '2.0'");
    repo.add("uv.lock", changed);
    assert_ne!(base, op_hash(&repo, "main.tlane:out")?);

    // When zero third-party imports are reached, changing third-party lock entries preserves hash.
    repo.add("ops.py", "def f(x:int)->int: return x + 1");
    let pure = op_hash(&repo, "main.tlane:out")?;
    let changed = repo
        .text("uv.lock")?
        .replace("name = 'used-lib'\nversion = '1.0'", "name = 'used-lib'\nversion = '9.0'");
    repo.add("uv.lock", changed);
    assert_eq!(pure, op_hash(&repo, "main.tlane:out")?);
    Ok(())
}

#[test]
fn python_prunes_types_helpers_docstrings_import_order_and_local_shadowing() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        "type Used { x:int }\ntype Unused { y:str }\nfrom \"ops/main.py\" import f\n\
         external rows:Used\nlet out=f(rows)",
    );
    repo.add("ops/helper.py", "def used(x): return x + 1\ndef unused(x): return x + 10\n");
    repo.add(
        "ops/main.py",
        "\"\"\"module doc v1\"\"\"\nfrom ._types import Used\nfrom .helper import used\n\
         CONST = 1\nUNUSED_CONST = 10\n\
         def shadow_target(): return 1\n\
         def dead_fn():\n    import missing_mod\n    return missing_mod.x\n\
         def f(r: Used) -> int:\n    \"\"\"fn doc v1\"\"\"\n    shadow_target = r.x\n    return used(shadow_target) + CONST\n",
    );
    for (name, content) in generate(&repo)? {
        repo.add(&name, content);
    }
    let base = op_hash(&repo, "main.tlane:out")?;

    // Changing Unused record, helper.unused, docstrings, import order, UNUSED_CONST, and shadowed def preserves hash.
    repo.add(
        "main.tlane",
        "type Used { x:int }\ntype Unused { y:int }\nfrom \"ops/main.py\" import f\n\
         external rows:Used\nlet out=f(rows)",
    );
    repo.add("ops/helper.py", "def used(x): return x + 1\ndef unused(x): return x + 999\n");
    repo.add(
        "ops/main.py",
        "\"\"\"module doc v2\"\"\"\nfrom .helper import used\nfrom ._types import Used\n\
         UNUSED_CONST = 99\nCONST = 1\n\
         def shadow_target(): return 999\n\
         def dead_fn():\n    import another_missing\n    return another_missing.y\n\
         def f(r: Used) -> int:\n    \"\"\"fn doc v2\"\"\"\n    shadow_target = r.x\n    return used(shadow_target) + CONST\n",
    );
    for (name, content) in generate(&repo)? {
        repo.add(&name, content);
    }
    assert_eq!(base, op_hash(&repo, "main.tlane:out")?);

    // Changing reached helper.used DOES invalidate.
    repo.add("ops/helper.py", "def used(x): return x + 2\ndef unused(x): return x + 999\n");
    assert_ne!(base, op_hash(&repo, "main.tlane:out")?);
    Ok(())
}

#[test]
fn rust_prunes_dev_metadata_profiles_lock_docs_cfg_test_and_standard_macros() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("main.tlane", "from \"crate/src/lib.rs\" import f let a=[1] let out=f(a)");
    repo.add(
        "crate/Cargo.toml",
        "[package]\nname='demo'\nversion='0.1.0'\nedition='2024'\ndescription='v1'\n\
         [dependencies]\nused = '1'\n\
         [dev-dependencies]\nproptest = '1'\n\
         [profile.dev]\nopt-level = 0\n\
         [profile.release]\nopt-level = 3\n",
    );
    repo.add(
        "crate/Cargo.lock",
        "version = 4\n\
         [[package]]\nname='demo'\nversion='0.1.0'\ndependencies=['used', 'proptest']\n\
         [[package]]\nname='used'\nversion='1.0.0'\n\
         [[package]]\nname='proptest'\nversion='1.0.0'\n",
    );
    repo.add(
        "crate/src/lib.rs",
        "/// doc v1\n#[inline]\npub fn f(x: i64) -> i64 { let _v = vec![x]; x }\n\
         #[cfg(test)]\nmod tests { #[test] fn t() { assert_eq!(1, 1); } }\n",
    );
    repo.add("crate/src/unreferenced.rs", "pub fn nope() {}");
    repo.add("crate/src/bin/tool.rs", "fn main() {}");
    repo.add("crate/tests/it.rs", "fn t() {}");
    let base = op_hash(&repo, "main.tlane:out")?;

    repo.add(
        "crate/Cargo.toml",
        "[package]\nname='demo'\nversion='0.1.0'\nedition='2024'\ndescription='v2'\n\
         [dependencies]\nused = '1'\n\
         [dev-dependencies]\nproptest = '2'\n\
         [[test]]\nname='it'\npath='tests/it.rs'\n\
         [profile.dev]\nopt-level = 1\n\
         [profile.release]\nopt-level = 3\n",
    );
    repo.add(
        "crate/Cargo.lock",
        "version = 4\n\
         [[package]]\nname='demo'\nversion='0.1.0'\ndependencies=['used', 'proptest']\n\
         [[package]]\nname='used'\nversion='1.0.0'\n\
         [[package]]\nname='proptest'\nversion='2.0.0'\n",
    );
    repo.add(
        "crate/src/lib.rs",
        "/// doc v2\n#[inline]\npub fn f(x: i64) -> i64 { let _v = vec![x]; x }\n\
         #[cfg(test)]\nmod tests { #[test] fn t() { assert_eq!(2, 2); } }\n",
    );
    repo.add("crate/src/unreferenced.rs", "pub fn nope() { panic!(); }");
    repo.add("crate/src/bin/tool.rs", "fn main() { println!(\"hi\"); }");
    repo.add("crate/tests/it.rs", "fn t() { assert!(true); }");
    assert_eq!(base, op_hash(&repo, "main.tlane:out")?);

    // Changing a runtime dependency in Cargo.lock DOES invalidate.
    let changed = repo
        .text("crate/Cargo.lock")?
        .replace("name='used'\nversion='1.0.0'", "name='used'\nversion='1.1.0'");
    repo.add("crate/Cargo.lock", changed);
    assert_ne!(base, op_hash(&repo, "main.tlane:out")?);
    Ok(())
}

#[test]
fn call_args_canonicalize_hash_without_changing_wire_slot_keys() -> Result<()> {
    let compile = |expr: &str| -> Result<tl_graph::OpNode> {
        let mut repo = InMemoryVfs::default();
        repo.add("ops.py", "def add(x:int, y:int = 5)->int: return x + y");
        repo.add("main.tlane", format!("from \"ops.py\" import add\nlet a=[1,2]\nlet out={expr}"));
        let c = Frontend::new(no_sql).compile(&repo)?;
        Ok(c.graph.nodes[&c.names.tables["main.tlane:out"].row.node].clone())
    };
    let p = compile("add(a)")?;
    let k = compile("add(x=a)")?;
    let e = compile("add(a, y=5)")?;
    assert_eq!(p.op_hash, k.op_hash);
    assert_eq!(p.op_hash, e.op_hash);
    assert!(p.inputs.contains_key("pos:0"));
    assert!(k.inputs.contains_key("kw:x"));
    let OpKind::Compute { call: e_call, .. } = &e.kind else { panic!() };
    assert!(e_call.args.contains_key("kw:y"));
    assert_ne!(p.op_hash, compile("add(a, y=6)")?.op_hash);
    Ok(())
}

#[test]
fn union_derived_slots_do_not_shift_when_sibling_op_changes() -> Result<()> {
    let compile = |delta: i64| -> Result<_> {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "ops.py",
            format!("def f1(x:int)->int: return x + {delta}\ndef f2(x:int)->int: return x * 2"),
        );
        repo.add(
            "main.tlane",
            "from \"ops.py\" import f1, f2\nexternal b:{id:int}\n\
             let eb=b extend { z_col=f1(eb.id) a_col=f2(eb.id) }\nlet u=[...eb]",
        );
        Frontend::new(no_sql).compile(&repo)
    };
    let c1 = compile(1)?;
    let c2 = compile(2)?;
    assert_eq!(
        c1.names.tables["main.tlane:u"].columns["a_col"].column,
        c2.names.tables["main.tlane:u"].columns["a_col"].column,
    );
    Ok(())
}

#[test]
fn sql_pointwise_pure_scalars_and_canonical_ast() -> Result<()> {
    let compile = |sql: &str| -> Result<tl_graph::OpNode> {
        let mut repo = InMemoryVfs::default();
        repo.add("main.tlane", format!("external t:{{a:int b:int}}\nlet q=sql`{sql}`"));
        let ok = |_: &str, _: &Map<String, Schema>| Ok(vec![Field::new("v", TypeSpec::Int)]);
        let c = Frontend::new(ok).compile(&repo)?;
        Ok(c.graph.nodes[&c.names.tables["main.tlane:q"].row.node].clone())
    };
    let n1 =
        compile("SELECT CASE WHEN a > 0 THEN lower('X') ELSE 'Y' END AS v FROM ${t} WHERE a > 0 AND b > 0")?;
    let n2 = compile(
        "SELECT CASE WHEN a > 0 THEN lower('X') ELSE 'Y' END AS v FROM ${t} AS r WHERE (b > 0) AND (a > 0)",
    )?;
    let OpKind::Sql(s1) = &n1.kind else { panic!() };
    assert!(
        s1.computed_filter && !s1.mask && !s1.aligned,
        "pure scalar CASE/lower filter should remain pointwise"
    );
    assert_eq!(n1.op_hash, n2.op_hash);
    let pure = compile("SELECT CASE WHEN a > 0 THEN lower('X') ELSE 'Y' END AS v FROM ${t}")?;
    let OpKind::Sql(sp) = &pure.kind else { panic!() };
    assert!(sp.aligned, "unfiltered pure scalar CASE/lower should remain aligned");
    let agg = compile("SELECT count(a) AS v FROM ${t}")?;
    let OpKind::Sql(SqlSpec { aligned, .. }) = &agg.kind else { panic!() };
    assert!(!aligned);
    Ok(())
}

#[test]
fn loop_seals_unreturned_internal_lets_and_stop_inputs_into_its_identity() -> Result<()> {
    // runtime.md:111: "Seal roots, feedback, stop inputs and actor positions
    // together." An unreturned binding still executes, so it is sealed and
    // part of the loop's identity, and a stop input is a sealed port.
    let compile = |extra: &str| -> Result<_> {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "main.tlane",
            format!(
                "let seed=[0]\nlet l=loop(max_iters=3) until cur.value >= 2 {{\n\
                 {extra}\nlet cur=seed\nreturn cur\n}}"
            ),
        );
        Frontend::new(no_sql).compile(&repo)
    };
    let c1 = compile("")?;
    let c2 = compile("let dead_a=[99]\nlet dead_b=[100]")?;
    let n1 = &c1.graph.nodes[&c1.names.tables["main.tlane:l"].row.node];
    let n2 = &c2.graph.nodes[&c2.names.tables["main.tlane:l"].row.node];
    assert_ne!(n1.op_hash, n2.op_hash, "an executed internal let changes the loop identity");
    let OpKind::Loop { bindings: b1, .. } = &n1.kind else { panic!() };
    let OpKind::Loop { bindings: b2, .. } = &n2.kind else { panic!() };
    assert_eq!(b1.exports.len(), 1);
    assert_eq!(b2.exports.len(), 3, "every top-level binding is sealed");
    for b in [b1, b2] {
        for stop in b.stop_inputs.values() {
            assert!(
                b.exports.values().any(|out| out.columns.contains(stop)),
                "every stop input is a sealed export column"
            );
        }
    }
    // Only the returned binding is exposed under the loop's name.
    assert!(c2.names.tables.contains_key("main.tlane:l.cur"));
    assert!(!c2.names.tables.contains_key("main.tlane:l.dead_a"));
    Ok(())
}

#[test]
fn loop_exports_unreturned_feedback_binding_without_exposing_alias() -> Result<()> {
    let compile = |extra: &str| -> Result<_> {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "main.tlane",
            format!(
                "from \"ops.py\" import inc\n\
                 let seed=[0]\n\
                 let l=loop(max_iters=3) {{\n\
                 {extra}\n\
                 let cur=[...seed, ...next]\n\
                 let next=inc(cur.value)\n\
                 return cur\n}}"
            ),
        );
        repo.add("ops.py", "def inc(x:int)->int: return x + 1");
        Frontend::new(no_sql).compile(&repo)
    };
    let c1 = compile("")?;
    let c2 = compile("let dead=[99]")?;
    let n1 = &c1.graph.nodes[&c1.names.tables["main.tlane:l"].row.node];
    let n2 = &c2.graph.nodes[&c2.names.tables["main.tlane:l"].row.node];
    // An executed internal let is sealed and part of the identity (runtime.md:111).
    assert_ne!(n1.op_hash, n2.op_hash);
    let OpKind::Loop { bindings, .. } = &n1.kind else { panic!() };
    assert!(!bindings.feedback.is_empty());
    for fed in &bindings.feedback {
        assert!(
            bindings.exports.contains_key(fed),
            "every feedback row must have a matching sealed export port"
        );
    }
    assert!(c1.names.tables.contains_key("main.tlane:l.cur"));
    assert!(!c1.names.tables.contains_key("main.tlane:l.next"));
    Ok(())
}
