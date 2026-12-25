use crate::{compile, node};
use tl_core::Result;
use tl_graph::PersistMode;

#[test]
fn durability_constraints_enforced_after_tune() -> Result<()> {
    // Allowed when `tune` upgrades `temp` to durable for SQL and `latest`.
    compile(
        r#"
        external base: { id: int }
        temp let rows = inc(base.id)
        temp let scalar = 7
        let ext = base extend { temp score = inc(base.id) }
        tune rows { persist = "store" }
        tune scalar { persist = "auto" }
        tune ext.score { persist = "disk" }
        let q1 = sql`SELECT value FROM ${rows}`
        let q2 = sql`SELECT ${scalar} AS v`
        let q3 = sql`SELECT score FROM ${ext}`
        let l1 = add(base.id, latest(rows))
        let l2 = add(base.id, latest(ext.score))
        let l3 = read(base.id, latest(ext))
    "#,
    )?;

    // Rejected when `tune { persist = "temp" }` violates durability.
    for (label, case) in [
        ("sql table", r#"let x = [1] tune x { persist = "temp" } let q = sql`SELECT value FROM ${x}`"#),
        ("sql scalar", r#"let x = 42 tune x { persist = "temp" } let q = sql`SELECT ${x} AS v`"#),
        (
            "sql col",
            r#"external a: { id: int } let t = a extend { y = inc(a.id) } tune t.y { persist = "temp" } let q = sql`SELECT y FROM ${t}`"#,
        ),
        (
            "latest table",
            r#"let t = [1] let w = inc(t) tune w { persist = "temp" } let out = add(t, latest(w))"#,
        ),
        (
            "latest col",
            r#"let t = [1] let w = t extend { score = inc(t) } tune w.score { persist = "temp" } let out = add(t, latest(w.score))"#,
        ),
        (
            "latest record",
            r#"let t = [1] let w = t extend { score = inc(t) } tune w.score { persist = "temp" } let out = read(t, latest(w))"#,
        ),
        ("external temp", r#"external orders: { id: int } tune orders { persist = "temp" }"#),
        (
            "spread opt",
            r#"external a: { id: int } external b: { id: int } let p = a extend { aug = mark(a.id) } let m = [...p, ...b] pick { id, aug? } tune p.aug { persist = "temp" }"#,
        ),
        (
            "temp spread",
            r#"external a: { id: int } external b: { id: int } let p = a extend { temp aug = mark(a.id) } temp let m = [...p, ...b] pick { id, aug? } tune m { persist = "store" }"#,
        ),
        (
            "renamed latest",
            r#"external a: { id: int } let s = a extend { score = inc(a.id) } pick { id, score as r } tune s.r { persist = "temp" } let out = add(a.id, latest(s.r))"#,
        ),
    ] {
        assert!(compile(case).is_err(), "{label} should fail: {case}");
    }
    Ok(())
}

#[test]
fn shared_aliases_merge_by_max_tier() -> Result<()> {
    let c = compile(
        r#"
        let base = [1]
        temp let t_only = inc(base.value)
        store let s_alias = t_only
        let plain = [2]
        disk let d_alias = plain
        let u = [3]
        let v = [3]
        tune u { persist = "temp" }
        tune v { persist = "disk" }
    "#,
    )?;
    assert!(c.names.tables["main.tlane:t_only"].ephemeral);
    assert!(!c.names.tables["main.tlane:s_alias"].ephemeral);
    assert_eq!(node(&c, "t_only").persist, PersistMode::Stored);
    assert_eq!(node(&c, "t_only").hints["persist"], "store");
    assert_eq!(node(&c, "plain").persist, PersistMode::Disk);
    assert_eq!(node(&c, "plain").hints["persist"], "disk");
    assert!(c.names.tables["main.tlane:u"].ephemeral);
    assert!(!c.names.tables["main.tlane:v"].ephemeral);
    assert_eq!(node(&c, "u").persist, PersistMode::Disk);
    assert_eq!(node(&c, "u").hints["persist"], "disk");
    Ok(())
}

#[test]
fn temp_rows_pair_only_with_their_own_row_set() {
    // Regression: both forms passed the check, then every run failed because
    // the reader waited for a stored result that `temp` never has.
    let table = "external base: { id: int } ";
    for ok in [
        "let t = base extend { temp (a, b) = pair(base.id) c = add(t.a, t.b) }",
        "temp let (a, b) = pair(base.id) let c = add(a, base.id)",
        "temp let p = sql`SELECT id FROM ${base} WHERE id > 1` let c = inc(p.id)",
        "let p = sql`SELECT id FROM ${base} WHERE id > 1` let c = add(p.id, base.id)",
    ] {
        compile(&format!("{table}{ok}")).unwrap_or_else(|e| panic!("{ok}: {e}"));
    }
    for bad in [
        "temp let p = sql`SELECT id FROM ${base} WHERE id > 1` let c = add(p.id, base.id)",
        "temp let p = sql`SELECT id FROM ${base} WHERE id > 1` temp let q = inc(p.id) let c = add(q, base.id)",
    ] {
        let error = compile(&format!("{table}{bad}")).unwrap_err().to_string();
        assert!(error.contains("another row set") && error.contains("main.tlane:c"), "{bad}: {error}");
    }
}
