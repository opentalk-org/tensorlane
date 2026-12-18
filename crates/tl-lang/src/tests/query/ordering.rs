use super::{Result, bind, spec};

#[test]
fn sort_alias_can_shadow_an_unrelated_input() -> Result<()> {
    for suffix in ["", " DESC", " + 0"] {
        let view = |alias: &str, key: &str| {
            bind(&format!("SELECT t.a AS {alias} FROM ${{tab}} t ORDER BY {key}{suffix} LIMIT 1"))
        };
        let shadow = view("b", "b")?;
        let renamed = view("other", "other")?;
        let qualified = view("other", "t.b")?;
        assert_ne!(shadow.id, qualified.id, "different sort keys merged for {suffix:?}");
        assert_eq!(shadow.id, renamed.id);
        assert_eq!(spec(&shadow).columns[0], ["a"]);
        assert_eq!(spec(&qualified).columns[0], ["a", "b"]);
    }
    Ok(())
}

#[test]
fn sort_alias_resolution_is_local_to_the_query_and_clause() -> Result<()> {
    let source = bind("SELECT t.a AS b FROM ${tab} t WHERE b IS NULL ORDER BY t.a")?;
    let renamed = bind("SELECT t.a AS x FROM ${tab} t WHERE b IS NULL ORDER BY t.a")?;
    assert_eq!(source.id, renamed.id);
    assert_eq!(spec(&source).columns[0], ["a", "b"]);
    let inner = bind("SELECT t.a AS b FROM ${tab} t ORDER BY (SELECT max(b) FROM ${other})")?;
    assert_eq!(spec(&inner).columns[0], ["a"]);
    assert_eq!(spec(&inner).columns[1], ["b"]);
    let qualified = bind("SELECT t.a AS b FROM ${tab} t ORDER BY t.b")?;
    assert_eq!(spec(&qualified).columns[0], ["a", "b"]);
    Ok(())
}

#[test]
fn sort_alias_does_not_visit_an_unrelated_computed_column() -> Result<()> {
    let query =
        |key: &str| crate::query::dependencies(&format!("SELECT t.a AS b FROM ${{tab}} t ORDER BY {key}"));
    let direct = query("b + 0")?;
    assert!(direct.needs("tab", "a"));
    assert!(!direct.needs("tab", "b"), "alias pulled in unrelated computed column");
    assert!(query("t.b")?.needs("tab", "b"));
    assert!(query("(SELECT max(b) FROM ${other})")?.needs("other", "b"));
    Ok(())
}

#[test]
fn simple_projections_preserve_input_occurrences() {
    for sql in
        ["SELECT t.a AS n FROM ${tab} t", "SELECT * FROM ${tab}", "SELECT (a + 3) * a AS n FROM ${tab}"]
    {
        let view = bind(sql).unwrap();
        assert!(spec(&view).aligned);
        assert!(!spec(&view).mask);
    }
    for suffix in ["WHERE a>0", "ORDER BY a", "LIMIT 1", "GROUP BY a"] {
        let view = bind(&format!("SELECT a FROM ${{tab}} {suffix}")).unwrap();
        assert!(!spec(&view).aligned);
    }
}

#[test]
fn computed_filters_preserve_membership_but_require_expression_evaluation() {
    let view = bind("SELECT a*3 AS y FROM ${tab} WHERE a>0").unwrap();
    assert!(spec(&view).computed_filter && spec(&view).filtered());
    assert!(!spec(&view).mask && !spec(&view).aligned);
    for suffix in ["ORDER BY a", "LIMIT 1", "GROUP BY a"] {
        let view = bind(&format!("SELECT a*3 AS y FROM ${{tab}} WHERE a>0 {suffix}")).unwrap();
        assert!(!spec(&view).filtered());
    }
}
