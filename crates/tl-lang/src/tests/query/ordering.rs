use super::{Map, Result, bind, bindings_only, lower, port, spec};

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

#[test]
fn positional_table_aliases_follow_the_same_slots_as_named_columns() -> Result<()> {
    let source = bind("SELECT src.b, src.a FROM ${tab} AS src")?;
    let renamed = bind("SELECT data.y, data.x FROM ${tab} AS data(x,y)")?;
    assert_eq!(source.id, renamed.id);
    assert_eq!(spec(&renamed).columns[0], ["b", "a"]);
    assert!(spec(&renamed).query.ends_with("AS data (y, x)"));
    let pruned = bind("SELECT data.y FROM ${tab} AS data(x,y)")?;
    assert_eq!(spec(&pruned).columns[0], ["b"]);
    assert!(spec(&pruned).query.ends_with("AS data (y)"));
    let count = bind("SELECT COUNT(*) AS n FROM ${tab} AS data(x,y)")?;
    assert!(spec(&count).columns[0].is_empty());
    assert!(spec(&count).query.ends_with("AS data"));
    assert!(bind("SELECT data.x FROM ${tab} AS data(x)").is_err());
    Ok(())
}

#[test]
fn wildcard_slot_order_precedes_ordinary_and_using_references() -> Result<()> {
    for projection in ["*", "data.*"] {
        let view = bind(&format!("SELECT data.b AS first_value, {projection} FROM ${{tab}} data"))?;
        assert_eq!(spec(&view).columns[0], ["a", "b"]);
    }
    let join = bind("SELECT data.* FROM ${tab} data LEFT JOIN ${other} rhs USING(b)")?;
    assert_eq!(spec(&join).columns[0], ["a", "b"]);
    assert_eq!(spec(&join).columns[1], ["b"]);
    Ok(())
}

#[test]
fn an_outer_column_goes_before_an_alias_of_the_subquery() -> Result<()> {
    // Regression: `b` read the alias, so views of different outer columns had
    // one identity and the second one kept the rows of the first.
    let tables = Map::from([("tab".to_owned(), port("t", "a b c")), ("other".to_owned(), port("o", "a"))]);
    let view = |alias: &str, outer: &str| {
        let inner = format!("SELECT o.a AS {alias} FROM ${{other}} o WHERE o.a={outer}");
        let query = format!("SELECT t.a FROM ${{tab}} t WHERE EXISTS ({inner})");
        lower(&query, &tables, &Map::new(), &bindings_only)
    };
    let (bare, qualified, other) = (view("b", "b")?, view("b", "t.b")?, view("c", "c")?);
    assert_eq!(bare.id, qualified.id);
    assert_ne!(bare.id, other.id);
    assert_eq!(spec(&bare).columns[0], ["a", "b"]);
    assert_eq!(spec(&other).columns[0], ["a", "c"]);
    Ok(())
}

#[test]
fn a_merged_join_key_is_a_column_of_neither_side() -> Result<()> {
    // Regression: `a` and `t.a` had one identity, although `t.a` is NULL for
    // the rows that only the right side has.
    for (join, same) in [("JOIN", true), ("LEFT JOIN", true), ("RIGHT JOIN", false), ("FULL JOIN", false)] {
        for shape in ["SELECT KEY FROM", "SELECT 1 FROM", "SELECT max(t.b) FROM"] {
            let view = |key: &str| {
                let select = shape.replace("KEY", key);
                let tail = if select.contains("max") { "GROUP BY" } else { "WHERE 0 <" };
                bind(&format!("{select} ${{tab}} t {join} ${{other}} o USING (a) {tail} {key}"))
            };
            assert_eq!(view("a")?.id == view("t.a")?.id, same, "{shape} {join}");
        }
    }
    Ok(())
}
