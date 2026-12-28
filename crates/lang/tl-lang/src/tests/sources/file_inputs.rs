use super::{Frontend, InMemoryVfs, Result, no_sql};
use tl_graph::{Compilation, InputSpec, OpKind};

fn project(caller: &str, dependency: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    let manifest = "[deps.inputs]\ngit='https://github.com/example/inputs'\nrev='v1'\n";
    repo.add("tl.toml", manifest);
    repo.add("tl.lock", format!("{manifest}sha='0123456789abcdef0123456789abcdef01234567'"));
    repo.add("graphs/main.tlane", format!("import \"@inputs/recipes/data.tlane\" as d\n{caller}"));
    repo.add("@inputs/recipes/data.tlane", dependency);
    repo
}

fn uri<'a>(compilation: &'a Compilation, name: &str) -> &'a str {
    let row = &compilation.names.tables[&format!("graphs/main.tlane:{name}")].row;
    let OpKind::Input(InputSpec::External { uri, .. }) = &compilation.graph.nodes[&row.node].kind else {
        panic!("expected an external file at {name}");
    };
    uri
}

#[test]
fn identical_relative_files_in_distinct_repositories_keep_separate_identities() -> Result<()> {
    for format in ["jsonl", "parquet"] {
        let rows = format!(r#"let rows:int={format}("data/rows.{format}")"#);
        let repo = project(&format!("{rows} let imported=d.rows"), &rows);
        let compilation = Frontend::new(no_sql).compile(&repo)?;
        assert_eq!(uri(&compilation, "rows"), format!("data/rows.{format}"));
        assert_eq!(uri(&compilation, "imported"), format!("@inputs/data/rows.{format}"));
        let tables = &compilation.names.tables;
        assert_ne!(tables["graphs/main.tlane:imported"].row, tables["graphs/main.tlane:rows"].row);
        assert_eq!(tables["graphs/main.tlane:imported"].row, tables["@inputs/recipes/data.tlane:rows"].row);
    }
    Ok(())
}

#[test]
fn file_calls_use_the_defining_repository_across_macro_expansion() -> Result<()> {
    let repo = project(
        r#"let imported:int=d.read("data/rows.jsonl")
           let passed=d.forward(parquet("data/rows.parquet"))"#,
        "fn read(path) { return jsonl(path) } fn forward(rows) { return rows }",
    );
    let compilation = Frontend::new(no_sql).compile(&repo)?;
    assert_eq!(uri(&compilation, "passed"), "data/rows.parquet");
    assert_eq!(uri(&compilation, "imported"), "@inputs/data/rows.jsonl");
    Ok(())
}

#[test]
fn file_paths_cannot_escape_or_select_another_mount() {
    let mut accepted = Vec::new();
    for path in ["../rows", "data/../../rows", ".git/config", "@inputs/rows", "@other/rows", r"data\rows"] {
        let source = format!("let rows:int=jsonl({path:?})");
        for repo in [project(&source, ""), project("let imported=d.rows", &source)] {
            if Frontend::new(no_sql).compile(&repo).is_ok() {
                accepted.push(path);
            }
        }
    }
    assert!(accepted.is_empty(), "accepted {accepted:?}");
}

#[test]
fn external_locations_reach_the_version_owner_unchanged() -> Result<()> {
    for location in [
        "s3://bucket/images.parquet",
        "https://example.test/rows?v=1",
        "file:///data/rows",
        "/data/rows",
        r"C:\data\rows",
    ] {
        let source = format!(r#"let rows:int=parquet({location:?})"#);
        let repo = project("let imported=d.rows", &source);
        let compilation = Frontend::new(no_sql).compile(&repo)?;
        assert_eq!(uri(&compilation, "imported"), location);
    }
    Ok(())
}
