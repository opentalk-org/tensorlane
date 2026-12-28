//! Cross-project search indexes the names a captured commit declares.
use super::*;
use tl_coord::{DeclarationKind, archived_declarations};
use tl_repo::{Capture, GitRepository, Repository, RunHistory};

const FLOW: &str = r#"
from "ops.py" import identity
external rows: { value: str, label: str }

let result = identity(rows.value)
"#;

#[test]
fn a_captured_commit_declares_its_tables_columns_and_operations() -> Result<()> {
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    write_path(&dir.join("flow.tlane"), FLOW);
    std::fs::write(dir.join("ops.py"), "import os\n\ndef identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    let source = repo.working_tree(&Map::new())?;
    let capture = Capture { run: "indexed".into(), message: String::new(), deps_overridden: false };
    let git = repo.capture(&source, capture)?;
    // A later checkout edit does not change what the captured commit declares.
    write_path(&dir.join("flow.tlane"), FLOW.replace("result", "renamed"));

    let declared = archived_declarations(&dir, &git.git_sha)?;
    let rows = declared.iter().find(|d| d.name == "flow.tlane:rows").expect("rows is declared");
    assert_eq!(rows.kind, DeclarationKind::Table);
    assert_eq!(rows.columns, ["value", "label"]);
    assert_eq!((rows.path.as_str(), rows.line), ("flow.tlane", Some(2)));
    let result = declared.iter().find(|d| d.name == "flow.tlane:result").expect("result is declared");
    assert_eq!(result.line, Some(4));
    assert!(declared.iter().all(|d| !d.name.contains("renamed")));
    let op = declared
        .iter()
        .find(|d| d.kind == DeclarationKind::Op && d.name == "ops.py:identity")
        .expect("the Python operation is declared");
    assert_eq!((op.path.as_str(), op.line), ("ops.py", Some(2)));

    assert!(archived_declarations(&dir, &"0".repeat(40)).is_err(), "an unknown revision fails");
    Ok(())
}
