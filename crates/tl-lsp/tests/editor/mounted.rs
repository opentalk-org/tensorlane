use crate::fixtures::no_sql;
use serde_json::json;
use tl_core::Result;
use tl_graph::OpKind;
use tl_lang::Frontend;
use tl_leaf::{Sources, inspect_in};

#[path = "../../../tl-lang/tests/fixtures/packages.rs"]
mod packages;
#[test]
fn signature_help_uses_the_package_of_the_edited_module() -> Result<()> {
    use packages::*;
    let mut repo = project();
    repo.add("uv.lock", LOCK);
    repo.add("helper.py", "def read(local:int)->str: return str(local)");
    repo.add("@dep/helper.py", "def read(child:int)->int: return child+1");
    let position = json!({"position":{"line":2,"character":14}});
    let help = tl_lsp::editor_request(&repo, CHILD, "textDocument/signatureHelp", &position, None)?;
    assert_eq!(help["signatures"][0]["label"], "read(child: int) → int");
    Ok(())
}
#[path = "../../../tl-lang/tests/fixtures/dependencies.rs"]
mod dependencies;
#[test]
fn mounted_packages_resolve_their_imports_and_editor_signatures_independently() -> Result<()> {
    use dependencies::*;
    let mut repo = fixture();
    let pipeline = "from pkg \"helper\" import read\nlet items=[1,2]\nlet data=read(items)";
    let lock = format!("{LOCK}\n[[package]]\nname='extra'\nversion='1'");
    repo.add(NESTED, pipeline);
    repo.add("@dep/@aux/tl.toml", "[python]\nlockfile='named.lock'");
    repo.add("@dep/@aux/named.lock", lock.as_str());
    repo.add("@dep/@aux/@pkg/helper.pyi", "import extra\ndef read(nested:int)->int: ...");
    repo.add("@dep/@aux/helper.py", "def read(x): return x+1");
    repo.add("@aux/uv.lock", lock.as_str());
    repo.add("@aux/helper.py", "def read(sibling:int)->str: return str(sibling)");
    let initial = Frontend::new(no_sql).compile(&repo)?;
    let id = &initial.names.tables["main.tlane:picked"].row.node;
    let OpKind::Compute { call, .. } = &initial.graph.nodes[id].kind else { panic!("expected a call") };
    assert_eq!(call.file, "@dep/@aux/pkg:helper");
    let params = json!({"position":{"line":2,"character":14}});
    let result = tl_lsp::editor_request(&repo, NESTED, "textDocument/signatureHelp", &params, None)?;
    assert_eq!(result["signatures"][0]["label"], "read(nested: int) → int");
    let key = "@dep/@aux/pkg:helper";
    let before = inspect_in(&Sources::new(&repo)?, key, "read")?.hash;
    repo.add("@aux/helper.py", "def read(sibling:int)->int: return 5");
    assert_eq!(inspect_in(&Sources::new(&repo)?, key, "read")?.hash, before);
    repo.add("@dep/@aux/helper.py", "def read(x): return x+2");
    assert_ne!(inspect_in(&Sources::new(&repo)?, key, "read")?.hash, before);
    repo.add("@dep/@aux/named.lock", LOCK);
    assert!(inspect_in(&Sources::new(&repo)?, key, "read").is_err(), "borrowed a sibling package lock");
    Ok(())
}
