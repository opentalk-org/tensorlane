//! A virtual workspace manifest owns no source files. A Rust file beside it
//! stays a standalone operation whose generated `types.rs` is its sibling.
use super::{Frontend, InMemoryVfs, Result, no_sql};
use tl_core::Set;

const PIPELINE: &str = r#"type Chunk { section_id: str, body: str }
from "sections.rs" import split, measure
let notes = ["a:x|b:yy"]
let chunks = split(notes.value)
let sizes = measure(chunks.body)
"#;

const SECTIONS: &str = r#"mod types;
mod helper;
use types::Chunk;
pub fn split(text: String) -> Vec<Chunk> {
    text.split('|')
        .map(|part| {
            let (id, body) = part.split_once(':').expect("section");
            Chunk { section_id: id.into(), body: body.into() }
        })
        .collect()
}
pub fn measure(body: String) -> i64 { helper::size(&body) }
"#;

fn standalone(manifest: Option<&str>) -> Result<InMemoryVfs> {
    let mut repo = InMemoryVfs::default();
    repo.add("pipeline.tlane", PIPELINE);
    repo.add("sections.rs", SECTIONS);
    repo.add("helper.rs", "pub fn size(body: &str) -> i64 { body.len() as i64 }");
    if let Some(manifest) = manifest {
        repo.add("Cargo.toml", manifest);
        repo.add("member/Cargo.toml", "[package]\nname='member'\nversion='1.0.0'\nedition='2024'");
        repo.add("member/src/lib.rs", "pub fn other(x:i64)->i64 { x }");
    }
    for (path, text) in tl_lang::generate(&repo)? {
        repo.add(&path, text);
    }
    Ok(repo)
}

#[test]
fn standalone_rust_beside_a_virtual_workspace_keeps_its_generated_types() -> Result<()> {
    let baseline = standalone(None)?;
    let virtual_root = standalone(Some("[workspace]\nresolver='3'\nmembers=['member']\n"))?;
    let symbols = Set::from(["split".to_owned(), "measure".to_owned()]);
    for repo in [&baseline, &virtual_root] {
        assert!(repo.0.contains_key("types.rs"), "codegen wrote the root types module");
        let report = Frontend::new(no_sql).check(repo)?;
        assert!(report.diagnostics.is_empty(), "{:?}", report.diagnostics);
        tl_leaf::rust_worker(repo, "sections.rs", &symbols)?;
    }
    // A manifest with a package still owns the files below it, and a file
    // that is not its library target cannot be an operation crate.
    let mut owned = standalone(None)?;
    owned.add("Cargo.toml", "[package]\nname='root'\nversion='1.0.0'\nedition='2024'");
    assert!(tl_leaf::rust_worker(&owned, "sections.rs", &symbols).is_err(), "package-owned non-target");
    Ok(())
}
