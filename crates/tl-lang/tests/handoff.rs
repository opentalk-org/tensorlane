//! Graph producer. The planner consumes the exact same values independently.
use tl_core::Result;
use tl_source::InMemoryVfs;

#[test]
fn compiler_matches_shared_graphs() -> Result<()> {
    for case in ["simple", "branching", "feedback_loop"] {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../contracts/graph");
        let text = |file: &str| std::fs::read_to_string(path.join(file)).unwrap();
        let mut repo = InMemoryVfs::default();
        repo.add("ops.py", text("ops.py"));
        repo.add("main.tlane", text(&format!("{case}.tlane")));
        let (graph, names) = tl_lang::compile(&repo)?;
        assert!(!names.tables.is_empty());
        let expected: serde_json::Value = serde_json::from_str(&text(&format!("{case}.json"))).unwrap();
        assert_eq!(serde_json::to_value(graph).unwrap(), expected, "{case}");
    }
    Ok(())
}
