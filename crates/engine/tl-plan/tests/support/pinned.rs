use tl_core::Map;
use tl_graph::Schema;
use tl_plan::Pinned;
use tl_types::{CompletionProof, Coverage, TableHandle};

pub fn pinned(commit: &str, tables: Map<String, (Schema, TableHandle)>) -> Pinned {
    let (schemas, ports): (Map<_, _>, Map<_, _>) =
        tables.into_iter().map(|(name, (schema, root))| ((name.clone(), schema), (name, root))).unzip();
    let proof = CompletionProof {
        dependencies: "source".into(),
        execution: format!("execution-{commit}"),
        coverage: Coverage {
            root: "parents".into(),
            order: "order".into(),
            scopes: 1,
            completed: 1,
            ready: None,
            routes: None,
        },
        available: ports.keys().cloned().collect(),
        ports,
        ..Default::default()
    };
    Pinned { commit: commit.into(), proof, schemas }
}
