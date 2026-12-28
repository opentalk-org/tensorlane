use tl_catalog::{Completion, Pinned, TableRoot};
use tl_core::Map;
use tl_graph::Schema;
use tl_work::Coverage;

pub fn pinned(commit: &str, tables: Map<String, (Schema, TableRoot)>) -> Pinned {
    let (schemas, ports): (Map<_, _>, Map<_, _>) =
        tables.into_iter().map(|(name, (schema, root))| ((name.clone(), schema), (name, root))).unzip();
    let proof = Completion {
        dependencies: "source".into(),
        execution: format!("execution-{commit}"),
        generation: 1,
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
