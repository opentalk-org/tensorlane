//! Group two independently ordered projections by user, including one-sided keys.
use tl_core::Map;
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, DesiredGraph, Field, InputRef, InputSpec, InvocationScope, NodeId,
    OpKind, OpNode, PersistMode, Projection, Runtime, TypeSpec,
};

pub fn cogroup(ports: &[&str]) -> (DesiredGraph, NodeId) {
    let mut graph = DesiredGraph::default();
    let schema = vec![Field::new("user", TypeSpec::Str), Field::new("value", TypeSpec::Int)];
    let mut inputs = Map::new();
    let mut call = CallSpec {
        file: "ops.py".into(),
        symbol: "reconcile".into(),
        scope: InvocationScope::Keyed { keys: 1 },
        ..Default::default()
    };
    let domains =
        [("orders", Delivery::List, vec!["A", "A", "B"]), ("payments", Delivery::Iterator, vec!["A", "C"])];
    for (i, (name, delivery, users)) in domains.into_iter().enumerate() {
        let rows = users.into_iter().map(|u| vec![format!(r#""{u}""#), "1".into()]).collect::<Vec<_>>();
        let node = graph
            .insert(OpNode {
                id: Default::default(),
                kind: OpKind::Input(InputSpec::Inline(rows.into())),
                op_hash: name.into(),
                inputs: Map::new(),
                outputs: Map::from([(String::new(), schema.clone())]),
                persist: PersistMode::Stored,
                actors: vec![],
                hints: Map::new(),
            })
            .unwrap();
        let row = InputRef { node, ..Default::default() };
        let domain = format!("group:{i}");
        let slot = format!("pos:{i}");
        inputs.insert(slot.clone(), row.at(1));
        inputs.insert(CallSpec::group_slot(&domain, 0), row.at(0));
        inputs.insert(domain.clone(), row);
        call.args.insert(slot.clone(), Arg::Input { value: Projection::Slot(slot), domain, delivery });
    }
    let id = graph
        .insert(OpNode {
            id: Default::default(),
            kind: OpKind::Compute {
                shape: ComputeShape::Reduce,
                runtime: Runtime::Python,
                call: Box::new(call),
            },
            op_hash: format!("reconcile:{}", ports.join(",")),
            inputs,
            outputs: ports.iter().map(|p| (p.to_string(), schema.clone())).collect(),
            persist: PersistMode::Stored,
            actors: vec![],
            hints: Map::new(),
        })
        .unwrap();
    (graph, id)
}
