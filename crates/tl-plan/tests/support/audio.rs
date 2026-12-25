use super::support::Base;
use tl_catalog::{Completion, ProbeResult, TableRoot};
use tl_core::{Map, Result, Set};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputRef, InputSpec, NodeId, OpKind, OpNode, PersistMode,
    Projection, Runtime, TargetPort, TypeSpec,
};
use tl_plan::{ExecutionPlan, PlanRequest, derive_keys, finalize_plan};
use tl_work::Coverage;
pub fn root(content: &str, columns: &[&str]) -> TableRoot {
    TableRoot {
        shape: Default::default(),
        content: content.into(),
        row_ids: None,
        domain: "ordered-clips".into(),
        columns: columns.iter().map(|s| s.to_string()).collect(),
        rows: 50000,
        blocks: 500,
    }
}
pub fn proof(dependencies: &str, result: TableRoot) -> Completion {
    Completion {
        dependencies: dependencies.into(),
        execution: format!("sealed-{dependencies}"),
        generation: 1,
        checked_epoch: 0,
        coverage: Coverage {
            root: "coverage".into(),
            scopes: result.rows,
            completed: result.rows,
            order: "order".into(),
            ready: None,
            routes: None,
        },
        overrides: false,
        ports: Map::from([(String::new(), result)]),
        available: Set::from([String::new()]),
    }
}
pub fn op(name: &str, kind: OpKind) -> OpNode {
    OpNode {
        id: NodeId::default(),
        kind,
        op_hash: name.into(),
        inputs: Map::new(),
        actors: vec![],
        hints: Map::new(),
        persist: PersistMode::Stored,
        outputs: Map::from([(String::new(), vec![Field::new("value", TypeSpec::Str)])]),
    }
}
pub fn map(req: &mut PlanRequest, parent: &NodeId, name: &str) -> NodeId {
    let mut call = CallSpec::default();
    call.args.insert(
        "pos:0".into(),
        Arg::Input { domain: "row".into(), value: Projection::Slot("pos:0".into()), delivery: Delivery::Row },
    );
    let mut node = op(
        name,
        OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, call: Box::new(call) },
    );
    let input = InputRef { node: parent.clone(), ..Default::default() };
    node.inputs.insert("pos:0".into(), input.at(0));
    node.inputs.insert("row".into(), input);
    let id = req.graph.insert(node).unwrap();
    req.targets = vec![TargetPort { node: id.clone(), port: None }];
    id
}
pub fn clips() -> (PlanRequest, NodeId, NodeId) {
    let mut req = PlanRequest::default();
    let mut source = op("clips", OpKind::Input(InputSpec::Editable));
    source.outputs.get_mut("").unwrap().push(Field::new("label", TypeSpec::Str));
    let input = req.graph.insert(source).unwrap();
    let id = map(&mut req, &input, "transcribe");
    (req, input, id)
}
pub fn source(id: &NodeId, content: &str, audio: &str, label: &str) -> ProbeResult {
    let table = root(content, &[audio, label]);
    ProbeResult {
        sources: Map::from([(id.clone(), table.clone())]),
        certificates: Map::from([(id.clone(), proof(content, table))]),
        ..Default::default()
    }
}
pub fn plan(req: &PlanRequest, base: &Base, mut facts: ProbeResult) -> Result<ExecutionPlan> {
    let (keys, spec) = derive_keys(req, &base.into())?;
    facts.binding = spec.binding;
    finalize_plan(keys, &facts, &Map::new(), &Default::default())
}
