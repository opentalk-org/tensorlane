//! Two inline integers and the map, expansion and reduction used at crate boundaries.
//! Keep the operation hashes stable so planner tests can check pinned catalog identities.
use tl_core::Map;
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputRef, InputSpec, InvocationScope, OpKind, OpNode,
    OutputDelivery, PersistMode, Projection, Runtime, TypeSpec, lineage,
};

pub const SOURCE: &str = "b55fdd0475dba529025887ac6a26473641f2c0de8eb611278b05ade927c6e317";
pub const MAP: &str = "3fdc77d6812b6ba640f307ebb14aae92ddac4a94d9325d15ac6ce24cc39fb3b9";
const EXPAND: &str = "8f95d3c32c58c56a3ce7518ba5267a7f9a0614e5d9f2fb1fdf5ac50af65dd206";
const TOTAL: &str = "bb7018c627a464ec210ae845c819cc11d9355d236ef67e4a9062c9c6fb09f153";

pub fn input() -> OpNode {
    OpNode {
        id: lineage(SOURCE, &Map::new()),
        kind: OpKind::Input(InputSpec::Inline(vec![vec!["2".into()], vec!["4".into()]].into())),
        op_hash: SOURCE.into(),
        inputs: Map::new(),
        outputs: Map::from([(String::new(), vec![Field::new("value", TypeSpec::Int)])]),
        persist: PersistMode::Stored,
        actors: vec![],
        hints: Map::new(),
    }
}

pub fn compute(shape: ComputeShape) -> OpNode {
    let (symbol, hash, output) = match shape {
        ComputeShape::Map1To1 => ("twice", MAP, OutputDelivery::Single),
        ComputeShape::Expand1ToN => ("expand", EXPAND, OutputDelivery::Iterator),
        ComputeShape::Reduce => ("total", TOTAL, OutputDelivery::Single),
        _ => panic!("unexpected integer operation"),
    };
    let (domain, scope, delivery) = if shape == ComputeShape::Reduce {
        ("group:0", InvocationScope::Global, Delivery::Iterator)
    } else {
        ("row", InvocationScope::Row, Delivery::Row)
    };
    let source = input();
    // The map's physical hint affects admission but preserves lineage.
    let mut hints = Map::new();
    if shape == ComputeShape::Map1To1 {
        hints.insert("concurrency".into(), "8".into());
    }
    let row = InputRef { node: source.id.clone(), ..Default::default() };
    let inputs = Map::from([("pos:0".into(), row.at(0)), (domain.into(), row)]);
    let arg = Arg::Input { value: Projection::Slot("pos:0".into()), domain: domain.into(), delivery };
    let call = CallSpec {
        file: "ops.py".into(),
        symbol: symbol.into(),
        scope,
        output,
        args: Map::from([("pos:0".into(), arg)]),
        ..Default::default()
    };
    OpNode {
        id: lineage(hash, &inputs),
        kind: OpKind::Compute { shape, runtime: Runtime::Python, call: Box::new(call) },
        op_hash: hash.into(),
        inputs,
        hints,
        ..source
    }
}
