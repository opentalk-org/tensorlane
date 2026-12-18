//! Two inline integers and the map, expansion and reduction used at crate boundaries.
//! Keep the operation hashes stable so planner tests can check pinned catalog identities.
use tl_core::Map;
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputRef, InputSpec, InvocationScope, OpKind, OpNode,
    OutputDelivery, PersistMode, Projection, Runtime, TypeSpec, lineage,
};

pub const SOURCE: &str = "b55fdd0475dba529025887ac6a26473641f2c0de8eb611278b05ade927c6e317";
pub const MAP: &str = "ab5bd05aebd10b0b4d13b75e8626fe3c4be750c01c878780760ba8a1279d4f1b";
const EXPAND: &str = "2f584edf376baaad1d74e435119a2610d16b27a5d03cfc78791639640c0212c9";
const TOTAL: &str = "d035eddf5cdcf9ec9c8c3b03a7cef8856017c72186dcc9ec6e2ba26e8def24cc";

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
