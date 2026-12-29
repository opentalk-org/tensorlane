//! Operators with several outputs: where the rows of each parent are on each port.
use tl_core::Map;
use tl_graph::{ComputeShape, OpKind, OpNode, OutputDelivery, PortId};
use tl_types::{PackReceipt, PortOutput, WorkUnit};
use tl_worker::{FrameMode, UnitReport, Worker, read_receipt};

use crate::support::{Fixture, by_row, config, fixture, soon, table, target, value, values, write};
use crate::{op, peer, process, stage};

fn two(name: &str, ports: [&str; 2], shape: ComputeShape, delivery: OutputDelivery) -> OpNode {
    let mut op = op(name);
    let OpKind::Compute { call, shape: own, .. } = &mut op.kind else { unreachable!() };
    (*own, call.output) = (shape, delivery);
    op.outputs = ports.map(|port| (port.to_owned(), value())).into();
    op
}

async fn read(fixture: &Fixture, receipt: &PackReceipt) -> Map<PortId, Vec<i64>> {
    let outputs: Map<_, _> = receipt.union_routes.keys().map(|port| (port.clone(), value())).collect();
    let ports = read_receipt(&fixture.store.storage, receipt, &outputs).await.unwrap();
    ports.into_iter().map(|(port, pages)| (port, values(&pages))).collect()
}

fn offsets(port: &PortOutput) -> Vec<(u64, u64, u64, bool)> {
    let offsets = port.routes.parent_offsets.iter();
    offsets.map(|o| (o.parent_row, o.child_start, o.child_len, o.completed)).collect()
}

pub async fn a_tuple_with_gaps_and_a_selection() {
    let fixture = fixture(config());
    let op = two("pair", ["0", "1"], ComputeShape::Map1To1, OutputDelivery::Single);
    let unit = stage(&fixture, op.clone(), 6, process(op, |_| {})).await;
    let UnitReport { receipt, failures, .. } = soon(fixture.worker.run_unit(unit.clone())).await.unwrap();
    assert_eq!(failures, [(2, "two is odd".into())]);
    assert_eq!(read(&fixture, &receipt).await["0"], [0, 1, 3, 4, 5]);
    assert_eq!(read(&fixture, &receipt).await["1"], [0, 1, 9, 16, 25]);
    assert_eq!(receipt.rows, 10);
    assert!(receipt.extents.is_empty() && receipt.parent_offsets.is_empty());

    let retry = WorkUnit { selected_parents: Some(vec![1, 2, 5]), attempt: 2, ..unit };
    let UnitReport { receipt, failures, .. } = soon(fixture.worker.run_unit(retry)).await.unwrap();
    assert_eq!(failures.len(), 1);
    assert_eq!(read(&fixture, &receipt).await["1"], [1, 25]);
    for port in receipt.union_routes.values() {
        // Every port counts its own rows.
        assert_eq!(offsets(port), [(1, 0, 1, true), (2, 1, 0, false), (5, 1, 1, true)]);
        assert_eq!((port.rows, port.routes.runs.len()), (2, 0));
    }
}

pub async fn a_tuple_expansion_counts_each_port() {
    let fixture = fixture(config());
    let op = two("fan", ["0", "1"], ComputeShape::Expand1ToN, OutputDelivery::Independent);
    let unit = stage(&fixture, op.clone(), 4, process(op, |_| {})).await;
    let receipt = soon(fixture.worker.execute_unit(unit)).await.unwrap();
    let ports = read(&fixture, &receipt).await;
    assert_eq!(
        (ports["0"].as_slice(), ports["1"].as_slice()),
        (&[1, 2, 2, 3, 3, 3][..], &[0, -1, -2, -3][..])
    );
    let [first, second] = ["0", "1"].map(|port| offsets(&receipt.union_routes[port]));
    assert_eq!(first, [(0, 0, 0, true), (1, 0, 1, true), (2, 1, 2, true), (3, 3, 3, true)]);
    assert_eq!(second, [(0, 0, 1, true), (1, 1, 1, true), (2, 2, 1, true), (3, 3, 1, true)]);
}

pub async fn a_union_keeps_the_order_of_its_routes() {
    let fixture = fixture(config());
    let op = two("either", ["A", "B"], ComputeShape::Map1To1, OutputDelivery::Single);
    let root = write(&fixture.store, 0..20).await;
    let process = process(op.clone(), |_| {});
    let mut routes = Vec::new();
    // 9, 10, 11 and 8, 9, 10.
    for first in [9, 8] {
        let (op, root, process) = (op.clone(), root.clone(), process.clone());
        fixture.stages.add("either", move || {
            let mut spec = by_row(op.clone(), 3);
            spec.inputs.insert(target("numbers"), table(&root, first..first + 3));
            spec.operator = Some(tl_worker::Operator::Process(process.clone()));
            spec
        });
        let unit = crate::unit("run", "either", tl_graph::PersistMode::Stored);
        let receipt = soon(fixture.worker.execute_unit(unit)).await.unwrap();
        assert_eq!((receipt.union_routes["A"].rows, receipt.union_routes["B"].rows), (2, 1));
        assert_eq!(read(&fixture, &receipt).await["B"], [10]);
        let parents = |port: &str| offsets(&receipt.union_routes[port]).into_iter().map(|offset| offset.2);
        let shared: Vec<_> = parents("A").zip(parents("B")).map(|(a, b)| a + b).collect();
        assert_eq!(shared, [1, 1, 1], "each parent has one row on one port");
        let runs = |port: &str| {
            let runs = receipt.union_routes[port].routes.runs.iter();
            runs.map(|run| (run.start, run.len)).collect::<Vec<_>>()
        };
        routes.push((runs("A"), runs("B")));
    }
    assert_eq!(routes[0], (vec![(0, 1), (2, 1)], vec![(1, 1)]), "A, B, A");
    assert_eq!(routes[1], (vec![(0, 2)], vec![(2, 1)]), "A, A, B");
}

/// The rows of the second replica come after a gap at the end of the first one.
pub async fn replicas_of_a_union_tell_their_gaps_in_order() {
    let fixture = fixture(config());
    let mut op = two("either", ["A", "B"], ComputeShape::Map1To1, OutputDelivery::Single);
    op.hints.insert("replicas".into(), "2".into());
    let process = process(op.clone(), |config| {
        config.launch.env = peer::env("either");
        config.frames = FrameMode::Inline;
        config.memory_bytes = 128 << 20;
    });
    let unit = stage(&fixture, op, 6, process).await;
    let UnitReport { receipt, failures, .. } = soon(fixture.worker.run_unit(unit)).await.unwrap();
    assert_eq!(failures, [(2, "not two".into())]);
    let ports = read(&fixture, &receipt).await;
    assert_eq!((ports["A"].as_slice(), ports["B"].as_slice()), (&[0, 4][..], &[1, 3, 5][..]));
}
