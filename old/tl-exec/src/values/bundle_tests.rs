//! Expansion bundles through `Reuse::run`: a hit replays every port, frame
//! order and child count (zero included) exactly as a fresh call emits them.
use super::{
    Reuse,
    tests::{Index, ready},
};
use crate::{CheckedOutput, Emission, Invocation, Output, WorkerCall};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use std::sync::Arc;
use tl_core::{Error, Map, Result, runtime};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputOrder, InputRef, InvocationScope, LineageId, OpKind,
    OpNode, OutputDelivery, PersistMode, Projection, Runtime, TypeSpec,
};
use tl_work::{BucketKey, CheckpointRef, ValueMode, ValueMode::Force, ValuePolicy};

/// One emitted frame as the sink sees it: absolute parent, port and values.
type Seen = (u64, Option<String>, Vec<i64>);

/// The worker's frames for one argument. 0 has explicit empty legs on both
/// ports; 2 and above interleave ports as A,B,A; 1000 exceeds the bundle cap.
fn frames(n: i64) -> Vec<(&'static str, Vec<i64>)> {
    match n {
        0 => vec![("0", vec![]), ("1", vec![])],
        1 => vec![("0", vec![1]), ("1", vec![100])],
        1000 => vec![("0", (0..200_000).collect()), ("1", vec![7])],
        n => vec![("0", vec![n]), ("1", vec![n * 100]), ("0", vec![n + 1])],
    }
}

fn expected(args: &[i64]) -> Vec<Seen> {
    let rows = args.iter().enumerate();
    rows.flat_map(|(row, &n)| frames(n).into_iter().map(move |(p, v)| (row as u64, Some(p.into()), v)))
        .collect()
}

/// Fails on 99 after emitting part of that parent.
#[derive(Default)]
struct Expand {
    calls: Vec<i64>,
    log: Map<BucketKey, CheckpointRef>,
}
impl WorkerCall for Expand {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        let args = inv.batches()["pos:0"].column(0).as_any().downcast_ref::<Int64Array>().unwrap().clone();
        for (parent, n) in args.values().iter().copied().enumerate() {
            let legs = if n == 99 { vec![("0", vec![9])] } else { frames(n) };
            self.calls.push(n);
            for (port, values) in legs {
                let schema = Arc::new(arrow_schema::Schema::new(crate::worker_fields(&inv.outputs()[port])?));
                let column: ArrayRef = Arc::new(Int64Array::from(values));
                let batch = RecordBatch::try_new(schema, vec![column]).map_err(runtime)?;
                let item =
                    Emission { group: None, parent: Some(parent as u64), port: Some(port.into()), batch };
                out.emit(item).await?;
            }
            if n == 99 {
                return Err(Error::Call("partial parent".into()));
            }
        }
        Ok(())
    }
    fn cancelled(&self) -> bool {
        false
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef> {
        &self.log
    }
}

#[derive(Default)]
struct Frames(Vec<Seen>, u64);
impl Output for Frames {
    fn reused(&mut self, rows: u64) {
        self.1 += rows;
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        let values = item.batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        self.0.push((item.parent.unwrap(), item.port, values.values().to_vec()));
        Ok(())
    }
}

pub(super) fn expansion() -> OpNode {
    let src = LineageId("src".into());
    let arg = Arg::Input {
        domain: "row".into(),
        delivery: Delivery::Batch,
        value: Projection::Slot("pos:0".into()),
    };
    let call = CallSpec {
        file: "f.py".into(),
        symbol: "expand".into(),
        constructor: Map::new(),
        scope: InvocationScope::Row,
        output: OutputDelivery::Independent,
        order: InputOrder::Input,
        args: Map::from([("pos:0".into(), arg)]),
        key: vec![],
    };
    let port = |name: &str| vec![Field { name: name.into(), ty: TypeSpec::Int, key: false }];
    OpNode {
        id: LineageId("expand".into()),
        inputs: Map::from([
            ("row".into(), InputRef { node: src.clone(), port: None, column: None }),
            ("pos:0".into(), InputRef { node: src, port: None, column: Some(0) }),
        ]),
        outputs: Map::from([("0".into(), port("a")), ("1".into(), port("b"))]),
        actors: vec![],
        persist: PersistMode::Stored,
        op_hash: "expand-v1".into(),
        hints: Map::from([("batch".into(), "32".into())]),
        kind: OpKind::Compute {
            runtime: Runtime::Python,
            shape: ComputeShape::Expand1ToN,
            call: Box::new(call),
        },
    }
}

/// One page through a fresh job: (worker calls, frames seen by the sink).
fn run(index: &Index, args: &[i64]) -> Result<(Vec<i64>, Vec<Seen>)> {
    run_with(index, args, Force).map(|(calls, seen, _)| (calls, seen))
}

/// Also returns the reused output rows the sink was told about.
fn run_with(index: &Index, args: &[i64], mode: ValueMode) -> Result<(Vec<i64>, Vec<Seen>, u64)> {
    let op = expansion();
    assert!(op.value_dedup_eligible(), "an input-ordered row expansion is eligible");
    let binding = crate::invocation::Binding::new(&op)?;
    let mut reuse = Reuse::new(ValuePolicy { probe: mode, fill: mode }, &op, "expand-exec")?;
    reuse.flights = None;
    let options = RecordBatchOptions::new().with_row_count(Some(args.len()));
    let row =
        RecordBatch::try_new_with_options(Arc::new(arrow_schema::Schema::empty()), vec![], &options).unwrap();
    let column: ArrayRef = Arc::new(Int64Array::from(args.to_vec()));
    let batch = RecordBatch::try_from_iter([("pos:0", column)]).unwrap();
    let page = Map::from([("row".into(), row), ("pos:0".into(), batch)]);
    let (mut worker, mut sink) = (Expand::default(), Frames::default());
    ready(reuse.run(&binding, page, &mut worker, &mut sink, index, 0))?;
    Ok((worker.calls, sink.0, sink.1))
}

#[test]
fn bundle_hits_replay_every_port_and_zero_child_parents() -> Result<()> {
    let index = Index::default();
    let args = [2, 0, 1, 2, 0];
    let (calls, seen) = run(&index, &args)?;
    assert_eq!(calls, [2, 0, 1], "an in-page alias replays its first occurrence");
    assert_eq!(seen, expected(&args));
    let (calls, seen) = run(&index, &args)?;
    assert!(calls.is_empty(), "every parent is a bundle hit");
    assert_eq!(seen, expected(&args));
    let mixed = [3, 0, 2, 3];
    let (calls, seen) = run(&index, &mixed)?;
    assert_eq!(calls, [3], "only the new parent is called");
    assert_eq!(seen, expected(&mixed), "fresh frames splice between hits in input order");
    Ok(())
}

#[test]
fn oversized_bundles_are_recomputed_and_aliases_spill() -> Result<()> {
    let index = Index::default();
    let args = [1000, 4, 1000];
    let (calls, seen) = run(&index, &args)?;
    assert_eq!(calls, [1000, 4]);
    assert_eq!(seen, expected(&args), "the alias of an oversized parent replays from the spool");
    let (calls, _) = run(&index, &args)?;
    assert_eq!(calls, [1000], "only the bundle within the cap was indexed");
    Ok(())
}

#[test]
fn a_failed_call_records_no_bundle() -> Result<()> {
    let index = Index::default();
    assert!(matches!(run(&index, &[5, 99]), Err(Error::Call(_))));
    assert!(index.0.lock().unwrap().is_empty(), "neither the complete nor the partial parent");
    let (calls, seen) = run(&index, &[5])?;
    assert_eq!((calls, seen), (vec![5], expected(&[5])));
    Ok(())
}

#[test]
fn reuse_reports_replayed_child_rows() -> Result<()> {
    let index = Index::default();
    // Zero-child parents reuse no rows: the sink must never see more
    // restored rows than it received.
    assert_eq!(run_with(&index, &[0, 0, 0], Force)?.2, 0);
    let (calls, seen, reused) = run_with(&index, &[2, 1, 2], Force)?;
    assert_eq!((calls, seen), (vec![2, 1], expected(&[2, 1, 2])));
    assert_eq!(reused, 3, "the alias replays three children");
    let (calls, _, reused) = run_with(&index, &[2, 0, 1], Force)?;
    assert_eq!((calls, reused), (vec![], 5), "hits replay 3 + 0 + 2 children");
    Ok(())
}

#[test]
fn automatic_reuse_waits_for_a_measured_cost() -> Result<()> {
    // Unmeasured calls skip probes (docs/runtime.md: on uncertainty skip
    // probes): every parent runs as without reuse. Filling costs no request,
    // so it continues until a measurement shows the call is cheap; a later
    // run that measures the call as expensive then finds these values.
    let index = Index::default();
    let (calls, seen, reused) = run_with(&index, &[2, 2, 0], ValueMode::Auto)?;
    assert_eq!((calls, seen, reused), (vec![2, 2, 0], expected(&[2, 2, 0]), 0));
    assert!(!index.0.lock().unwrap().is_empty(), "filled for a later measured run");
    let (calls, _, reused) = run_with(&index, &[2, 0], ValueMode::Auto)?;
    assert_eq!((calls, reused), (vec![2, 0], 0), "still unmeasured: no probe");
    Ok(())
}
