//! A SQL filter names the input row of each row that it keeps.
#[path = "support/job.rs"]
mod job;
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::Schema as ArrowSchema;
use futures_util::stream::{self, BoxStream};
use job::Job;
use std::{
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use tl_core::{Map, Result};
use tl_exec::{AssignedUnit, Destination, Emission, Output, PortReceipt, Read, Streams, UnitRef, relational};
use tl_graph::{Field, InputRef, LineageId, OpKind, OpNode, PersistMode, Schema, SqlSpec, TypeSpec};
use tl_types::WorkKind;

type Frames = BoxStream<'static, Result<RecordBatch>>;

struct Input;
impl Streams for Input {
    type Input = Frames;
    fn clock(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn delivery_order(&self, _: &UnitRef, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: Read<'_>) -> Result<Frames> {
        let Read::Unit { slot, .. } = read else { panic!() };
        let page = if slot == "$in0" {
            let options = RecordBatchOptions::new().with_row_count(Some(3));
            RecordBatch::try_new_with_options(Arc::new(ArrowSchema::empty()), vec![], &options).unwrap()
        } else {
            RecordBatch::try_from_iter([(slot.as_str(), ints(vec![Some(1), Some(8), Some(9)]))]).unwrap()
        };
        Ok(Box::pin(stream::iter([Ok(page)])))
    }
    async fn literal(&self, _: Destination) -> Result<PortReceipt> {
        panic!("a query is not a literal")
    }
}

#[derive(Default)]
struct Sink(usize);
impl Output for Sink {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.0 += item.batch.num_rows();
        Ok(())
    }
}

fn ints(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

/// The host answers `WHERE x > 7` with this ordinal column.
fn filter(ordinals: Option<ArrayRef>) -> Result<u64> {
    let spec = SqlSpec {
        query: "SELECT x FROM $in0 WHERE x > 7".into(),
        incremental: true,
        volatile: false,
        mask: true,
        computed_filter: false,
        aligned: false,
        columns: vec![vec!["x".into()]],
        system_inputs: Default::default(),
        provenance: Map::new(),
    };
    let row = InputRef { node: LineageId("source".into()), ..Default::default() };
    let op = OpNode {
        id: LineageId("filter".into()),
        kind: OpKind::Sql(spec),
        inputs: Map::from([("$in0.0".into(), row.at(0)), ("$in0".into(), row)]),
        outputs: Map::from([(String::new(), vec![Field::new("x", TypeSpec::Int)])]),
        op_hash: "filter".into(),
        actors: vec![],
        persist: PersistMode::Stored,
        hints: Map::new(),
    };
    let unit = AssignedUnit { unit: UnitRef::Chunk("whole".into()), rows: Some(3) };
    let job = Job::new(op, WorkKind::Chunk { key: "whole".into(), rows: 3 }, vec![unit]);
    let fields = Map::from([("$in0.0".into(), Field::new("x", TypeSpec::Int))]);
    let view = |_: &SqlSpec, _: Vec<(Schema, Frames)>| {
        let kept = ("x", ints(vec![Some(8), Some(9)]), false);
        let columns = std::iter::once(kept).chain(ordinals.clone().map(|array| ("position", array, true)));
        let page = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
        Ok(Box::pin(stream::iter([Ok(page)])) as Frames)
    };
    let mut sink = Sink::default();
    let rows = match pin!(relational(job.task(), &Input, &fields, view, &mut sink))
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(rows) => rows?,
        Poll::Pending => panic!("in-memory inputs never wait"),
    };
    assert_eq!(rows, sink.0 as u64);
    Ok(rows)
}

#[test]
fn a_filter_must_name_the_input_row_of_each_result() -> Result<()> {
    assert_eq!(filter(Some(ints(vec![Some(1), Some(2)])))?, 2);
    assert!(filter(None).is_err(), "no ordinals");
    // Regression: only the number of columns was checked.
    assert!(filter(Some(ints(vec![Some(1), None]))).is_err(), "a row from nowhere");
    assert!(filter(Some(Arc::new(Int32Array::from(vec![1, 2])))).is_err(), "another type");
    Ok(())
}
