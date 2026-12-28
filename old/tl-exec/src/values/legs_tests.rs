//! A tuple map reuses whole rows, also when its ports arrive out of step.
use super::{
    Reuse,
    bundle_tests::expansion,
    tests::{Index, ready},
};
use crate::{CheckedOutput, Emission, Invocation, Output, WorkerCall};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray, cast::AsArray};
use arrow_cast::display::array_value_to_string;
use std::sync::Arc;
use tl_core::{Map, Result, runtime};
use tl_graph::{ComputeShape, OpKind, OpNode, OutputDelivery, TypeSpec};
use tl_work::{BucketKey, CheckpointRef, ValueMode::Force, ValuePolicy};

/// `f(n) = (n * 10, n * 100)`, the second one as text if `text`.
fn pair(text: bool) -> OpNode {
    let mut op = expansion();
    let OpKind::Compute { shape, call, .. } = &mut op.kind else { unreachable!() };
    *shape = ComputeShape::Map1To1;
    call.output = OutputDelivery::Single;
    if text {
        op.outputs.get_mut("1").unwrap()[0].ty = TypeSpec::Str;
    }
    op
}

#[derive(Default)]
struct Pair(Vec<i64>, Map<BucketKey, CheckpointRef>);
impl WorkerCall for Pair {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        let args: Vec<i64> = inv.batches()["pos:0"]
            .column(0)
            .as_primitive::<arrow_array::types::Int64Type>()
            .values()
            .to_vec();
        self.0.extend(&args);
        // The first port is complete before the second starts, in pieces.
        for (port, scale, width) in [("0", 10, args.len()), ("1", 100, 2)] {
            for part in args.chunks(width.max(1)) {
                let values = part.iter().map(|n| n * scale);
                let schema = Arc::new(arrow_schema::Schema::new(crate::worker_fields(&inv.outputs()[port])?));
                let column: ArrayRef = if schema.field(0).data_type() == &arrow_schema::DataType::Utf8 {
                    Arc::new(StringArray::from_iter_values(values.map(|n| n.to_string())))
                } else {
                    Arc::new(Int64Array::from_iter_values(values))
                };
                let batch = RecordBatch::try_new(schema, vec![column]).map_err(runtime)?;
                out.emit(Emission { group: None, parent: None, port: Some(port.into()), batch }).await?;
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
        &self.1
    }
}

#[derive(Default)]
struct Ports(Map<String, Vec<String>>, u64);
impl Output for Ports {
    fn reused(&mut self, rows: u64) {
        self.1 += rows;
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        assert_eq!(
            item.batch.schema().field(0).name(),
            if item.port.as_deref() == Some("0") { "a" } else { "b" }
        );
        let values =
            (0..item.batch.num_rows()).map(|i| array_value_to_string(item.batch.column(0), i).unwrap());
        self.0.entry(item.port.unwrap()).or_default().extend(values);
        Ok(())
    }
}

fn run(index: &Index, text: bool, args: &[i64]) -> Result<(Vec<i64>, u64)> {
    let op = pair(text);
    assert!(op.value_dedup_eligible() && op.splits_rows());
    let binding = crate::invocation::Binding::new(&op)?;
    let mut reuse = Reuse::new(ValuePolicy { probe: Force, fill: Force }, &op, "pair")?;
    reuse.flights = None;
    let options = RecordBatchOptions::new().with_row_count(Some(args.len()));
    let row =
        RecordBatch::try_new_with_options(Arc::new(arrow_schema::Schema::empty()), vec![], &options).unwrap();
    let column: ArrayRef = Arc::new(Int64Array::from(args.to_vec()));
    let batch = RecordBatch::try_from_iter([("pos:0", column)]).unwrap();
    let page = Map::from([("row".into(), row), ("pos:0".into(), batch)]);
    let (mut worker, mut sink) = (Pair::default(), Ports::default());
    ready(reuse.run(&binding, page, &mut worker, &mut sink, index, 0))?;
    let scaled = |scale: i64| args.iter().map(|n| (n * scale).to_string()).collect::<Vec<_>>();
    assert_eq!(sink.0, Map::from([("0".into(), scaled(10)), ("1".into(), scaled(100))]));
    Ok((worker.0, sink.1))
}

#[test]
fn a_tuple_map_calls_only_new_values() -> Result<()> {
    for text in [false, true] {
        let index = Index::default();
        assert_eq!(run(&index, text, &[1, 2, 3, 4, 5])?, (vec![1, 2, 3, 4, 5], 0));
        assert_eq!(run(&index, text, &[5, 4, 1])?, (vec![], 6), "both ports of each row are reused");
        assert_eq!(run(&index, text, &[6, 2, 7, 6, 1, 8])?.0, [6, 7, 8]);
    }
    Ok(())
}
