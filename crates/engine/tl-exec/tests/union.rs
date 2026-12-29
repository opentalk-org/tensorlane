//! Unions are relational tasks without SQL: ordered, complete and lossless.
#[path = "support/job.rs"]
mod job;
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::Schema as ArrowSchema;
use futures_util::stream::{self, BoxStream};
use job::Job;
use std::{
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};
use tl_core::{Map, Result, invalid, runtime};
use tl_exec::{
    AssignedUnit, Destination, Emission, Output, PortReceipt, Read, Streams, UnitRef, relational,
    worker_fields,
};
use tl_graph::{Field, InputRef, LineageId, OpKind, OpNode, PersistMode, Schema, SlotKey, SqlSpec, TypeSpec};
use tl_types::{MaskSpec, WorkIndex, WorkKind};

type Frames = BoxStream<'static, Result<RecordBatch>>;

struct Inputs {
    job: Job,
    fields: Map<SlotKey, Field>,
    data: Map<String, Vec<RecordBatch>>,
    count: AtomicUsize,
    late: bool,
}

fn chunk(key: &str, rows: u64) -> AssignedUnit {
    AssignedUnit { unit: UnitRef::Chunk(key.into()), rows: Some(rows) }
}

fn rows(n: usize) -> RecordBatch {
    let options = RecordBatchOptions::new().with_row_count(Some(n));
    RecordBatch::try_new_with_options(Arc::new(ArrowSchema::empty()), vec![], &options).unwrap()
}

impl Inputs {
    fn new(kind: OpKind) -> Self {
        let op = OpNode {
            id: LineageId("relational".into()),
            kind,
            inputs: Map::new(),
            outputs: Map::from([(String::new(), vec![Field::new("value", TypeSpec::Int)])]),
            op_hash: "checked".into(),
            actors: vec![],
            persist: PersistMode::Stored,
            hints: Map::new(),
        };
        let work = WorkKind::Chunk { key: "whole".into(), rows: 128 };
        Self {
            job: Job::new(op, work, vec![chunk("whole", 128)]),
            fields: Map::new(),
            data: Map::new(),
            count: AtomicUsize::new(0),
            late: false,
        }
    }

    fn union(outputs: Schema) -> Self {
        let mut union = Self::new(OpKind::Union);
        union.job.op.outputs.insert(String::new(), outputs);
        union
    }

    fn domain(&mut self, root: &str, n: usize) {
        self.job.op.inputs.insert(root.into(), InputRef::default());
        let first = n.min(2);
        self.data.insert(root.into(), vec![rows(first), rows(0), rows(n - first)]);
    }

    fn projected(&mut self, root: &str, output: usize, source: usize, name: &str, values: &[i64]) {
        let slot = format!("{root}.{output}");
        self.job.op.inputs.insert(slot.clone(), InputRef::default().at(source));
        self.fields.insert(slot.clone(), Field::new(name, TypeSpec::Int));
        let schema = Arc::new(ArrowSchema::new(worker_fields(&[Field::new(&slot, TypeSpec::Int)]).unwrap()));
        let (first, rest) = values.split_at(values.len().min(1));
        let page = |values: &[i64]| {
            let array: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
            RecordBatch::try_new(schema.clone(), vec![array]).unwrap()
        };
        self.data.insert(slot, vec![page(first), page(rest)]);
    }

    fn column(&mut self, root: &str, i: usize, name: &str, values: &[i64]) {
        self.projected(root, i, i, name, values);
    }

    fn run(&self, sink: &mut Sink) -> Result<u64> {
        let no_sql = |_: &SqlSpec, _: Vec<(Schema, Frames)>| Err::<Frames, _>(invalid("the host refused"));
        let run = relational(self.job.task(), self, &self.fields, no_sql, sink);
        match pin!(run).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(rows) => rows,
            Poll::Pending => panic!("in-memory inputs never wait"),
        }
    }

    fn reads(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }
}

impl Streams for Inputs {
    type Input = Frames;
    fn clock(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn delivery_order(&self, _: &UnitRef, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: Read<'_>) -> Result<Frames> {
        let Read::Unit { slot, .. } = read else { panic!() };
        self.count.fetch_add(1, Ordering::SeqCst);
        let mut pages: Vec<_> = self.data[slot].iter().cloned().map(Ok).collect();
        if self.late {
            pages.push(Err(runtime("late projection failure")));
        }
        Ok(Box::pin(stream::iter(pages)))
    }
    async fn literal(&self, _: Destination) -> Result<PortReceipt> {
        panic!("a union is not a literal")
    }
}

#[derive(Default)]
struct Sink(Vec<RecordBatch>);
impl Output for Sink {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        assert!(item.parent.is_none() && item.port.is_none());
        self.0.push(item.batch);
        Ok(())
    }
}
impl Sink {
    fn values(&self, column: usize) -> Vec<Option<i64>> {
        let ints = |b: &RecordBatch| b.column(column).as_any().downcast_ref::<Int64Array>().unwrap().clone();
        self.0.iter().flat_map(|b| ints(b).iter().collect::<Vec<_>>()).collect()
    }
    fn ints(&self) -> Vec<i64> {
        self.values(0).into_iter().flatten().collect()
    }
}

fn nullable(name: &str, ty: TypeSpec) -> Field {
    Field::new(name, TypeSpec::Nullable(Box::new(ty)))
}

#[test]
fn union_preserves_duplicate_occurrences_and_numeric_order() -> Result<()> {
    let mut union = Inputs::new(OpKind::Union);
    for i in 0..12 {
        let key = i.to_string();
        union.domain(&key, 1);
        union.column(&key, 0, "value", &[i]);
    }
    let mut sink = Sink::default();
    assert_eq!(union.run(&mut sink)?, 12);
    assert_eq!(sink.ints(), (0..12).collect::<Vec<_>>());

    let mut repeated = Inputs::new(OpKind::Union);
    for key in ["0", "1"] {
        repeated.domain(key, 5);
        repeated.column(key, 0, "value", &[11, 3, 7, 3, 19]);
    }
    let mut sink = Sink::default();
    assert_eq!(repeated.run(&mut sink)?, 10);
    assert_eq!(sink.ints(), [11, 3, 7, 3, 19, 11, 3, 7, 3, 19]);
    Ok(())
}

#[test]
fn union_reorders_widens_and_fills_missing_nullable_fields() -> Result<()> {
    let mut union = Inputs::union(vec![Field::new("x", TypeSpec::Float), nullable("y", TypeSpec::Int)]);
    union.domain("0", 1);
    union.projected("0", 1, 0, "y", &[17]);
    union.projected("0", 0, 1, "x", &[3]);
    union.domain("1", 1);
    union.column("1", 0, "x", &[11]);
    let mut sink = Sink::default();
    assert_eq!(union.run(&mut sink)?, 2);
    assert_eq!(sink.0.len(), 2);
    let floats = |i: usize| sink.0[i].column(0).clone();
    assert_eq!(floats(0).as_ref(), &Float64Array::from(vec![3.0]));
    assert_eq!(floats(1).as_ref(), &Float64Array::from(vec![11.0]));
    assert_eq!(sink.values(1), [Some(17), None]);
    Ok(())
}

#[test]
fn union_uses_projected_ordinals_across_nullable_gaps() -> Result<()> {
    let fields = ["a", "b", "c"].map(|name| nullable(name, TypeSpec::Int));
    let mut union = Inputs::union(fields.to_vec());
    union.domain("0", 2);
    union.projected("0", 2, 1, "value", &[8, 9]);
    union.projected("0", 0, 3, "value", &[2, 3]);
    union.domain("1", 1);
    union.projected("1", 1, 4, "value", &[17]);
    union.domain("2", 1);
    let mut sink = Sink::default();
    assert_eq!(union.run(&mut sink)?, 4);
    assert_eq!(union.reads(), 6);
    assert_eq!(sink.values(0), [Some(2), Some(3), None, None]);
    assert_eq!(sink.values(1), [None, None, Some(17), None]);
    assert_eq!(sink.values(2), [Some(8), Some(9), None, None]);
    Ok(())
}

#[test]
fn union_bounds_missing_tensor_buffers_before_allocation() -> Result<()> {
    for projected in [false, true] {
        let missing = nullable("aug", TypeSpec::Tensor(vec!["f32".into(), "512".into()]));
        let ids = (0..if projected { 8_209 } else { 65_538 }).collect::<Vec<i64>>();
        let fields = if projected { vec![Field::new("id", TypeSpec::Int), missing] } else { vec![missing] };
        let mut union = Inputs::union(fields);
        union.domain("0", ids.len());
        if projected {
            union.projected("0", 0, 3, "id", &ids);
        }
        let mut sink = Sink::default();
        assert_eq!(union.run(&mut sink)?, ids.len() as u64);
        assert_eq!(union.reads(), 1 + usize::from(projected));
        for page in &sink.0 {
            let gap = page.column(usize::from(projected));
            assert_eq!(gap.null_count(), page.num_rows());
            let size = gap.get_array_memory_size();
            assert!(size <= 8 << 20, "gap used {size} bytes");
        }
        if projected {
            assert_eq!(sink.ints(), ids);
        }
    }
    Ok(())
}

#[test]
fn union_keeps_small_scalar_gaps_in_one_frame_per_input_page() -> Result<()> {
    let mut union = Inputs::union(vec![nullable("value", TypeSpec::Int)]);
    union.domain("0", 65_538);
    union.domain("1", 0);
    union.column("1", 0, "value", &[]);
    let mut sink = Sink::default();
    assert_eq!(union.run(&mut sink)?, 65_538);
    assert_eq!(union.reads(), 3);
    assert_eq!(sink.0.iter().map(|b| b.column(0).null_count()).collect::<Vec<_>>(), [2, 65_536]);
    Ok(())
}

#[test]
fn union_rejects_missing_required_and_excess_slots_before_reading() {
    let mut union = Inputs::new(OpKind::Union);
    union.domain("0", 1);
    union.domain("1", 1);
    union.projected("0", 0, 2, "value", &[2]);
    let mut sink = Sink::default();
    assert!(union.run(&mut sink).is_err());
    union.projected("1", 0, 2, "value", &[3]);
    union.projected("1", 3, 0, "extra", &[4]);
    assert!(union.run(&mut sink).is_err());
    assert_eq!(union.reads(), 0);
    assert!(sink.0.is_empty());
}

#[test]
fn incomplete_late_and_unresolved_unions_never_close() {
    let mut union = Inputs::new(OpKind::Union);
    union.domain("0", 2);
    union.column("0", 0, "value", &[11]);
    assert!(union.run(&mut Sink::default()).is_err(), "one row has no value");
    union.column("0", 0, "value", &[11, 19]);
    union.late = true;
    let error = union.run(&mut Sink::default()).unwrap_err();
    assert!(error.to_string().contains("late projection failure"), "{error}");
    union.late = false;
    union.run(&mut Sink::default()).unwrap();

    let read = union.reads();
    union.job.units.push(chunk("foreign", 1));
    assert!(union.run(&mut Sink::default()).is_err(), "two units");
    union.job.units.pop();
    union.job.stage.mask =
        MaskSpec::Pages(WorkIndex { root: "pages".into(), units: 1, rows: 1, generation: 1 });
    assert!(union.run(&mut Sink::default()).is_err(), "a mask that the host did not resolve");
    union.job.stage.mask = MaskSpec::None;
    union.job.stage.node_id = LineageId("other".into());
    assert!(union.run(&mut Sink::default()).is_err(), "another operation");
    assert_eq!(union.reads(), read, "refused before any read");
}
