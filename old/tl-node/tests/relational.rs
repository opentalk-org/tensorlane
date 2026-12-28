use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::Schema as ArrowSchema;
use futures::{
    Stream,
    stream::{self, BoxStream},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tl_core::{Map, Result, Set, runtime};
use tl_exec::{Emission, Output, Read, Streams, Task, relational, worker_fields};
use tl_graph::{Field, InputRef, OpKind, OpNode, SlotKey, SqlSpec, TypeSpec};
use tl_sql::{DataFusion, View};
use tl_work::{Destination, MaskSpec, PortReceipt, RowFilter, StageWork, UnitKey, WorkKind};

struct Inputs {
    op: OpNode,
    stage: StageWork,
    units: Set<UnitKey>,
    fields: Map<SlotKey, Field>,
    data: Map<String, Vec<RecordBatch>>,
    count: AtomicUsize,
    late: bool,
}

fn sql(query: &str, columns: Vec<Vec<String>>) -> OpKind {
    OpKind::Sql(SqlSpec {
        query: query.into(),
        columns,
        volatile: false,
        provenance: Default::default(),
        system_inputs: Set::new(),
        computed_filter: false,
        mask: false,
        aligned: false,
        incremental: false,
    })
}

impl Inputs {
    fn new(kind: OpKind) -> Self {
        let op = OpNode {
            id: tl_graph::LineageId("relational".into()),
            kind,
            inputs: Map::new(),
            outputs: Map::from([(String::new(), vec![Field::new("value", TypeSpec::Int)])]),
            op_hash: "checked".into(),
            actors: vec![],
            persist: tl_graph::PersistMode::Stored,
            hints: Map::new(),
        };
        let chunk = tl_work::ChunkVersion { hash: "whole".into(), ..Default::default() };
        let units = Set::from([UnitKey::Chunk(chunk.hash.clone())]);
        let stage = StageWork {
            value_policy: None,
            answers: Vec::new(),
            provenance: Default::default(),
            sql_partitions: false,
            node_id: op.id.clone(),
            lineage_hash: op.id.0.clone(),
            canonical_op_hash: op.op_hash.clone(),
            work: WorkKind::Chunked(vec![chunk]),
            volume: tl_work::WorkVolume::Exact { chunks: 1, rows_upper_bound: 128 },
            mask: MaskSpec::None,
            row_filter: RowFilter::All,
            checkpoints: Map::new(),
        };
        Self {
            op,
            stage,
            units,
            fields: Map::new(),
            data: Map::new(),
            count: AtomicUsize::new(0),
            late: false,
        }
    }

    fn domain(&mut self, root: &str, rows: usize) {
        self.op.inputs.insert(root.into(), InputRef::default());
        let schema = Arc::new(ArrowSchema::empty());
        let n = rows.min(2);
        let data = [n, 0, rows - n]
            .into_iter()
            .map(|n| {
                RecordBatch::try_new_with_options(
                    schema.clone(),
                    vec![],
                    &RecordBatchOptions::new().with_row_count(Some(n)),
                )
                .unwrap()
            })
            .collect();
        self.data.insert(root.into(), data);
    }

    fn column(&mut self, root: &str, i: usize, name: &str, values: &[i64]) {
        let slot = format!("{root}.{i}");
        self.op.inputs.insert(slot.clone(), InputRef::default().at(i));
        self.fields.insert(slot.clone(), Field::new(name, TypeSpec::Int));
        let schema = Arc::new(ArrowSchema::new(worker_fields(&[Field::new(&slot, TypeSpec::Int)]).unwrap()));
        let mut data = vec![];
        let mid = values.len().min(1);
        for values in [&values[..mid], &values[mid..]] {
            let array: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
            data.push(RecordBatch::try_new(schema.clone(), vec![array]).unwrap());
        }
        self.data.insert(slot, data);
    }

    fn projected(&mut self, root: &str, output: usize, source: usize, name: &str, values: &[i64]) {
        self.column(root, output, name, values);
        self.op.inputs.get_mut(&format!("{root}.{output}")).unwrap().column = Some(source);
    }

    async fn run(&self, sink: &mut Sink) -> Result<u64> {
        let sql = DataFusion::new(1 << 24, 1)?;
        let task = Task {
            execution: "job",
            dependencies: "deps",
            attempt: 1,
            operation: &self.op,
            stage: &self.stage,
            units: &self.units,
        };
        fn send<T: Send>(f: T) -> T {
            f
        }
        send(relational(task, self, &self.fields, |spec, tables| sql.view(spec, tables), sink)).await
    }
}

impl Streams for Inputs {
    type Input = BoxStream<'static, Result<RecordBatch>>;
    fn delivery_order(&self, _: &tl_work::UnitKey, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        let Read::Unit { slot, unit } = read else { panic!() };
        assert!(self.units.contains(unit));
        self.count.fetch_add(1, Ordering::SeqCst);
        let mut pages: Vec<_> = self.data[slot].iter().cloned().map(Ok).collect();
        if self.late {
            pages.push(Err(runtime("late projection failure")));
        }
        Ok(Box::pin(stream::iter(pages)))
    }
    async fn literal(&self, _: tl_work::Destination) -> Result<tl_work::PortReceipt> {
        panic!("unexpected literal assignment")
    }
    async fn persist(
        &self,
        _: Destination,
        _: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        panic!()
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
    fn ints(&self) -> Vec<i64> {
        self.0
            .iter()
            .flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied())
            .collect()
    }
}

#[tokio::test]
async fn sql_no_input_and_domain_only() -> Result<()> {
    let source = Inputs::new(sql("SELECT 7 AS value", vec![]));
    let mut sink = Sink::default();
    assert_eq!(source.run(&mut sink).await?, 1);
    assert_eq!(sink.ints(), [7]);
    assert_eq!(source.count.load(Ordering::SeqCst), 0);
    for n in [0, 3] {
        let mut count = Inputs::new(sql("SELECT COUNT(*) AS value FROM \"$in0\"", vec![vec![]]));
        count.domain("$in0", n);
        let mut sink = Sink::default();
        assert_eq!(count.run(&mut sink).await?, 1);
        assert_eq!(sink.ints(), [n as i64]);
    }
    Ok(())
}

fn query() -> Inputs {
    Inputs::new(sql("SELECT 3*x+2 AS value FROM \"$in0\" WHERE x<>7 ORDER BY x", vec![vec!["x".into()]]))
}

#[tokio::test]
async fn sql_orders_projected_values_and_rejects_bad_bindings() -> Result<()> {
    let mut source = query();
    source.domain("$in0", 5);
    source.column("$in0", 0, "old_name", &[11, 3, 7, 3, 19]);
    let mut sink = Sink::default();
    assert_eq!(source.run(&mut sink).await?, 4);
    assert_eq!(sink.ints(), [11, 11, 35, 59]);
    source.fields.insert("extra".into(), Field::new("x", TypeSpec::Int));
    assert!(source.run(&mut Sink::default()).await.is_err());
    source.fields.remove("extra");
    source.fields.remove("$in0.0");
    assert!(source.run(&mut Sink::default()).await.is_err());
    assert_eq!(source.count.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn union_preserves_duplicate_occurrences_and_numeric_order() -> Result<()> {
    let mut union = Inputs::new(OpKind::Union);
    for i in 0..12 {
        let key = i.to_string();
        union.domain(&key, 1);
        union.column(&key, 0, "value", &[i]);
    }
    let mut sink = Sink::default();
    assert_eq!(union.run(&mut sink).await?, 12);
    assert_eq!(sink.ints(), (0..12).collect::<Vec<_>>());

    let mut repeated = Inputs::new(OpKind::Union);
    for key in ["0", "1"] {
        repeated.domain(key, 5);
        repeated.column(key, 0, "value", &[11, 3, 7, 3, 19]);
    }
    let mut sink = Sink::default();
    assert_eq!(repeated.run(&mut sink).await?, 10);
    assert_eq!(sink.ints(), [11, 3, 7, 3, 19, 11, 3, 7, 3, 19]);
    let mut selected = query();
    selected.domain("$in0", 10);
    selected.column("$in0", 0, "value", &sink.ints());
    let mut out = Sink::default();
    assert_eq!(selected.run(&mut out).await?, 8);
    assert_eq!(out.ints(), [11, 11, 11, 11, 35, 35, 59, 59]);
    Ok(())
}

#[tokio::test]
async fn union_reorders_widens_and_fills_missing_nullable_fields() -> Result<()> {
    let mut union = Inputs::new(OpKind::Union);
    union.op.outputs.insert(
        String::new(),
        vec![Field::new("x", TypeSpec::Float), Field::new("y", TypeSpec::Nullable(Box::new(TypeSpec::Int)))],
    );
    union.domain("0", 1);
    union.projected("0", 1, 0, "y", &[17]);
    union.projected("0", 0, 1, "x", &[3]);
    union.domain("1", 1);
    union.column("1", 0, "x", &[11]);
    let mut sink = Sink::default();
    assert_eq!(union.run(&mut sink).await?, 2);
    assert_eq!(sink.0.len(), 2);
    let col = |i: usize, j: usize| sink.0[i].column(j);
    assert_eq!(col(0, 0).as_ref(), &Float64Array::from(vec![3.0]));
    assert_eq!(col(0, 1).as_ref(), &Int64Array::from(vec![17]));
    assert_eq!(col(1, 0).as_ref(), &Float64Array::from(vec![11.0]));
    assert!(col(1, 1).is_null(0));
    Ok(())
}

#[tokio::test]
async fn union_uses_projected_ordinals_across_nullable_gaps() -> Result<()> {
    let mut union = Inputs::new(OpKind::Union);
    let nullable = |name| Field::new(name, TypeSpec::Nullable(Box::new(TypeSpec::Int)));
    union.op.outputs.insert(String::new(), vec![nullable("a"), nullable("b"), nullable("c")]);
    union.domain("0", 2);
    union.projected("0", 2, 1, "value", &[8, 9]);
    union.projected("0", 0, 3, "value", &[2, 3]);
    union.domain("1", 1);
    union.projected("1", 1, 4, "value", &[17]);
    union.domain("2", 1);
    let mut sink = Sink::default();
    assert_eq!(union.run(&mut sink).await?, 4);
    assert_eq!(union.count.load(Ordering::SeqCst), 6);
    let values = |i| {
        sink.0
            .iter()
            .flat_map(|b| b.column(i).as_any().downcast_ref::<Int64Array>().unwrap().iter())
            .collect::<Vec<_>>()
    };
    assert_eq!(values(0), [Some(2), Some(3), None, None]);
    assert_eq!(values(1), [None, None, Some(17), None]);
    assert_eq!(values(2), [Some(8), Some(9), None, None]);
    Ok(())
}

#[tokio::test]
async fn union_bounds_missing_tensor_buffers_before_allocation() -> Result<()> {
    for projected in [false, true] {
        let n = if projected { 8_209 } else { 65_538 };
        let mut union = Inputs::new(OpKind::Union);
        union.stage.volume = tl_work::WorkVolume::Exact { chunks: 1, rows_upper_bound: n as u64 };
        let tensor = TypeSpec::Tensor(vec!["f32".into(), "512".into()]);
        let missing = Field::new("aug", TypeSpec::Nullable(Box::new(tensor)));
        let fields = if projected { vec![Field::new("id", TypeSpec::Int), missing] } else { vec![missing] };
        union.op.outputs.insert(String::new(), fields);
        union.domain("0", n);
        let ids = (0..n as i64).collect::<Vec<_>>();
        if projected {
            union.projected("0", 0, 3, "id", &ids);
        }
        let mut sink = Sink::default();
        assert_eq!(union.run(&mut sink).await?, n as u64);
        assert_eq!(union.count.load(Ordering::SeqCst), 1 + usize::from(projected));
        for page in &sink.0 {
            let gap = page.column(usize::from(projected));
            assert_eq!(gap.null_count(), page.num_rows());
            assert!(gap.get_array_memory_size() <= 8 << 20, "gap used {} bytes", gap.get_array_memory_size());
        }
        if projected {
            assert_eq!(sink.ints(), ids);
        }
    }
    Ok(())
}

#[tokio::test]
async fn union_keeps_small_scalar_gaps_in_one_frame_per_input_page() -> Result<()> {
    let mut union = Inputs::new(OpKind::Union);
    union.stage.volume = tl_work::WorkVolume::Exact { chunks: 1, rows_upper_bound: 65_538 };
    union.op.outputs.get_mut("").unwrap()[0].ty = TypeSpec::Nullable(Box::new(TypeSpec::Int));
    union.domain("0", 65_538);
    union.domain("1", 0);
    union.column("1", 0, "value", &[]);
    let mut sink = Sink::default();
    assert_eq!(union.run(&mut sink).await?, 65_538);
    assert_eq!(union.count.load(Ordering::SeqCst), 3);
    assert_eq!(sink.0.iter().map(|b| b.column(0).null_count()).collect::<Vec<_>>(), [2, 65_536]);
    Ok(())
}

#[tokio::test]
async fn union_rejects_missing_required_and_excess_slots_before_reading() {
    let mut union = Inputs::new(OpKind::Union);
    union.domain("0", 1);
    union.domain("1", 1);
    union.projected("0", 0, 2, "value", &[2]);
    let mut sink = Sink::default();
    assert!(union.run(&mut sink).await.is_err());
    union.projected("1", 0, 2, "value", &[3]);
    union.projected("1", 3, 0, "extra", &[4]);
    assert!(union.run(&mut sink).await.is_err());
    assert_eq!(union.count.load(Ordering::SeqCst), 0);
    assert!(sink.0.is_empty());
}

#[tokio::test]
async fn relational_assignment_and_late_errors_never_close_successfully() {
    for mut source in [Inputs::new(OpKind::Union), query()] {
        let name = if matches!(source.op.kind, OpKind::Union) { "0" } else { "$in0" };
        source.domain(name, 2);
        source.column(name, 0, "value", &[11]);
        assert!(source.run(&mut Sink::default()).await.is_err());
        source.column(name, 0, "value", &[11, 19]);
        source.late = true;
        let error = source.run(&mut Sink::default()).await.unwrap_err();
        assert!(error.to_string().contains("late projection failure"), "{error}");
        source.late = false;
        source.units.insert(UnitKey::Chunk("foreign".into()));
        assert!(source.run(&mut Sink::default()).await.is_err());
    }
}

#[tokio::test]
async fn stale_relational_lineage_never_opens_inputs() {
    let mut source = query();
    source.domain("$in0", 1);
    source.column("$in0", 0, "x", &[11]);
    source.stage.lineage_hash = "unrelated".into();
    let mut sink = Sink::default();
    let error = source.run(&mut sink).await;
    assert_eq!(source.count.load(Ordering::SeqCst), 0);
    assert!(sink.0.is_empty());
    assert!(error.is_err());
}

#[tokio::test]
async fn sql_schema_drift_stops_before_first_delivery() {
    let source = Inputs::new(sql("SELECT 7 AS wrong", vec![]));
    let mut sink = Sink::default();
    let result = source.run(&mut sink).await;
    assert!(result.is_err_and(|e| e.to_string().contains("SQL result differs")), "wrong field name");
    assert!(sink.0.is_empty());
    let source = Inputs::new(sql("SELECT '7' AS value", vec![]));
    let result = source.run(&mut sink).await;
    assert!(result.is_err_and(|e| e.to_string().contains("SQL result differs")), "wrong field type");
    assert!(sink.0.is_empty());
}
