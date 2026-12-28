//! Map value reuse: an in-memory value index serves LRU hits across subpages and runs,
//! and sparse failure gaps remap cleanly while successful values are reused.
use super::*;

type IndexBuckets = Map<(String, String), Vec<(Box<[u8]>, RecordBatch)>>;

#[derive(Default)]
struct MemIndex {
    rows: Mutex<IndexBuckets>,
    hits: Mutex<u64>,
}
impl ValueIndex for MemIndex {
    fn probe_batch<'a>(
        &'a self,
        op_hash: &'a str,
        keys: &'a [ValueKey],
    ) -> BoxFuture<'a, Result<Vec<Option<RecordBatch>>>> {
        let store = self.rows.lock().unwrap();
        let mut hits = self.hits.lock().unwrap();
        let out = keys
            .iter()
            .map(|k| {
                let found = store
                    .get(&(op_hash.to_owned(), k.digest.clone()))
                    .and_then(|b| b.iter().find(|(bytes, _)| bytes.as_ref() == k.key.as_ref()))
                    .map(|(_, rb)| rb.clone());
                if found.is_some() {
                    *hits += 1;
                }
                found
            })
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }
    fn record_batch<'a>(&'a self, op_hash: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        let mut store = self.rows.lock().unwrap();
        for e in entries {
            store
                .entry((op_hash.to_owned(), e.digest.clone()))
                .or_default()
                .push((e.key.clone(), e.batch.clone()));
        }
        Box::pin(std::future::ready(Ok(())))
    }
}

struct RowStreams {
    values: Vec<i64>,
    index: Arc<MemIndex>,
}
impl Streams for RowStreams {
    type Input = futures_util::stream::Iter<std::vec::IntoIter<Result<RecordBatch>>>;
    fn value_index(&self) -> Option<&dyn ValueIndex> {
        Some(self.index.as_ref())
    }
    fn delivery_order(&self, _: &UnitKey, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        let Read::Unit { slot, .. } = read else { panic!() };
        let batch = if slot == "row" {
            RecordBatch::try_new_with_options(
                Arc::new(arrow_schema::Schema::empty()),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(self.values.len())),
            )
            .unwrap()
        } else {
            RecordBatch::try_from_iter([(
                slot.as_str(),
                Arc::new(Int64Array::from(self.values.clone())) as ArrayRef,
            )])
            .unwrap()
        };
        Ok(futures_util::stream::iter(vec![Ok(batch)]))
    }
    async fn literal(&self, _: Destination) -> Result<PortReceipt> {
        panic!()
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
struct DoubleWorker {
    calls: u64,
    fail_value: Option<i64>,
    empty_log: Map<BucketKey, CheckpointRef>,
}
impl WorkerCall for DoubleWorker {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        let col = inv.batches()["pos:0"].column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let (mut emitted, mut first_err) = (Vec::new(), None);
        for (idx, v) in col.values().iter().copied().enumerate() {
            if self.fail_value == Some(v) {
                if let Some(gaps) = out.missing() {
                    gaps.push((idx as u32, format!("bad:{v}")));
                }
                first_err.get_or_insert_with(|| Error::Call(format!("bad:{v}")));
                continue;
            }
            self.calls += 1;
            emitted.push(v * 2);
        }
        if !emitted.is_empty() {
            let batch =
                RecordBatch::try_from_iter([("out", Arc::new(Int64Array::from(emitted)) as ArrayRef)])
                    .unwrap();
            out.emit(Emission { group: None, parent: None, port: None, batch }).await?;
        }
        first_err.map_or(Ok(()), Err)
    }
    fn cancelled(&self) -> bool {
        false
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef> {
        &self.empty_log
    }
}

#[derive(Default)]
struct SparseSink {
    values: Vec<i64>,
    gaps: Vec<(u32, String)>,
    reused: u64,
}
impl Output for SparseSink {
    fn reused(&mut self, rows: u64) {
        self.reused += rows;
    }
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        Some(&mut self.gaps)
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.values.extend(
            item.batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied(),
        );
        Ok(())
    }
}

fn map_op_and_stage(rows: u64) -> (OpNode, StageWork, Set<UnitKey>) {
    let (op_id, src) = (LineageId("map".into()), LineageId("src".into()));
    let mut call = CallSpec {
        file: "f.py".into(),
        symbol: "double".into(),
        constructor: Map::from([("mode".into(), Arg::Literal("\"fast\"".into()))]),
        scope: InvocationScope::Row,
        output: OutputDelivery::Single,
        order: InputOrder::Input,
        args: Map::new(),
        key: vec![],
    };
    call.args.insert(
        "pos:0".into(),
        Arg::Input {
            domain: "row".into(),
            delivery: Delivery::Batch,
            value: Projection::Slot("pos:0".into()),
        },
    );
    let op = OpNode {
        id: op_id.clone(),
        inputs: Map::from([
            ("row".into(), InputRef { node: src.clone(), port: None, column: None }),
            ("pos:0".into(), InputRef { node: src, port: None, column: Some(0) }),
        ]),
        outputs: Map::from([(
            String::new(),
            vec![Field { name: "out".into(), ty: TypeSpec::Int, key: false }],
        )]),
        actors: vec![],
        persist: PersistMode::Stored,
        op_hash: "op-v1".into(),
        hints: Map::from([("batch".into(), "32".into())]),
        kind: OpKind::Compute {
            runtime: Runtime::Python,
            shape: ComputeShape::Map1To1,
            call: Box::new(call),
        },
    };
    let chunk = ChunkVersion { hash: "c0".into(), rows, ..Default::default() };
    let stage = StageWork {
        value_policy: Some(ValuePolicy { probe: ValueMode::Force, fill: ValueMode::Force }),
        answers: Vec::new(),
        provenance: Default::default(),
        sql_partitions: false,
        node_id: op_id,
        lineage_hash: "map".into(),
        canonical_op_hash: "op-exec-v1".into(),
        work: WorkKind::Chunked(vec![chunk]),
        volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: rows },
        mask: Default::default(),
        row_filter: Default::default(),
        checkpoints: Default::default(),
    };
    (op, stage, Set::from([UnitKey::Chunk("c0".into())]))
}

#[test]
fn lru_hits_across_subpages_and_value_index_hits_across_runs() {
    let mut values: Vec<i64> = (0..3000).collect();
    values.extend([0, 1, 2]);
    let (op, stage, units) = map_op_and_stage(values.len() as u64);
    let index = Arc::new(MemIndex::default());
    let streams = RowStreams { values: values.clone(), index: index.clone() };
    let task = Task {
        execution: "e1",
        dependencies: "d1",
        attempt: 1,
        operation: &op,
        stage: &stage,
        units: &units,
    };
    let (mut worker, mut sink) = (DoubleWorker::default(), SparseSink::default());
    assert_eq!(ready(execute(task, &streams, &mut worker, &mut sink)).unwrap(), values.len() as u64);
    assert_eq!((worker.calls, sink.reused), (3000, 3));
    assert_eq!(&sink.values[3000..], &[0, 2, 4]);

    let task2 = Task {
        execution: "e2",
        dependencies: "d2",
        attempt: 1,
        operation: &op,
        stage: &stage,
        units: &units,
    };
    let (mut worker2, mut sink2) = (DoubleWorker::default(), SparseSink::default());
    assert_eq!(ready(execute(task2, &streams, &mut worker2, &mut sink2)).unwrap(), values.len() as u64);
    assert_eq!((worker2.calls, *index.hits.lock().unwrap()), (0, 3000));
    assert_eq!(sink2.values, sink.values);
}

#[test]
fn sparse_failure_gaps_remap_cleanly_with_value_reuse() {
    let values = vec![10, 20, 10, 99, 20, 30];
    let (op, stage, units) = map_op_and_stage(values.len() as u64);
    let streams = RowStreams { values, index: Arc::new(MemIndex::default()) };
    let task =
        Task { execution: "e", dependencies: "d", attempt: 1, operation: &op, stage: &stage, units: &units };
    let mut worker = DoubleWorker { fail_value: Some(99), ..Default::default() };
    let mut sink = SparseSink::default();
    assert!(matches!(ready(execute(task, &streams, &mut worker, &mut sink)), Err(Error::Call(_))));
    assert_eq!(sink.gaps, vec![(3, "bad:99".into())]);
    assert_eq!(sink.values, vec![20, 40, 20, 40, 60]);
}

#[test]
fn every_row_of_a_repeated_failed_value_is_a_gap() {
    let values = vec![99, 10, 99, 20, 10];
    let (op, stage, units) = map_op_and_stage(values.len() as u64);
    let streams = RowStreams { values, index: Arc::new(MemIndex::default()) };
    let task =
        Task { execution: "e", dependencies: "d", attempt: 1, operation: &op, stage: &stage, units: &units };
    let mut worker = DoubleWorker { fail_value: Some(99), ..Default::default() };
    let mut sink = SparseSink::default();
    assert!(matches!(ready(execute(task, &streams, &mut worker, &mut sink)), Err(Error::Call(_))));
    assert_eq!(sink.gaps, vec![(0, "bad:99".into()), (2, "bad:99".into())]);
    assert_eq!(sink.values, vec![20, 40, 20]);
}
