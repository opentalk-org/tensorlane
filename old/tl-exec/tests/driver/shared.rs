use super::*;
use tl_graph::{Arg, Delivery, Projection};

fn mixed() -> Job {
    let mut job = Job::row();
    let op = &mut job.0;
    let domain = "side:kw:scale".to_string();
    op.inputs.insert(domain.clone(), op.inputs["row"].clone());
    op.inputs.insert("kw:scale".into(), op.inputs["pos:0"].clone());
    let OpKind::Compute { call, .. } = &mut op.kind else { panic!() };
    let value = Projection::Slot("kw:scale".into());
    call.args.insert("kw:scale".into(), Arg::Input { value, domain, delivery: Delivery::Value });
    job
}

struct Slots {
    opens: AtomicUsize,
    fault: &'static str,
}

impl Streams for Slots {
    type Input = stream::Iter<std::vec::IntoIter<Result<RecordBatch>>>;

    fn delivery_order(&self, _: &tl_work::UnitKey, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        let Read::Unit { slot, unit } = read else { panic!() };
        self.opens.fetch_add(1, Ordering::SeqCst);
        let mut pages = match slot.as_str() {
            "row" => vec![Ok(domain(2)), Ok(domain(1))],
            "pos:0" if self.fault == "equal" => {
                let repeated: ArrayRef = Arc::new(Int64Array::from(vec![2; 3]));
                vec![Ok(RecordBatch::try_from_iter([(slot, repeated)]).unwrap())]
            }
            "pos:0" => vec![Ok(values(slot, if unit.key() == "z" { 2 } else { 6 }, 3))],
            "kw:scale" | "side:kw:scale" => {
                let one = |n| if slot == "kw:scale" { values(slot, 7, n) } else { domain(n) };
                match self.fault {
                    "empty" => vec![Ok(one(0))],
                    "two" => vec![Ok(one(2))],
                    "second" => vec![Ok(one(1)), Ok(one(1))],
                    "late" => vec![Ok(one(1)), Err(runtime("late singleton error"))],
                    "mismatch" if slot == "kw:scale" => vec![],
                    _ => vec![Ok(one(0)), Ok(one(1)), Ok(one(0))],
                }
            }
            _ => panic!(),
        };
        if self.fault == "changed" {
            pages = vec![Ok(if slot == "row" { domain(1) } else { values(slot, 53, 1) })];
        }
        Ok(stream::iter(pages))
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
struct Scale {
    shared: Option<ArrayRef>,
    broadcast: Option<usize>,
    calls: usize,
}

impl WorkerCall for Scale {
    async fn call(
        &mut self,
        inv: Invocation<'_>,
        out: &mut tl_exec::CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        self.calls += 1;
        let batches = inv.batches();
        let data = &batches["pos:0"];
        assert_eq!(out.scopes(), data.num_rows() as u64, "wrong driving scope count");
        assert_eq!(
            batches["side:kw:scale"].num_rows(),
            self.broadcast.unwrap_or(1),
            "expected declared shared rows"
        );
        let array = batches["kw:scale"].column(0);
        let first = self.shared.get_or_insert_with(|| array.clone());
        assert!(Arc::ptr_eq(first, array), "shared input was copied");
        let values = data.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let scale = match self.broadcast {
            Some(n) => {
                assert_eq!(array.len(), n);
                n as i64
            }
            None => array.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
        };
        let result: ArrayRef =
            Arc::new(Int64Array::from_iter_values(values.values().iter().map(|x| x * scale)));
        let batch = RecordBatch::try_from_iter([("value", result)]).unwrap();
        out.emit(Emission { group: None, batch, parent: None, port: None }).await
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        false
    }
    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef> {
        panic!()
    }
}

#[test]
fn shared_values_do_not_drive_or_repeat_reads() -> Result<()> {
    let job = mixed();
    let input = Slots { opens: AtomicUsize::new(0), fault: "" };
    let mut leaf = Scale::default();
    let mut sink = Sink::default();
    assert_eq!(ready(execute(job.task(), &input, &mut leaf, &mut sink))?, 6);
    assert_eq!(input.opens.load(Ordering::SeqCst), 6, "each shared slot is read once");
    assert_eq!(leaf.calls, 4);
    let ints: Vec<_> = sink
        .0
        .iter()
        .flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied())
        .collect();
    assert_eq!(ints, [14, 21, 28, 42, 49, 56]);
    Ok(())
}

#[test]
fn invalid_singletons_fail_before_any_call() {
    let job = mixed();
    for fault in ["empty", "two", "second", "late", "mismatch"] {
        let input = Slots { opens: AtomicUsize::new(0), fault };
        let mut leaf = Scale::default();
        let mut sink = Sink::default();
        assert!(ready(execute(job.task(), &input, &mut leaf, &mut sink)).is_err(), "{fault}");
        assert_eq!(leaf.calls, 0, "called the worker with {fault}");
        assert!(sink.0.is_empty());
    }
}

#[test]
fn sparse_single_row_reaches_only_one_call() -> Result<()> {
    let mut job = Job::row();
    let unit = UnitKey::Chunk("z".into());
    job.2 = Set::from([unit.clone()]);
    job.1.work = WorkKind::Selected;
    job.1.mask = MaskSpec::Changes(vec![ChangedUnit { unit, positions: "selected".into(), rows: 1 }]);
    let input = Slots { opens: AtomicUsize::new(0), fault: "changed" };
    let mut leaf = Leaf::default();
    let mut sink = Sink::default();
    assert_eq!(ready(execute(job.task(), &input, &mut leaf, &mut sink))?, 1);
    assert_eq!(input.opens.load(Ordering::SeqCst), 2);
    assert_eq!((leaf.calls, sink.0.len()), (1, 1));
    assert_eq!(sink.0[0].column(0).as_ref(), &Int64Array::from(vec![106]));
    Ok(())
}

fn sampled(delivery: Delivery) -> Job {
    let mut job = mixed();
    let OpKind::Compute { call, .. } = &mut job.0.kind else { panic!() };
    let Arg::Input { delivery: mode, .. } = call.args.get_mut("kw:scale").unwrap() else { panic!() };
    *mode = delivery;
    job
}

#[test]
fn latest_reads_one_committed_position_for_all_pages() -> Result<()> {
    let job = sampled(Delivery::Latest);
    let mut leaf = Scale::default();
    let input = Slots { opens: AtomicUsize::new(0), fault: "" };
    let mut sink = Sink::default();
    assert_eq!(ready(execute(job.task(), &input, &mut leaf, &mut sink))?, 6);
    assert_eq!(leaf.calls, 4);
    assert_eq!(input.opens.load(Ordering::SeqCst), 6);
    assert_eq!(sink.0[0].column(0).as_ref(), &Int64Array::from(vec![14, 21]));
    for fault in ["empty", "second", "mismatch", "late"] {
        let input = Slots { opens: AtomicUsize::new(0), fault };
        let mut leaf = Scale::default();
        assert!(ready(execute(job.task(), &input, &mut leaf, &mut sink)).is_err(), "{fault}");
        assert_eq!(leaf.calls, 0);
    }
    Ok(())
}

#[test]
fn broadcast_is_finite_and_empty_lists_are_values() -> Result<()> {
    let job = sampled(Delivery::Broadcast);
    for (fault, n) in [("empty", 0), ("two", 2), ("second", 2)] {
        let mut leaf = Scale { broadcast: Some(n), ..Default::default() };
        let input = Slots { opens: AtomicUsize::new(0), fault };
        let mut sink = Sink::default();
        assert_eq!(ready(execute(job.task(), &input, &mut leaf, &mut sink))?, 6);
        assert_eq!(leaf.calls, 4);
        assert_eq!(input.opens.load(Ordering::SeqCst), 6);
        let x = n as i64;
        assert_eq!(sink.0[0].column(0).as_ref(), &Int64Array::from(vec![2 * x, 3 * x]));
    }
    Ok(())
}

#[test]
fn shared_values_survive_deduplication_across_pages() -> Result<()> {
    use tl_work::{ValueMode::Force, ValuePolicy};
    for mode in [Delivery::Value, Delivery::Broadcast, Delivery::Latest] {
        let mut job = sampled(mode);
        job.1.value_policy = Some(ValuePolicy { probe: Force, fill: Force });
        let mut leaf = Scale { broadcast: (mode == Delivery::Broadcast).then_some(1), ..Default::default() };
        let mut sink = Sink::default();
        let input = Slots { opens: AtomicUsize::new(0), fault: "equal" };
        let outcome = ready(execute(job.task(), &input, &mut leaf, &mut sink));
        if mode == Delivery::Latest {
            assert!(outcome.is_err());
            assert_eq!(leaf.calls, 0);
            continue;
        }
        assert_eq!(outcome?, 6);
        assert_eq!(leaf.calls, 1);
        assert_eq!(input.opens.load(Ordering::SeqCst), 6);
        let expected = if mode == Delivery::Value { 14 } else { 2 };
        assert_eq!(sink.0.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);
        for page in sink.0 {
            assert_eq!(page.column(0).as_ref(), &Int64Array::from(vec![expected; page.num_rows()]));
        }
    }
    Ok(())
}
