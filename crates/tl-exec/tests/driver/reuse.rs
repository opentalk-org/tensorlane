//! Count the distinct scalar calls at the worker boundary. Aligned outputs
//! must still cover every original occurrence, in the same order.
use super::*;
use arrow_array::Float64Array;
use tl_work::{
    ValueMode::{Force, Off},
    ValuePolicy,
};

struct Pages;
impl Streams for Pages {
    type Input = stream::Iter<std::vec::IntoIter<Result<RecordBatch>>>;
    fn delivery_order(&self, _: &tl_work::UnitKey, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        let Read::Unit { slot, unit } = read else { panic!() };
        let mut pages = Vec::new();
        let data = match unit.key() {
            "z" => vec![
                vec![None, Some(-0.), Some(0.), None, Some(0.)],
                vec![Some(-0.), Some(4.), Some(-0.), Some(4.)],
            ],
            "a" => vec![vec![Some(4.), Some(4.), Some(-0.)]],
            _ => panic!(),
        };
        for numbers in data {
            let frame = match slot.as_str() {
                "row" => domain(numbers.len()),
                "pos:0" => {
                    let a: ArrayRef = Arc::new(Float64Array::from(numbers));
                    RecordBatch::try_from_iter([("pos:0", a)]).unwrap()
                }
                _ => panic!(),
            };
            pages.push(Ok(frame));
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
struct Bits(Vec<Vec<i64>>);
impl WorkerCall for Bits {
    async fn call(
        &mut self,
        inv: Invocation<'_>,
        out: &mut tl_exec::CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        let numbers = inv.batches()["pos:0"].column(0).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(inv.batches()["row"].num_rows(), numbers.len());
        let calls: Vec<_> = numbers
            .iter()
            .map(|n| match n {
                None => 9,
                Some(x) if x.is_sign_negative() => -1,
                Some(0.) => 0,
                Some(x) => x as i64,
            })
            .collect();
        for n in &calls {
            out.emit(Emission { batch: values("value", *n, 1), port: None, group: None, parent: None })
                .await?;
        }
        self.0.push(calls);
        Ok(())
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
fn reuse_preserves_nulls_signs_misses_and_occurrences() -> Result<()> {
    let all = vec![vec![9, -1, 0, 9, 0], vec![-1, 4, -1, 4], vec![4, 4, -1]];
    let expected = all.concat();
    for (mode, calls) in [
        (None, all.clone()),
        (Some((Off, Force)), all),
        (Some((Force, Off)), vec![vec![9, -1, 0], vec![-1, 4], vec![4, -1]]),
        (Some((Force, Force)), vec![vec![9, -1, 0], vec![4]]),
    ] {
        let mut job = Job::row();
        let WorkKind::Chunked(ref mut chunks) = job.1.work else { panic!() };
        chunks[0].rows = 9;
        job.1.volume = tl_work::WorkVolume::Exact { chunks: 2, rows_upper_bound: 12 };
        job.1.value_policy = mode.map(|(probe, fill)| ValuePolicy { probe, fill });
        let mut worker = Bits::default();
        let mut sink = Sink::default();
        assert_eq!(ready(execute(job.task(), &Pages, &mut worker, &mut sink))?, 12);
        let got: Vec<_> = sink
            .0
            .iter()
            .flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied())
            .collect();
        assert_eq!(got, expected, "wrong scattered values for {mode:?}");
        assert_eq!(worker.0, calls, "wrong invocation set for {mode:?}");
    }
    Ok(())
}
