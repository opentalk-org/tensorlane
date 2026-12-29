//! A stage and its concrete units must agree before any input is opened.
use super::*;
use tl_exec::{RetryPredicate, retry_rows};
use tl_graph::LineageId;
use tl_types::{Coverage, MaskSpec, RetryMap, RowFilter, SliceAction, WorkIndex, WorkVolume};

fn single() -> Job {
    let mut job = row_job();
    job.units = vec![chunk("z", 3)];
    job.stage.work = WorkKind::Chunk { key: "z".into(), rows: 3 };
    job
}

fn open(rows: Option<u64>) -> Job {
    let mut job = single();
    job.units[0].rows = rows;
    job.stage.work = WorkKind::Dynamic;
    job.stage.volume = WorkVolume::Dynamic { blocked_by: vec![job.op.inputs["row"].node.clone()] };
    job
}

#[test]
fn a_known_block_and_a_live_producer_both_run() -> Result<()> {
    for job in [single(), open(None)] {
        let mut sink = Sink::default();
        assert_eq!(run(&job, &Input::default(), &mut Leaf::default(), &mut sink)?, 3);
        assert_eq!(sink.0.len(), 3);
    }
    Ok(())
}

#[test]
fn a_stage_that_disagrees_with_its_units_opens_nothing() {
    let changed = |change: &dyn Fn(&mut Job)| {
        let mut job = single();
        change(&mut job);
        job
    };
    let index = WorkIndex { root: "pages".into(), units: 1, rows: 1, generation: 1 };
    let retry =
        RetryMap { job: "j".into(), predicate: "true".into(), columns: Map::new(), failures: Map::new() };
    let refused = [
        ("another node", changed(&|job| job.stage.node_id = LineageId("other".into()))),
        ("unresolved pages", changed(&|job| job.stage.mask = MaskSpec::Pages(index.clone()))),
        (
            "unresolved predicate",
            changed(&|job| {
                job.stage.mask = MaskSpec::PushdownSql(vec![SliceAction::Refresh("true".into())]);
            }),
        ),
        ("unbound retry", changed(&|job| job.stage.row_filter = RowFilter::OnlyFailedRows)),
        ("bound retry", changed(&|job| job.stage.row_filter = RowFilter::Map(Box::new(retry.clone())))),
        ("another block", changed(&|job| job.units = vec![chunk("a", 3)])),
        ("another length", changed(&|job| job.units = vec![chunk("z", 2)])),
        ("a second block", changed(&|job| job.units.push(chunk("a", 3)))),
        ("no block", changed(&|job| job.units.clear())),
        ("a unit of another shape", changed(&|job| job.units[0].unit = UnitRef::Global)),
        (
            "a repeated block",
            changed(&|job| {
                job.stage.work = WorkKind::Blocks(vec!["table".into()]);
                job.units.push(chunk("z", 3));
            }),
        ),
        (
            "a block without length",
            changed(&|job| {
                job.stage.work = WorkKind::Blocks(vec!["table".into()]);
                job.units[0].rows = None;
            }),
        ),
        ("a live producer of known length", open(Some(3))),
        (
            "an open unit without its producer",
            changed(&|job| {
                job.units[0].rows = None;
                job.stage.work = WorkKind::Dynamic;
            }),
        ),
        ("another kind of work", changed(&|job| job.stage.work = WorkKind::Bucketed)),
    ];
    for (name, job) in refused {
        let (input, mut leaf) = (Input::default(), Leaf::default());
        assert!(run(&job, &input, &mut leaf, &mut Sink::default()).is_err(), "{name}");
        assert_eq!((input.opened.load(Ordering::SeqCst), leaf.calls), (0, 0), "{name}");
    }
}

#[test]
fn a_retry_calls_only_the_selected_rows() -> Result<()> {
    let ints = |sink: &Sink| {
        let first = |b: &RecordBatch| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
        sink.0.iter().map(first).collect::<Vec<_>>()
    };
    let mut job = row_job();
    let (mut leaf, mut sink) = (Leaf::default(), Sink::default());
    ready(retry_rows(job.task(), &Input::default(), &[1, 5], &mut leaf, &mut sink, None))?;
    assert_eq!((ints(&sink), leaf.calls), (vec![24, 46], 2));
    for positions in [&[][..], &[2, 1], &[1, 1], &[6]] {
        let input = Input::default();
        let run = retry_rows(job.task(), &input, positions, &mut leaf, &mut sink, None);
        assert!(ready(run).is_err(), "{positions:?}");
    }
    let bound =
        RetryMap { job: "j".into(), predicate: "odd".into(), columns: Map::new(), failures: Map::new() };
    job.stage.row_filter = RowFilter::Map(Box::new(bound));
    let mut odd =
        |rows: &[u64], _: &[String], _: &[RecordBatch]| Ok(rows.iter().map(|r| r % 2 == 1).collect());
    let filter: &mut RetryPredicate<'_> = &mut odd;
    let mut sink = Sink::default();
    ready(retry_rows(job.task(), &Input::default(), &[0, 1, 4, 5], &mut leaf, &mut sink, Some(filter)))?;
    assert_eq!(ints(&sink), [24, 46]);
    Ok(())
}

#[test]
fn a_receipt_closes_only_a_complete_assigned_unit() -> Result<()> {
    let job = branch::branch(ComputeShape::Expand1ToN);
    let unit = job.units[0].unit.clone();
    let coverage = |completed| Coverage {
        root: "p".into(),
        scopes: 2,
        completed,
        order: "o".into(),
        ..Default::default()
    };
    let port = PortReceipt {
        rows: 4,
        artifact: tl_run::ArtifactId("stored".into()),
        offsets: "ends".into(),
        blobs: None,
    };
    let ports = Map::from([(String::new(), port)]);
    let receipt = job.task().receipt(unit.clone(), ports.clone(), coverage(2))?;
    assert!(receipt.matches(&job.op, 1));
    assert!(job.task().receipt(unit.clone(), ports.clone(), coverage(1)).is_err(), "unfinished parent");
    assert!(job.task().receipt(unit, Map::new(), coverage(2)).is_err(), "missing port");
    assert!(job.task().receipt(UnitRef::Chunk("other".into()), ports, coverage(2)).is_err(), "foreign unit");
    Ok(())
}
