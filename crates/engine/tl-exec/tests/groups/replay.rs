//! Only the groups whose rows changed are called again.
use crate::support::{Host, Row, Sink, Worker, grouped, page, ready, run};
use tl_core::Error;
use tl_core::{Map, Result};
use tl_exec::{
    CheckedOutput, Earlier, EarlierPort, Emission, Invocation, IteratorPositions, Output, WorkerCall,
    replay_groups,
};
use tl_graph::{ComputeShape, Delivery::List, InvocationScope as Scope, OpKind, OutputDelivery};

const BEFORE: [Row; 4] = [("A", 1), ("B", 4), ("A", 2), ("C", 7)];
/// B changed, C moved before it and D is new.
const AFTER: [Row; 5] = [("A", 1), ("C", 7), ("B", 5), ("A", 2), ("D", 9)];
const RESULT: [&str; 4] = ["A:1,2", "C:7", "B:5", "D:9"];

fn first_run(scope: Scope) -> Result<Sink> {
    let mut sink = Sink::default();
    let job = grouped(scope, &[(0, List)], BEFORE.len() as u64);
    run(&job, &Host::new(&[&BEFORE]), &mut Worker::pulling(&[]), &mut sink)?;
    Ok(sink)
}

#[test]
fn a_comparison_with_the_earlier_input_calls_changed_groups_only() -> Result<()> {
    let scope = Scope::Keyed { keys: 1 };
    let pages = first_run(scope)?.pages;
    let inputs = ["group:0.by:0", "pos:0"].map(|slot| (slot.to_owned(), vec![page(slot, &BEFORE)]));
    let ports = Map::from([(String::new(), EarlierPort { pages, ends: None })]);
    let job = grouped(scope, &[(0, List)], AFTER.len() as u64);
    let (mut worker, mut sink) = (Worker::pulling(&[]), Sink::default());
    let earlier = Earlier { ports, inputs: Some(Map::from(inputs)) };
    let host = Host::new(&[&AFTER]);
    assert_eq!(ready(replay_groups(job.task(), &host, &mut worker, &mut sink, earlier))?, 4);
    assert_eq!(sink.rows(), RESULT);
    assert_eq!((worker.calls, sink.reused), (2, 2));
    assert!(sink.groups().iter().all(Option::is_some));
    Ok(())
}

#[test]
fn named_changes_read_no_values_unless_a_group_is_called() -> Result<()> {
    let scope = Scope::Keyed { keys: 1 };
    let pages = first_run(scope)?.pages;
    // The host already removed the results of the groups that an edit names.
    let kept = |names: &[usize]| {
        let pages = names.iter().map(|&i| pages[i].clone()).collect();
        Earlier { ports: Map::from([(String::new(), EarlierPort { pages, ends: None })]), inputs: None }
    };
    let (mut worker, mut sink) = (Worker::pulling(&[]), Sink::default());
    let (job, host) = (grouped(scope, &[(0, List)], AFTER.len() as u64), Host::new(&[&AFTER]));
    assert_eq!(ready(replay_groups(job.task(), &host, &mut worker, &mut sink, kept(&[0, 2])))?, 4);
    assert_eq!((sink.rows(), worker.calls), (RESULT.map(String::from).to_vec(), 2));

    // Deleting B changes no other group.
    let rest = [BEFORE[0], BEFORE[2], BEFORE[3]];
    let (mut worker, mut sink) = (Worker::pulling(&[]), Sink::default());
    let (job, host) = (grouped(scope, &[(0, List)], 3), Host::new(&[&rest]));
    assert_eq!(ready(replay_groups(job.task(), &host, &mut worker, &mut sink, kept(&[0, 1, 2])))?, 2);
    assert_eq!((sink.rows(), worker.calls), (vec!["A:1,2".into(), "C:7".into()], 0));
    assert!(host.reads().is_empty(), "values were read for unchanged groups");
    Ok(())
}

/// The input of `BEFORE`, for a comparison.
fn compared(ports: Map<String, EarlierPort>) -> Earlier {
    let inputs = ["group:0.by:0", "pos:0"].map(|slot| (slot.to_owned(), vec![page(slot, &BEFORE)]));
    Earlier { ports, inputs: Some(inputs.into()) }
}

#[test]
fn an_earlier_result_must_have_every_port() -> Result<()> {
    // Regression: without a port every scope was reported complete, with no
    // output at all.
    let scope = Scope::Keyed { keys: 1 };
    let port = |pages| EarlierPort { pages, ends: None };
    let pages = first_run(scope)?.pages;
    let named = |name: &str| Map::from([(name.to_owned(), port(pages.clone()))]);
    let mut extra = named("");
    extra.extend(named("other"));
    for ports in [Map::new(), named("other"), extra] {
        let job = grouped(scope, &[(0, List)], BEFORE.len() as u64);
        let (mut worker, mut sink) = (Worker::pulling(&[]), Sink::default());
        let host = Host::new(&[&BEFORE]);
        let result = ready(replay_groups(job.task(), &host, &mut worker, &mut sink, compared(ports)));
        assert_eq!(result, Err(Error::PlanStale));
        assert!(sink.pages.is_empty());
    }
    Ok(())
}

#[test]
fn unusable_row_ranges_call_every_group_again() -> Result<()> {
    let scope = Scope::Keyed { keys: 1 };
    let pages = first_run(scope)?.pages;
    for (ends, calls) in [
        (Some(vec![1, 2, 3]), 0),
        (Some(vec![2, 1, 3]), 3),
        (Some(vec![0, 2, 3]), 3),
        (Some(vec![1, 2, 4]), 3),
        (Some(vec![1, 3]), 3),
    ] {
        let job = grouped(scope, &[(0, List)], BEFORE.len() as u64);
        let ports = Map::from([(String::new(), EarlierPort { pages: pages.clone(), ends: ends.clone() })]);
        let (mut worker, mut sink) = (Worker::pulling(&[]), Sink::default());
        let host = Host::new(&[&BEFORE]);
        assert_eq!(ready(replay_groups(job.task(), &host, &mut worker, &mut sink, compared(ports)))?, 3);
        assert_eq!(sink.rows(), ["A:1,2", "B:4", "C:7"], "{ends:?}");
        assert_eq!(worker.calls, calls, "{ends:?}");
    }
    Ok(())
}

#[test]
fn unusable_row_ranges_of_windows_are_not_hidden_by_a_missing_key() -> Result<()> {
    // Windows over all rows have no key that could reveal a foreign row.
    let scope = Scope::Window { keys: 0, count: 1 };
    let pages = first_run(scope)?.pages;
    for (output, ends, calls) in [
        (OutputDelivery::Single, vec![1, 2, 3, 4], 0),
        (OutputDelivery::Single, vec![0, 2, 3, 4], 4),
        (OutputDelivery::List, vec![2, 1, 3, 4], 4),
    ] {
        let mut job = grouped(scope, &[(0, List)], BEFORE.len() as u64);
        let OpKind::Compute { shape, call, .. } = &mut job.op.kind else { panic!() };
        call.output = output;
        if output == OutputDelivery::List {
            *shape = ComputeShape::ManyToMany;
        }
        let ports = Map::from([(String::new(), EarlierPort { pages: pages.clone(), ends: Some(ends) })]);
        let mut earlier = compared(ports);
        earlier.inputs.as_mut().unwrap().remove("group:0.by:0");
        let (mut worker, mut sink) = (Worker::pulling(&[]), Sink::default());
        let host = Host::new(&[&BEFORE]);
        assert_eq!(ready(replay_groups(job.task(), &host, &mut worker, &mut sink, earlier))?, 4);
        assert_eq!((sink.rows(), worker.calls), (["1", "4", "2", "7"].map(String::from).to_vec(), calls));
    }
    Ok(())
}

#[test]
fn groups_that_returned_no_rows_are_kept_without_a_page() -> Result<()> {
    let mut job = grouped(Scope::Keyed { keys: 1 }, &[(0, List)], BEFORE.len() as u64);
    let OpKind::Compute { shape, call, .. } = &mut job.op.kind else { panic!() };
    (*shape, call.output) = (ComputeShape::ManyToMany, OutputDelivery::List);
    let empty = EarlierPort { pages: vec![], ends: Some(vec![0, 0, 0]) };
    let earlier = compared(Map::from([(String::new(), empty)]));
    let (mut worker, mut sink) = (Worker::pulling(&[]), Sink::default());
    let host = Host::new(&[&BEFORE]);
    assert_eq!(ready(replay_groups(job.task(), &host, &mut worker, &mut sink, earlier))?, 3);
    assert_eq!((worker.calls, sink.reused), (0, 0));
    let fields = tl_exec::worker_fields(&job.op.outputs[""])?;
    assert_eq!(sink.pages.len(), 3, "each group has its explicit empty output");
    assert!(sink.pages.iter().all(|page| page.num_rows() == 0 && page.schema().fields() == &fields));
    Ok(())
}

/// Brackets its output and reports how far it read.
struct Bursts(Worker);
impl WorkerCall for Bursts {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        out.burst(true).await?;
        self.0.call(inv, out).await?;
        *out.consumed().expect("the sink takes positions") = Some(IteratorPositions::default());
        out.burst(false).await
    }
    fn cancelled(&self) -> bool {
        false
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
}

#[derive(Default)]
struct Observed(Sink, Vec<bool>, Option<IteratorPositions>);
impl Output for Observed {
    fn consumed(&mut self) -> Option<&mut Option<IteratorPositions>> {
        Some(&mut self.2)
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.0.emit(item).await
    }
    async fn burst(&mut self, open: bool) -> Result<()> {
        self.1.push(open);
        Ok(())
    }
}

#[test]
fn a_replay_forwards_what_the_worker_reports() -> Result<()> {
    let scope = Scope::Keyed { keys: 1 };
    let ports = Map::from([(String::new(), EarlierPort { pages: first_run(scope)?.pages, ends: None })]);
    let job = grouped(scope, &[(0, List)], AFTER.len() as u64);
    let (mut worker, mut sink) = (Bursts(Worker::pulling(&[])), Observed::default());
    let host = Host::new(&[&AFTER]);
    ready(replay_groups(job.task(), &host, &mut worker, &mut sink, compared(ports)))?;
    assert_eq!(sink.0.rows(), RESULT);
    assert_eq!(sink.1, [true, false]);
    assert!(sink.2.is_some());
    Ok(())
}
