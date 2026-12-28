//! Exercise the path from a real planner result through page admission.
#[path = "../../tl-plan/tests/support/audio.rs"]
mod audio;
#[path = "../../tl-plan/tests/support/mod.rs"]
mod support;

use audio::{clips, plan, proof, root, source};
use support::Base;
use tl_catalog::Changes;
use tl_coord::WorkCursor;
use tl_core::{Error, Map, Result, Set};
use tl_job::{Execution, JobInput};
use tl_plan::ExecutionPlan;
use tl_work::{ChangedUnit, CheckpointRef, MaskSpec, UnitKey, WorkIndex, WorkVolume};

fn pending(units: u64, rows: u64) -> Result<ExecutionPlan> {
    let (req, input, id) = clips();
    let mut base = Base::default();
    let old = plan(&req, &base, source(&input, "a", "pcm", "one"))?;
    base.nodes = old.resolved.nodes;
    let mut facts = source(&input, "b", "new", "one");
    let previous = base.nodes[&id].snapshot_hash.clone();
    let prior = proof(&previous, root("text", &["transcript"]));
    facts.certificates.insert(id.clone(), prior);
    let current = plan(&req, &base, facts.clone())?.resolved.nodes[&id].snapshot_hash.clone();
    facts.changes.insert(
        id,
        Changes {
            columns: Default::default(),
            previous,
            current,
            selection: WorkIndex { root: "exceptions".into(), units, rows, generation: 1 },
        },
    );
    plan(&req, &base, facts)
}

fn unit(name: &str, rows: u64) -> (ChangedUnit, Option<CheckpointRef>) {
    (ChangedUnit { unit: UnitKey::Chunk(name.into()), positions: format!("positions-{name}"), rows }, None)
}

#[test]
fn assignments_are_disjoint_bounded_and_retryable() -> Result<()> {
    let p = pending(3, 10)?;
    let mut cursor = WorkCursor::open(&p, 0, 2, 1024)?;
    let token = cursor.next_request().unwrap().0.to_owned();
    assert!(matches!(cursor.accept(&p, "other-plan", [unit("a", 2)]), Err(Error::PlanStale)));
    assert!(cursor.accept(&p, &token, []).is_err());
    assert!(cursor.accept(&p, &token, [unit("a", 1), unit("a", 2)]).is_err());
    assert!(cursor.accept(&p, &token, [unit("a", 1), unit("b", 2), unit("c", 7)]).is_err());
    assert!(cursor.accept(&p, &token, [unit("a", 1), unit("b", u64::MAX)]).is_err());
    let mut wrong = unit("bad", 2);
    wrong.0.unit = UnitKey::Global;
    assert!(cursor.accept(&p, &token, [wrong]).is_err());
    let stage = cursor.accept(&p, &token, [unit("a", 2), unit("b", 5)])?;
    assert!(matches!(&stage.mask,MaskSpec::Changes(u) if u.len()==2));
    assert!(matches!(stage.volume, WorkVolume::Exact { chunks: 2, rows_upper_bound: 7 }));
    let operation = p.graph.nodes[&stage.node_id].clone();
    let inputs = operation
        .inputs
        .keys()
        .map(|k| (k.clone(), JobInput::Peer { worker: Default::default(), stream: "peer".into() }))
        .collect::<Map<_, _>>();
    let units = Set::from([UnitKey::Chunk("a".into()), UnitKey::Chunk("b".into())]);
    let dependencies = p.resolved.nodes[&stage.node_id].snapshot_hash.clone();
    let mut job = Execution {
        binaries: Default::default(),
        stage,
        operation,
        inputs,
        units,
        dependencies,
        execution: "execution".into(),
        auto_pricing: None,
    };
    job.validate()?;
    job.stage.volume = WorkVolume::Exact { chunks: 2, rows_upper_bound: 8 };
    assert!(job.validate().is_err());
    let (next, last) = cursor.next_request().unwrap();
    let next = next.to_owned();
    assert_eq!(last, Some(&UnitKey::Chunk("b".into())));
    assert!(cursor.accept(&p, &token, [unit("c", 3)]).is_err());
    assert!(cursor.accept(&p, &next, [unit("b", 3)]).is_err());
    assert!(cursor.accept(&p, &next, [unit("c", 2)]).is_err());
    cursor.accept(&p, &next, [unit("c", 3)])?;
    assert!(cursor.next_request().is_none());
    assert!(cursor.accept(&p, &next, [unit("c", 3)]).is_err());
    Ok(())
}

#[test]
fn a_rejected_page_does_not_consume_the_index() -> Result<()> {
    let p = pending(3, 10)?;
    let mut cursor = WorkCursor::open(&p, 0, 8, 512)?;
    let token = cursor.next_request().unwrap().0.to_owned();
    let mut huge = unit("a", 4);
    huge.0.positions = "a".repeat(513);
    assert!(cursor.accept(&p, &token, [huge]).is_err());
    assert_eq!(cursor.next_request(), Some((token.as_str(), None)));
    let mut count = 0;
    let endless = (0..).map(|i| {
        count += 1;
        unit(&format!("{i:06}"), 1)
    });
    assert!(cursor.accept(&p, &token, endless).is_err());
    assert!(count < 9);
    cursor.accept(&p, &token, [unit("a", 4)])?;
    Ok(())
}

#[test]
fn checkpoints_are_only_admitted_from_verified_recovery_pages() -> Result<()> {
    use tl_catalog::Recovery;
    use tl_work::Cursor;
    let (req, input, id) = clips();
    let base = Base::default();
    let mut facts = source(&input, "a", "pcm", "one");
    let cold = plan(&req, &base, facts.clone())?;
    let op = &req.graph.nodes[&id];
    let cursor =
        |slot: &String| (slot.clone(), Cursor { position: 0, closed: false, digest: "empty".into() });
    let checkpoint = CheckpointRef {
        state: tl_run::ArtifactId("state".into()),
        input_digest: "unit".into(),
        executable: op.op_hash.clone(),
        attempt: 1,
        sequence: 4,
        context: "trace".into(),
        routing: None,
        consumed: op.inputs.keys().map(cursor).collect(),
        emitted: op.outputs.keys().map(cursor).collect(),
    };
    let page = [(unit("a", 100).0, Some(checkpoint))];
    let mut full = WorkCursor::open(&cold, 0, 1, 4096)?;
    let token = full.next_request().unwrap().0.to_owned();
    assert!(full.accept(&cold, &token, page.clone()).is_err());

    facts.recovered.insert(
        id.clone(),
        Recovery {
            lineage: id.clone(),
            executable: op.op_hash.clone(),
            checked_epoch: 0,
            dependencies: cold.resolved.nodes[&id].snapshot_hash.clone(),
            execution: "progress".into(),
            remaining: WorkIndex { root: "retry-index".into(), generation: 1, units: 1, rows: 100 },
        },
    );
    let retry = plan(&req, &base, facts)?;
    let mut cursor = WorkCursor::open(&retry, 0, 1, 4096)?;
    let new_token = cursor.next_request().unwrap().0.to_owned();
    assert!(cursor.accept(&retry, &token, page.clone()).is_err());
    let mut wrong = page.clone();
    wrong[0].1.as_mut().unwrap().executable = "other".into();
    assert!(cursor.accept(&retry, &new_token, wrong).is_err());
    let job = cursor.accept(&retry, &new_token, page)?;
    assert_eq!(job.checkpoints["a"].sequence, 4);
    assert!(cursor.next_request().is_none());
    Ok(())
}

#[test]
fn stored_lease_cannot_finish_without_full_unit_receipts() -> Result<()> {
    use tl_coord::RunScope;
    use tl_graph::PersistMode;
    use tl_job::{JobEvent, JobTask, JobUpdate};
    use tl_run::{ArtifactId, GitRun};
    use tl_store::Head;
    use tl_work::{Coverage, PortReceipt, UnitReceipt};

    let plan = pending(2, 3)?;
    let mut cursor = WorkCursor::open(&plan, 0, 2, 1024)?;
    let token = cursor.next_request().unwrap().0.to_owned();
    let stage = cursor.accept(&plan, &token, [unit("a", 1), unit("b", 2)])?;
    let operation = plan.graph.nodes[&stage.node_id].clone();
    let inputs: Map<_, _> = operation.inputs.keys().map(|k| (k.clone(), JobInput::Stored(vec![]))).collect();
    let units = Set::from([UnitKey::Chunk("a".into()), UnitKey::Chunk("b".into())]);
    let scope = RunScope {
        store: tl_run::StoreId("demo".into()),
        source: GitRun { run_id: "r".into(), git_sha: "a".repeat(40), ..Default::default() },
        head: Head {
            authorization: "user".into(),
            branch: "main".into(),
            expected: None,
            generation: 1,
            owner_term: 1,
            eviction_epoch: 0,
        },
        created_at_s: 0,
    };
    let receipt = |name: &str, rows| {
        JobUpdate::Committed(UnitReceipt {
            node: operation.id.clone(),
            unit: UnitKey::Chunk(name.into()),
            execution: "execution".into(),
            dependencies: "inputs".into(),
            attempt: 1,
            coverage: Coverage {
                root: "coverage".into(),
                scopes: rows,
                completed: rows,
                order: "order".into(),
                ready: None,
                routes: None,
            },
            ports: Map::from([(
                String::new(),
                PortReceipt {
                    rows,
                    artifact: ArtifactId(name.into()),
                    offsets: "offsets".into(),
                    blobs: None,
                },
            )]),
        })
    };
    let finish = || JobUpdate::Finished { metrics: Default::default(), failed_rows: 0, segments_root: None };
    for mode in [PersistMode::Disk, PersistMode::Stored, PersistMode::Auto, PersistMode::Ephemeral] {
        let task = JobTask::Execute(Box::new(Execution {
            binaries: Default::default(),
            stage: stage.clone(),
            operation: tl_graph::OpNode { persist: mode, ..operation.clone() },
            inputs: inputs.clone(),
            units: units.clone(),
            execution: "execution".into(),
            dependencies: "inputs".into(),
            auto_pricing: None,
        }));
        let job = scope.assign(
            tl_job::JobId("stored".into()),
            tl_job::WorkerId("worker".into()),
            1,
            Default::default(),
            task,
        )?;
        let lease = job.lease.clone();
        let event = |sequence, update| JobEvent { lease: lease.clone(), sequence, update };
        let mut active = scope.track(job)?;
        if mode == PersistMode::Ephemeral {
            active.accept(0, event(0, finish()))?;
            continue;
        }
        assert!(active.accept(0, event(0, JobUpdate::Persistence(PersistMode::Ephemeral))).is_err());
        active.accept(0, event(0, JobUpdate::Persistence(PersistMode::Stored)))?;
        // Duplicate persistence event must be rejected.
        assert!(active.accept(0, event(1, JobUpdate::Persistence(PersistMode::Stored))).is_err());
        assert!(active.accept(0, event(1, finish())).is_err());
        active.accept(0, event(1, receipt("a", 1)))?;
        // Late persistence event after Committed must be rejected.
        assert!(active.accept(0, event(2, JobUpdate::Persistence(PersistMode::Stored))).is_err());
        assert!(active.accept(0, event(2, finish())).is_err());
        active.accept(0, event(2, receipt("b", 2)))?;
        active.accept(0, event(3, finish()))?;
    }

    // Multi-unit / non-Map1To1 op rejects cold-start `auto_pricing`.
    let cheap = tl_run::CostPricing {
        storage_usd_per_gb_day: 500.0,
        worker_usd_per_s: 0.0001,
        expected_reuses: 0.0,
        ..Default::default()
    };
    let bad_task = JobTask::Execute(Box::new(Execution {
        binaries: Default::default(),
        stage: stage.clone(),
        operation: tl_graph::OpNode { persist: PersistMode::Auto, ..operation.clone() },
        inputs: inputs.clone(),
        units,
        execution: "execution".into(),
        dependencies: "inputs".into(),
        auto_pricing: Some(cheap.clone()),
    }));
    assert!(
        scope
            .assign(
                tl_job::JobId("bad-auto".into()),
                tl_job::WorkerId("worker".into()),
                1,
                Default::default(),
                bad_task,
            )
            .is_err()
    );

    // Authorized single-unit Map1To1 cold-start Auto permits Persistence(Ephemeral) once before Committed.
    let mut one_stage = stage;
    one_stage.mask = MaskSpec::None;
    one_stage.work = tl_work::WorkKind::Chunked(vec![tl_work::ChunkVersion {
        hash: "a".into(),
        rows: 1,
        ..Default::default()
    }]);
    one_stage.volume = WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 };
    let task = JobTask::Execute(Box::new(Execution {
        binaries: Default::default(),
        stage: one_stage,
        operation: tl_graph::OpNode { persist: PersistMode::Auto, ..operation.clone() },
        inputs,
        units: Set::from([UnitKey::Chunk("a".into())]),
        execution: "execution".into(),
        dependencies: "inputs".into(),
        auto_pricing: Some(cheap),
    }));
    let job = scope.assign(
        tl_job::JobId("auto-pilot".into()),
        tl_job::WorkerId("worker".into()),
        1,
        Default::default(),
        task,
    )?;
    let lease = job.lease.clone();
    let event = |sequence, update| JobEvent { lease: lease.clone(), sequence, update };
    let mut active = scope.track(job)?;
    active.accept(0, event(0, JobUpdate::Persistence(PersistMode::Ephemeral)))?;
    assert!(active.accept(0, event(1, JobUpdate::Persistence(PersistMode::Ephemeral))).is_err());
    active.accept(0, event(1, receipt("a", 1)))?;
    active.accept(0, event(2, finish()))?;
    Ok(())
}
