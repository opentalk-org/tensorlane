mod assignment;
use assignment::assignment;
use tl_graph::{ComputeShape, LineageId, PersistMode};
use tl_job::{JobAssignment, JobEvent, JobInput, JobTask, JobUpdate, WorkerId};
use tl_run::{ArtifactId, GitRun};
use tl_work::UnitKey;

fn job() -> JobAssignment {
    assignment(ComputeShape::Expand1ToN)
}

#[test]
fn committed_units_require_the_active_lease_and_exact_sequence() {
    let mut job = job();
    let event: JobEvent = serde_json::from_str(receipt::EVENT).unwrap();
    assert!(job.accepts(&event, 3, 1));
    assert!(!event.matches(None, 3, 1));
    assert!(!job.accepts(&event, 3, 2));
    assert!(!job.accepts(&event, 4, 1));
    job.lease.generation += 1;
    assert!(!job.accepts(&event, 3, 1));
    job.lease.generation -= 1;
    job.lease.worker = WorkerId("other".into());
    assert!(!job.accepts(&event, 3, 1));
}

#[test]
fn reject_extra_input_slots_mismatched_stages_and_wrong_units() {
    let JobTask::Execute(work) = job().task else { panic!() };
    work.validate().unwrap();
    let mut extra = work.clone();
    extra.inputs.insert("hidden".into(), JobInput::Stored(vec![]));
    assert!(extra.validate().is_err());
    let mut wrong = work.clone();
    wrong.stage.node_id = LineageId("unrelated".into());
    assert!(wrong.validate().is_err());
    let mut excess = work;
    excess.units.insert(UnitKey::Global);
    assert!(excess.validate().is_err());
}

#[test]
fn reject_uncontracted_job_payloads_at_decode() {
    let original = serde_json::to_value(job()).unwrap();
    for path in ["", "/lease", "/task/Execute", "/task/Execute/stage", "/task/Execute/operation"] {
        let mut changed = original.clone();
        changed.pointer_mut(path).unwrap()["storage_path"] = serde_json::json!("hidden");
        assert!(serde_json::from_value::<JobAssignment>(changed).is_err(), "{path}");
    }
}

#[test]
fn receipt_must_match_task_and_canonical_port() {
    let mut job = job();
    let mut event: JobEvent = serde_json::from_str(receipt::EVENT).unwrap();
    let JobUpdate::Committed(receipt) = &mut event.update else { panic!() };
    let prior = receipt.ports.remove("").unwrap();
    receipt.ports.insert("unexpected".into(), prior);
    assert!(!job.accepts(&event, 3, 1));
    job.task = JobTask::Build { build_key: "build".into(), abi: "linux".into() };
    event.update = JobUpdate::Persistence(PersistMode::Stored);
    assert!(!job.accepts(&event, 3, 1));
    event.update = JobUpdate::Built { build_key: "other".into(), binary: ArtifactId("binary".into()) };
    assert!(!job.accepts(&event, 3, 1));
}

#[test]
fn reject_cross_run_lease_and_non_revision_git_identifiers() {
    let job = job();
    let mut data = serde_json::to_value(&job).unwrap();
    data["git_sha"] = serde_json::json!("main");
    assert!(serde_json::from_value::<JobAssignment>(data).is_err());
    let source =
        GitRun { run_id: "another-run".into(), git_sha: job.git_sha.as_str().into(), ..Default::default() };
    assert!(JobAssignment::for_run(&source, job.lease, job.resources, job.task).is_err());
}

#[test]
fn logical_blocks_need_a_concrete_assignment_and_matching_masks() {
    use tl_work::{ChangedUnit, MaskSpec, WorkKind};
    let JobTask::Execute(mut work) = job().task else { panic!() };
    let unit = work.units.first().unwrap().clone();
    let changes = vec![ChangedUnit { unit, positions: "selected".into(), rows: 1 }];
    work.stage.mask = MaskSpec::Changes(changes.clone());
    work.validate().unwrap();
    let mut wrong = work.clone();
    wrong.stage.mask = MaskSpec::Changes(vec![ChangedUnit { unit: UnitKey::Global, ..changes[0].clone() }]);
    assert!(wrong.validate().is_err());
    work.stage.work = WorkKind::Blocks(vec!["summary".into()]);
    assert!(work.validate().is_err());
}

#[path = "../../tl-work/tests/support/receipt.rs"]
mod receipt;

#[test]
fn reordered_incomplete_and_foreign_receipts_are_rejected() {
    let job = job();
    let event: JobEvent = serde_json::from_str(receipt::EVENT).unwrap();
    let JobUpdate::Committed(original) = &event.update else { panic!() };
    let changes: [fn(&mut tl_work::UnitReceipt); 6] = [
        |r| r.execution = "another-execution".into(),
        |r| r.dependencies = "other".into(),
        |r| r.attempt += 1,
        |r| r.coverage.completed -= 1,
        |r| r.coverage.order.clear(),
        |r| {
            r.coverage.scopes += 1;
            r.coverage.completed += 1;
        },
    ];
    for change in changes {
        let mut r = original.clone();
        change(&mut r);
        let invalid = JobEvent { update: JobUpdate::Committed(r), ..event.clone() };
        assert!(!job.accepts(&invalid, 3, 1));
    }
}

#[test]
fn dense_reduction_requires_one_complete_group_assignment() {
    use tl_work::{WorkKind, WorkVolume};
    let JobTask::Execute(work) = assignment(ComputeShape::Reduce).task else { panic!() };
    work.validate().unwrap();
    let mut wrong = work.clone();
    wrong.stage.work = WorkKind::Source;
    assert!(wrong.validate().is_err());
    let mut wrong = work;
    wrong.stage.volume = WorkVolume::Exact { chunks: 2, rows_upper_bound: 2 };
    assert!(wrong.validate().is_err());
}

#[test]
fn actor_predecessor_cannot_be_substituted_for_a_table_slot_or_omitted() {
    use tl_graph::{ACTOR_STATE, InputRef, lineage};
    let JobTask::Execute(mut work) = job().task else { panic!() };
    let mut op = assignment::branch::numbers::compute(ComputeShape::Map1To1);
    op.actors.push("counter".into());
    let parent = op.id.clone();
    op.inputs.insert(ACTOR_STATE.into(), InputRef { node: parent, ..Default::default() });
    op.id = lineage(&op.op_hash, &op.inputs);
    work.stage.node_id = op.id.clone();
    work.stage.lineage_hash = op.id.0.clone();
    work.stage.canonical_op_hash = op.op_hash.clone();
    work.operation = op;
    let state = JobInput::Actor { execution: "sealed".into() };
    work.inputs.insert(ACTOR_STATE.into(), state.clone());
    work.validate().unwrap();
    let mut changed = work.clone();
    changed.inputs.insert("pos:0".into(), state);
    assert!(changed.validate().is_err(), "actor bound as a value");
    for invalid in
        [JobInput::Stored(vec![ArtifactId("stored".into())]), JobInput::Actor { execution: String::new() }]
    {
        let mut changed = work.clone();
        changed.inputs.insert(ACTOR_STATE.into(), invalid);
        assert!(changed.validate().is_err(), "unbound actor snapshot");
    }
}

#[test]
fn rust_executable_grants_are_exact_per_assigned_module() {
    use tl_graph::{OpKind, Runtime};

    let JobTask::Execute(mut work) = job().task else { panic!() };
    let valid = ArtifactId("f".repeat(64));
    let entry = "leaf.rs".to_string();
    work.binaries.insert(entry.clone(), valid.clone());
    assert!(work.validate().is_err(), "Python received an executable grant");
    let OpKind::Compute { runtime, call, .. } = &mut work.operation.kind else { panic!() };
    *runtime = Runtime::Rust;
    call.file = entry.clone();
    work.validate().unwrap();

    work.binaries.insert("other.rs".into(), valid.clone());
    assert!(work.validate().is_err(), "extra Rust module");
    work.binaries.remove(&entry);
    assert!(work.validate().is_err(), "wrong Rust module");
    work.binaries.clear();
    assert!(work.validate().is_err(), "missing Rust module");
    for id in ["a".repeat(63), "g".repeat(64)] {
        work.binaries.insert(entry.clone(), ArtifactId(id));
        assert!(work.validate().is_err(), "malformed Rust artifact");
    }
}

#[test]
fn assigned_sql_receipts_cannot_add_rows_or_lose_projected_rows() {
    use tl_graph::{OpKind, SqlSpec, lineage};
    use tl_work::{ChangedUnit, MaskSpec, WorkKind};
    for filtered in [false, true] {
        let mut job = job();
        let JobTask::Execute(work) = &mut job.task else { panic!() };
        for (old, new) in [("row", "$in0"), ("pos:0", "$in0.0")] {
            let input = work.operation.inputs.remove(old).unwrap();
            work.operation.inputs.insert(new.into(), input);
            let binding = work.inputs.remove(old).unwrap();
            work.inputs.insert(new.into(), binding);
        }
        let query =
            if filtered { "SELECT value FROM numbers WHERE value>2" } else { "SELECT value FROM numbers" };
        let hash = tl_core::digest("sql", [query]);
        let id = lineage(&hash, &work.operation.inputs);
        work.operation.kind = OpKind::Sql(SqlSpec {
            query: query.into(),
            incremental: true,
            mask: filtered,
            computed_filter: false,
            aligned: !filtered,
            columns: vec![vec!["value".into()]],
            volatile: false,
            provenance: Default::default(),
            system_inputs: Default::default(),
        });
        work.operation.op_hash = hash.clone();
        work.operation.id = id.clone();
        work.stage.canonical_op_hash = hash;
        work.stage.node_id = id.clone();
        work.stage.lineage_hash = id.0.clone();
        let unit = work.units.first().unwrap().clone();
        work.stage.work = WorkKind::Selected;
        work.stage.mask =
            MaskSpec::Changes(vec![ChangedUnit { unit, positions: "selected".into(), rows: 2 }]);
        job.validate().unwrap();
        for (rows, scopes) in [(0, 0), (1, 1), (2, 2), (3, 3), (1, 2), (2, 1)] {
            let mut event: JobEvent = serde_json::from_str(receipt::EVENT).unwrap();
            let JobUpdate::Committed(receipt) = &mut event.update else { panic!() };
            receipt.node = id.clone();
            receipt.ports.get_mut("").unwrap().rows = rows;
            receipt.coverage.scopes = scopes;
            receipt.coverage.completed = scopes;
            let expected = rows == scopes && if filtered { rows <= 2 } else { rows == 2 };
            assert_eq!(
                job.accepts(&event, 3, 1),
                expected,
                "filtered={filtered} rows={rows} scopes={scopes}"
            );
        }
    }
}

#[test]
fn actor_readiness_is_exclusive_ordered_and_bound_to_the_declaration() {
    use tl_graph::{ActorSpec, Arg, CallSpec, Delivery, Projection};
    let mut assignment = job();
    assignment.task = JobTask::StartActor {
        id: "left".into(),
        spec: Box::new(ActorSpec {
            call: CallSpec { file: "ops.py".into(), symbol: "Counter".into(), ..Default::default() },
            deterministic: false,
            hints: Default::default(),
        }),
    };
    assignment.validate().unwrap();
    let ready =
        |actor: &str, address: &str| JobUpdate::ActorReady { actor: actor.into(), address: address.into() };
    let done = JobUpdate::Finished { metrics: Default::default(), failed_rows: 0, segments_root: None };
    let accepted = |sequence: u64, update: JobUpdate| {
        let event = JobEvent { lease: assignment.lease.clone(), sequence, update };
        assignment.accepts(&event, 3, sequence)
    };
    assert!(accepted(0, ready("left", "peer")));
    assert!(!accepted(0, ready("right", "peer")));
    assert!(!accepted(0, ready("left", "")));
    assert!(!accepted(1, ready("left", "peer")));
    assert!(!accepted(0, done.clone()));
    assert!(accepted(1, done));
    assert!(!accepted(1, JobUpdate::PendingUpload(ArtifactId("unexpected".into()))));
    let JobTask::StartActor { spec, .. } = &mut assignment.task else { unreachable!() };
    spec.call.constructor.insert(
        "pos:0".into(),
        Arg::List(vec![Arg::Input {
            value: Projection::Slot("slot".into()),
            domain: "row".into(),
            delivery: Delivery::Row,
        }]),
    );
    assert!(assignment.validate().is_err());
}

#[test]
fn a_file_grant_is_one_immutable_version_with_no_peer_blockers() {
    use tl_graph::{InputSpec, OpKind};
    use tl_work::{MaskSpec, RowFilter, WorkKind, WorkVolume};
    let JobTask::Execute(mut work) = job().task else { panic!() };
    work.operation = assignment::branch::numbers::input();
    work.operation.kind =
        OpKind::Input(InputSpec::External { format: "parquet".into(), uri: "points.parquet".into() });
    work.inputs.clear();
    work.stage.node_id = work.operation.id.clone();
    work.stage.lineage_hash = work.operation.id.0.clone();
    work.stage.canonical_op_hash = work.operation.op_hash.clone();
    work.stage.work = WorkKind::Source;
    work.stage.volume = WorkVolume::Dynamic { blocked_by: vec![] };
    work.units = [UnitKey::Chunk(work.dependencies.clone())].into();
    work.validate().unwrap();
    let changes: [fn(&mut tl_job::Execution); 7] = [
        |w| w.dependencies = "other".into(),
        |w| {
            w.units.insert(UnitKey::Chunk("extra".into()));
        },
        |w| w.stage.work = WorkKind::Bucketed,
        |w| w.stage.volume = WorkVolume::Dynamic { blocked_by: vec![LineageId("upstream".into())] },
        |w| w.stage.volume = WorkVolume::Exact { chunks: 1, rows_upper_bound: 4 },
        |w| w.stage.row_filter = RowFilter::OnlyFailedRows,
        |w| w.stage.mask = MaskSpec::Changes(Vec::new()),
    ];
    for (i, change) in changes.into_iter().enumerate() {
        let mut bad = work.clone();
        change(&mut bad);
        assert!(bad.validate().is_err(), "file assignment mutation {i} escaped");
    }
}
