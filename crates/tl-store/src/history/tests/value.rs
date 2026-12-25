//! A value hit must never outlive the artifacts it rebinds: reclamation
//! before the lookup is a miss, and reclamation before the publication
//! fence closes the run without advancing the branch.
use super::*;
use crate::PublicationStore;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use std::sync::Arc;
use tl_catalog::{NodePlanState, Projection, ResolvedNode, ResolvedTable};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputRef, LineageId, OpKind, PersistMode, Runtime, Schema,
    TypeSpec, lineage,
};
use tl_history::Certificate;
use tl_owner::{CommitManifest, Publication};
use tl_pack::Location;
use tl_run::GitRun;
use tl_storage::Local;

const KEY: &str = "equal consumed values";

fn schema() -> Schema {
    let mut key = Field::new("id", TypeSpec::Int);
    key.key = true;
    vec![key, Field::new("v", TypeSpec::Int)]
}

fn batch(values: [i64; 2]) -> RecordBatch {
    let array = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
    RecordBatch::try_from_iter([("id", array(vec![1, 2])), ("v", array(values.to_vec()))]).unwrap()
}

fn git(run: &str) -> GitRun {
    let git_sha = tl_core::digest("git-fixture", [run])[..40].into();
    GitRun { run_id: run.into(), git_sha, ..Default::default() }
}

fn operation(source: &LineageId) -> OpNode {
    let row = InputRef { node: source.clone(), ..Default::default() };
    let inputs = Map::from([("pos:0".into(), row.at(1)), ("row".into(), row)]);
    let mut call = CallSpec::default();
    let value = tl_graph::Projection::Slot("pos:0".into());
    call.args.insert("pos:0".into(), Arg::Input { domain: "row".into(), value, delivery: Delivery::Row });
    let op_hash = "double".to_owned();
    OpNode {
        id: lineage(&op_hash, &inputs),
        kind: OpKind::Compute {
            shape: ComputeShape::Map1To1,
            runtime: Runtime::Python,
            call: Box::new(call),
        },
        inputs,
        actors: vec![],
        outputs: Map::from([("".into(), schema())]),
        op_hash,
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}

/// An earlier execution over different upstream lineage with equal values,
/// indexed by value key, and a published source the next run consumes.
struct Fixture {
    _dir: tempfile::TempDir,
    store: Store<Local>,
    driver: TableRoot,
    op: OpNode,
    earlier: Hash,
}

async fn fixture() -> Result<Fixture> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Store::create(dir.path().join("catalog"), objects)?;
    let source = LineageId("source".into());
    let driver = store.tables().ingest(&source, &schema(), &batch([3, 4])).await?;
    store.history().put_source(&store.head("main")?, &source, &driver)?;
    let parent = store.tables().ingest(&LineageId("earlier".into()), &schema(), &batch([3, 4])).await?;
    let op = operation(&source);
    let result = store.tables().aligned(&parent, &schema(), &batch([6, 8])).await?;
    let earlier = store.seal(&op, "earlier lineage", Map::from([(String::new(), result)]), 2)?.execution;
    let authorization = store.head("main")?.authorization;
    store.owner.write(|tx, _| record(tx, &authorization, KEY, &op.id, &earlier))?;
    Ok(Fixture { _dir: dir, store, driver, op, earlier })
}

impl Fixture {
    fn dependencies(&self) -> Result<Hash> {
        let root = &self.driver;
        Projection::fingerprint(
            &self.op.id,
            Projection::ordered_domains(&self.op),
            Projection::slots(&self.op),
            |_, _, _| Some(Projection { ready: None, snapshot: &root.content, root: Some(root) }),
            None,
        )
    }

    fn reuse(&self, run: &str) -> Result<Option<Completion>> {
        self.store.begin_run(&self.store.head("main")?, &git(run), None, Some(("plan", 0)))?;
        self.store.rebind_value(run, &self.op, &self.dependencies()?, KEY, &self.driver)
    }

    /// Delete one payload artifact of the earlier result, as a failed read
    /// or a reclamation would, through the store's own loss path.
    fn lose_payload(&self) -> Result<()> {
        let location: Location = self.store.owner.read(|tx, fence| {
            let saved = Certificate::by_execution(tx, fence, &self.op.id, &self.earlier)?;
            let table = tl_table::Table::open(tx, &saved.proof.ports[""].content)?;
            let (ids, _) = table.direct_artifacts(tx, tl_table::Extents::Block(0))?;
            tl_owner::payload_location(tx, ids.first().expect("stored column"))
        })?;
        self.store.owner.lost(&location)
    }

    fn manifest(&self, run: &str, proof: &Completion) -> Result<CommitManifest> {
        let head = self.store.head("main")?;
        let mut nodes = self.store.history().snapshot("main")?.nodes;
        let root = proof.ports[""].clone();
        let table = ResolvedTable { ready: None, root: Some(root), schema: schema() };
        nodes.insert(
            self.op.id.clone(),
            ResolvedNode {
                lineage_hash: self.op.id.0.clone(),
                canonical_op_hash: self.op.op_hash.clone(),
                execution: Some(proof.execution.clone()),
                snapshot_hash: self.dependencies()?,
                state: NodePlanState::Completed,
                tables: Map::from([(String::new(), table)]),
                ..Default::default()
            },
        );
        Ok(CommitManifest {
            nodes,
            ops: Map::from([(self.op.id.clone(), self.op.op_hash.clone())]),
            targets: vec![tl_graph::TargetPort { node: self.op.id.clone(), port: None }],
            git: git(run),
            parent: head.expected,
            eviction_epoch: head.eviction_epoch,
            branch: "main".into(),
            status: "complete".into(),
            ..Default::default()
        })
    }
}

#[tokio::test]
async fn equal_values_rebind_and_publish_while_retained() -> Result<()> {
    let f = fixture().await?;
    let head = f.store.head("main")?;
    let proof = f.reuse("hit")?.expect("retained equal values must rebind");
    assert_ne!(proof.execution, f.earlier);
    let published = f.store.publish(head, f.manifest("hit", &proof)?).await?;
    assert!(matches!(published, Publication::Advanced(_)));
    Ok(())
}

#[tokio::test]
async fn withdrawn_execution_is_not_reused() -> Result<()> {
    let f = fixture().await?;
    // Withdrawal keeps the bytes but retires the cached output.
    f.store.collector().evict(&f.earlier, "", f.store.head("main")?.eviction_epoch)?;
    assert!(f.reuse("withdrawn")?.is_none(), "reused a withdrawn execution");
    // The stale index entry is dropped, so later lookups cost nothing.
    let authorization = f.store.head("main")?.authorization;
    let scope = path(&authorization, KEY);
    assert!(f.store.owner.read(|tx, _| tx.get::<Entry>(Relation::ValueScope, &scope))?.is_none());
    Ok(())
}

#[tokio::test]
async fn deleted_payload_is_not_reused() -> Result<()> {
    let f = fixture().await?;
    f.lose_payload()?;
    assert!(f.reuse("deleted")?.is_none(), "reused a deleted payload");
    Ok(())
}

#[tokio::test]
async fn reclamation_between_lookup_and_fence_rejects_publication() -> Result<()> {
    for withdraw in [false, true] {
        let f = fixture().await?;
        let head = f.store.head("main")?;
        let proof = f.reuse("raced")?.expect("retained equal values must rebind");
        let manifest = f.manifest("raced", &proof)?;
        if withdraw {
            f.store.collector().evict(&f.earlier, "", head.eviction_epoch)?;
        } else {
            f.lose_payload()?;
        }
        let outcome = f.store.publish(head.clone(), manifest).await?;
        assert!(matches!(outcome, Publication::FailedRef { .. }), "published a reclaimed reuse: {outcome:?}");
        let now = f.store.head("main")?;
        assert_eq!(now.expected, head.expected, "advanced the branch over a reclaimed reuse");
        assert!(now.eviction_epoch > head.eviction_epoch);
        // The next run recomputes instead of reusing the reclaimed result.
        assert!(f.reuse("retry")?.is_none());
    }
    Ok(())
}
