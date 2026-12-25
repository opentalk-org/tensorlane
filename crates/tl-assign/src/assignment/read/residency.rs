//! Derive worker disk residency from `PersistMode`, upgrading any read of a
//! `PersistMode::Disk` producer to `pin` even for non-disk consumers.
use crate::assignment::read::*;
use tl_graph::PersistMode;
use tl_pack::Residency;

impl<S> JobAccess<S> {
    pub fn pin_disk_inputs(
        &mut self,
        op: &OpNode,
        producer: impl Fn(&tl_graph::NodeId) -> Option<PersistMode>,
    ) {
        for (slot, input) in &op.inputs {
            if producer(&input.node) == Some(PersistMode::Disk) {
                if let Some(bound) = self.slots.get_mut(slot) {
                    bound.pin = true;
                }
                self.pin_blobs = true;
            }
        }
    }

    pub(super) fn pinned_roots(&self) -> tl_core::Set<Hash> {
        self.slots.values().filter(|input| input.pin).map(|input| input.root.content.clone()).collect()
    }

    pub(crate) fn read_store(&self, pin: bool) -> Owner<S>
    where
        Owner<S>: Clone,
    {
        let mut store = self.store.clone();
        if pin {
            store.set_residency(Residency::from_persist(PersistMode::Disk));
        }
        store
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use tl_graph::{ComputeShape, Field, InputRef, LineageId, OpKind, Runtime, TypeSpec, lineage};
    use tl_pack::Scoped;
    use tl_storage::Local;

    #[tokio::test]
    async fn producer_disk_upgrades_local_and_remote_residency_to_pin() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let (local, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
        let store = Owner::create(dir.path().join("catalog"), local)?;
        let schema = vec![Field::new("id", TypeSpec::Int), Field::new("v", TypeSpec::Int)];
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            ("v", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
        ])
        .unwrap();
        let disk_id = LineageId("disk-producer".into());
        let auto_id = LineageId("auto-producer".into());
        let disk_root = tl_table::tables(&store).ingest(&disk_id, &schema, &batch).await?;
        let auto_batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            ("v", Arc::new(Int64Array::from(vec![100, 200])) as ArrayRef),
        ])
        .unwrap();
        let auto_root = tl_table::tables(&store).aligned(&disk_root, &schema, &auto_batch).await?;
        let disk_tbl = ResolvedTable { ready: None, root: Some(disk_root.clone()), schema: schema.clone() };
        let auto_tbl = ResolvedTable { ready: None, root: Some(auto_root.clone()), schema: schema.clone() };

        let head = store.head("main")?;
        let git = tl_run::GitRun {
            run_id: "residency-check".into(),
            git_sha: "a".repeat(40),
            ..Default::default()
        };
        store.write(|tx, f| {
            tl_owner::check_head(tx, f, &head)?;
            let run = tl_owner::Run::register(tx, &head, &git, head.expected.clone())?;
            tx.save(tl_db::Relation::Authority, &format!("active:{}", git.run_id), &[])?;
            tx.put(tl_db::Relation::Run, &git.run_id, &run)
        })?;
        for consumer_mode in
            [PersistMode::Ephemeral, PersistMode::Auto, PersistMode::Stored, PersistMode::Disk]
        {
            let inputs = Map::from([
                ("row".into(), InputRef { node: disk_id.clone(), port: None, column: Some(0) }),
                ("side".into(), InputRef { node: auto_id.clone(), port: None, column: Some(1) }),
            ]);
            let op = OpNode {
                id: lineage("consumer", &inputs),
                op_hash: "consumer".into(),
                kind: OpKind::Compute {
                    shape: ComputeShape::Map1To1,
                    runtime: Runtime::Python,
                    call: Default::default(),
                },
                inputs,
                outputs: Map::from([(String::new(), schema.clone())]),
                actors: vec![],
                persist: consumer_mode,
                hints: Map::new(),
            };
            let (_grant, mut access) = JobAccess::grant(
                store.clone(),
                &head,
                &git.run_id,
                &op,
                &UnitKey::Chunk(disk_root.content.clone()),
                |slot| match slot {
                    "row" => Some(&disk_tbl),
                    "side" => Some(&auto_tbl),
                    _ => None,
                },
                None,
            )?;
            access.pin_disk_inputs(&op, |id| {
                if id == &disk_id {
                    Some(PersistMode::Disk)
                } else if id == &auto_id {
                    Some(PersistMode::Auto)
                } else {
                    None
                }
            });

            // Local JobAccess: disk producer slot reads with pin=Some(true), auto slot keeps consumer's mode.
            let expected_own = Residency::from_persist(consumer_mode);
            assert_eq!(access.store.payloads().residency().mode, expected_own);
            assert!(access.slots["row"].pin);
            assert!(!access.slots["side"].pin);
            assert_eq!(access.read_store(access.slots["row"].pin).payloads().residency().mode, Some(true));
            assert_eq!(access.read_store(access.slots["side"].pin).payloads().residency().mode, expected_own);
            assert_eq!(access.read_store(access.pin_blobs).payloads().residency().mode, Some(true));

            // Hosted RemoteInputs: disk producer's grants pin even when consumer is Ephemeral/Auto/Stored.
            let mut remote = access.remote_inputs()?;
            remote.inputs.residency(store.store(), &op)?;
            assert_eq!(remote.inputs.disk.as_ref().and_then(|r| r.mode), expected_own);
            assert_eq!(remote.inputs.blob_disk.as_ref().and_then(|r| r.mode), Some(true));
            let mut saw_disk = false;
            let mut saw_auto = false;
            for (root, grant) in remote.inputs.grants.root_columns() {
                let got = grant.disk.as_ref().and_then(|r| r.mode);
                if root == &disk_root.content {
                    assert_eq!(got, Some(true));
                    saw_disk = true;
                } else if root == &auto_root.content {
                    assert_eq!(got, expected_own);
                    saw_auto = true;
                }
            }
            assert!(saw_disk && saw_auto);
        }
        Ok(())
    }
}
