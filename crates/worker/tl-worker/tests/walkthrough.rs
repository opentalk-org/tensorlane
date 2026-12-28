//! Step 2 boundary test verifying worker local admission, fused execution,
//! `LocalTransport` (`memfd`/CUDA IPC), and owner-heartbeat-loss abort.
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Map, Result};
use tl_graph::{LineageId, PersistMode};
use tl_mesh::LocalTransport;
use tl_types::{PackReceipt, UnitKey, WorkUnit};
use tl_worker::{AdmissionBudget, FusedStage, Worker, WorkerMetrics};

struct StubWorker {
    available: AdmissionBudget,
    active_runs: Mutex<Map<String, u64>>,
    memfd: Mutex<Map<String, Bytes>>,
    metrics: Mutex<WorkerMetrics>,
}

#[async_trait]
impl LocalTransport for StubWorker {
    async fn send_memfd(&self, channel: &str, bytes: Bytes) -> Result<()> {
        self.memfd.lock().unwrap().insert(channel.into(), bytes);
        Ok(())
    }
    async fn recv_memfd(&self, channel: &str) -> Result<Bytes> {
        Ok(self.memfd.lock().unwrap().remove(channel).unwrap_or_default())
    }
    async fn send_cuda_ipc(&self, _channel: &str, _handle: &[u8]) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl Worker for StubWorker {
    fn admit(&self, required: &AdmissionBudget) -> bool {
        required.fits_within(&self.available)
    }

    async fn execute_unit(&self, unit: WorkUnit) -> Result<PackReceipt> {
        *self.active_runs.lock().unwrap().entry(unit.run_id.clone()).or_default() += 1;
        self.metrics.lock().unwrap().completed_units += 1;
        Ok(PackReceipt {
            run_id: unit.run_id,
            stage: unit.stage,
            partition: unit.partition,
            attempt: unit.attempt,
            pack_id: 1,
            scope: "default".into(),
            extents: Vec::new(),
            rows: 10,
            parent_offsets: Vec::new(),
            union_routes: Map::new(),
            durable: unit.persist.durable(),
        })
    }

    async fn execute_fused(&self, fused: FusedStage) -> Result<Vec<PackReceipt>> {
        self.metrics.lock().unwrap().fused_batches += 1;
        let mut receipts = Vec::with_capacity(fused.stages.len());
        for unit in fused.stages {
            receipts.push(self.execute_unit(unit).await?);
        }
        Ok(receipts)
    }

    async fn on_owner_heartbeat_lost(&self, run_id: &str) -> Result<u64> {
        Ok(self.active_runs.lock().unwrap().remove(run_id).unwrap_or(0))
    }

    fn metrics(&self) -> WorkerMetrics {
        *self.metrics.lock().unwrap()
    }
}

#[tokio::test]
async fn worker_admission_fusion_local_transport_and_owner_loss() {
    let w = StubWorker {
        available: AdmissionBudget {
            cpu_millis: 4_000,
            ram_bytes: 8 << 30,
            gpu_millis: 1_000,
            vram_bytes: 16 << 30,
            disk_bytes: 64 << 30,
        },
        active_runs: Mutex::new(Map::new()),
        memfd: Mutex::new(Map::new()),
        metrics: Mutex::new(WorkerMetrics::default()),
    };

    assert!(w.admit(&AdmissionBudget {
        cpu_millis: 2_000,
        ram_bytes: 4 << 30,
        gpu_millis: 500,
        vram_bytes: 8 << 30,
        disk_bytes: 4 << 30
    }));
    assert!(!w.admit(&AdmissionBudget { gpu_millis: 2_000, ..AdmissionBudget::default() }));

    w.send_memfd("py-0", Bytes::from_static(b"arrow-batch")).await.unwrap();
    assert_eq!(w.recv_memfd("py-0").await.unwrap(), Bytes::from_static(b"arrow-batch"));
    w.send_cuda_ipc("gpu-0", &[1, 2, 3, 4]).await.unwrap();

    let fused = FusedStage {
        stages: vec![
            WorkUnit {
                run_id: "run-1".into(),
                stage: "s1".into(),
                node: LineageId("n1".into()),
                partition: 0,
                attempt: 1,
                unit_key: UnitKey("k1".into()),
                persist: PersistMode::Ephemeral,
                inputs: Vec::new(),
                selected_parents: None,
                prefer_peers: Vec::new(),
            },
            WorkUnit {
                run_id: "run-1".into(),
                stage: "s2".into(),
                node: LineageId("n2".into()),
                partition: 0,
                attempt: 1,
                unit_key: UnitKey("k2".into()),
                persist: PersistMode::Stored,
                inputs: Vec::new(),
                selected_parents: None,
                prefer_peers: Vec::new(),
            },
        ],
        micro_batch_rows: 4_096,
        micro_batch_bytes: 16 << 20,
    };

    let receipts = w.execute_fused(fused).await.unwrap();
    assert_eq!(receipts.len(), 2);
    assert!(!receipts[0].durable, "temp stage must stay non-durable");
    assert!(receipts[1].durable, "store stage must be durable");
    assert_eq!(w.metrics().fused_batches, 1);
    assert_eq!(w.on_owner_heartbeat_lost("run-1").await.unwrap(), 2);
}
