//! One worker from end to end: local admission, a fused chain, shared memory between processes and the loss
//! of an owner.
mod support;

use std::sync::Arc;

use bytes::Bytes;
use support::{Numbers, Stuck, by_row, compute, config, fixture, soon, table, target, unit, write};
use tl_graph::{ComputeShape, PersistMode, Runtime};
use tl_mesh::{Credit, LocalTransport, UnixTransport};
use tl_worker::{AdmissionBudget, FusedStage, Operator, Worker, WorkerConfig};

#[tokio::test]
async fn worker_admission_fusion_local_transport_and_owner_loss() {
    let budget = AdmissionBudget {
        cpu_millis: 4_000,
        ram_bytes: 8 << 30,
        gpu_millis: 1_000,
        vram_bytes: 16 << 30,
        disk_bytes: 64 << 30,
    };
    let fixture = fixture(WorkerConfig { budget, ..config() });
    let worker = fixture.worker.clone();
    assert!(worker.admit(&AdmissionBudget {
        cpu_millis: 2_000,
        ram_bytes: 4 << 30,
        gpu_millis: 500,
        vram_bytes: 8 << 30,
        disk_bytes: 4 << 30
    }));
    assert!(!worker.admit(&AdmissionBudget { gpu_millis: 2_000, ..AdmissionBudget::default() }));

    let (near, far) = UnixTransport::pair().unwrap();
    let window = Credit { frames: 4, bytes: 1 << 20 };
    let (near, far) = (UnixTransport::new(near, window).unwrap(), UnixTransport::new(far, window).unwrap());
    near.send_memfd("py-0", Bytes::from_static(b"arrow-batch")).await.unwrap();
    assert_eq!(soon(far.recv_memfd("py-0")).await.unwrap(), Bytes::from_static(b"arrow-batch"));
    near.send_cuda_ipc("gpu-0", &[7; 64]).await.unwrap();
    assert_eq!(soon(far.recv_cuda_ipc("gpu-0")).await.unwrap(), [7; 64]);

    let root = write(&fixture.store, 0..10).await;
    let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
    for (name, source) in [("n1", "numbers"), ("n2", "n1"), ("stuck", "numbers")] {
        let (root, started) = (root.clone(), started.clone());
        fixture.stages.add(name, move || {
            let mut spec = by_row(compute(name, source, ComputeShape::Map1To1, Runtime::Rust), 10);
            if source == "numbers" {
                spec.inputs.insert(target("numbers"), table(&root, 0..10));
            }
            spec.operator = match name {
                "stuck" => Some(Operator::Local(Arc::new(Stuck(started.clone())))),
                _ => Numbers::new(|x| Ok(vec![x + 1])).operator(),
            };
            spec
        });
    }
    let fused = FusedStage {
        stages: vec![unit("run-1", "n1", PersistMode::Ephemeral), unit("run-1", "n2", PersistMode::Stored)],
        micro_batch_rows: 4_096,
        micro_batch_bytes: 16 << 20,
    };
    let receipts = soon(worker.execute_fused(fused)).await.unwrap();
    assert_eq!(receipts.len(), 2);
    assert!(!receipts[0].durable, "temp stage must stay non-durable");
    assert!(receipts[1].durable, "store stage must be durable");
    assert_eq!(fixture.read(&receipts[1]).await, (2..12).collect::<Vec<_>>());
    assert_eq!(worker.metrics().fused_batches, 1);

    let running = ["first", "second"].map(|stage| {
        let mut unit = unit("run-1", "stuck", PersistMode::Ephemeral);
        unit.stage = stage.into();
        let worker = worker.clone();
        tokio::spawn(async move { worker.execute_unit(unit).await })
    });
    for _ in &running {
        soon(starts.recv()).await.unwrap();
    }
    assert_eq!(soon(worker.on_owner_heartbeat_lost("run-1")).await.unwrap(), 2);
    assert_eq!(worker.admission().available(), budget);
    for unit in running {
        assert!(soon(unit).await.unwrap().is_err());
    }
}
