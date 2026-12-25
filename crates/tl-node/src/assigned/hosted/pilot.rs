//! Cold-start `PersistMode::Auto` pilot sampling for joined workers.
use super::*;
use std::sync::atomic::AtomicBool;

pub(super) struct Auto {
    pub(super) pricing: Option<tl_run::CostPricing>,
    pub(super) blob_temp: Arc<AtomicBool>,
    pub(super) transient: AtomicBool,
    pub(super) own_blob_bytes: Arc<AtomicU64>,
}

impl Auto {
    pub(super) fn new(op: &tl_graph::OpNode, pricing: Option<tl_run::CostPricing>) -> Self {
        let ephemeral = op.persist == tl_graph::PersistMode::Ephemeral;
        Self {
            blob_temp: Arc::new(AtomicBool::new(ephemeral || pricing.is_some())),
            transient: AtomicBool::new(ephemeral),
            pricing,
            own_blob_bytes: Arc::new(AtomicU64::default()),
        }
    }

    pub(super) fn is_transient(&self) -> bool {
        self.transient.load(Ordering::Acquire)
    }

    pub(super) fn dropped(&self) -> bool {
        self.pricing.is_some() && self.is_transient()
    }

    pub(super) fn own_blob_bytes(&self) -> u64 {
        self.own_blob_bytes.load(Ordering::Relaxed)
    }

    pub(super) fn wrap<'a>(
        &'a self,
        lane: &'a Lane<'a>,
        blobs: tl_pack::WorkerBlobs<'a>,
        batches: BoxStream<'a, Result<RecordBatch>>,
    ) -> BoxStream<'a, Result<RecordBatch>> {
        let Some(pricing) = self.pricing.clone() else { return batches };
        tl_stream::drive_pilot(
            batches,
            tl_stream::PilotHooks {
                pricing,
                blob_temp: self.blob_temp.clone(),
                wait_ns: super::super::activity::wait_ns,
                on_drop: move |samples| async move {
                    let _guard = lane.exchange.lock().await;
                    let mut packet = vec![b'P'];
                    serde_json::to_writer(&mut packet, &samples).map_err(runtime)?;
                    lane.stream.send(Payload::Bytes(packet.into())).await?;
                    self.transient.store(true, Ordering::Release);
                    Ok(())
                },
                blobs: Some(blobs),
            },
        )
    }
}
