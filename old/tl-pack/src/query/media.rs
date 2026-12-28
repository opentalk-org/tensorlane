//! A SQL expression can manufacture arbitrary binary values. Only
//! descriptors from the exact signed projected input can leave this node.
use super::*;
use std::sync::{Arc, Mutex};
use tl_core::{Set, runtime};

/// The descriptors a receiver's media scans have read. It starts empty and
/// belongs to the receiver: no assignment can fill it.
#[derive(Clone, Default)]
pub struct Observed(Arc<Mutex<Set<[u8; 52]>>>);

impl Observed {
    pub(super) fn record(
        &self,
        rows: BoxStream<'static, Result<RecordBatch>>,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        let observed = self.0.clone();
        rows.map(move |next| {
            let batch = next?;
            let mut observed = observed.lock().map_err(runtime)?;
            for data in batch.columns().iter().flat_map(tl_columns::visible_blobs) {
                observed.insert(data.try_into().map_err(|_| Error::PlanStale)?);
                if observed.len() > 65536 {
                    return Err(invalid("media grant limit exceeded"));
                }
            }
            Ok(batch)
        })
        .boxed()
    }

    /// Rejects a descriptor in the output of `grants` that no scan of them
    /// read. Without a media grant no scan yields descriptors at all.
    pub fn check(&self, grants: &QueryGrants) -> impl Fn(&RecordBatch) -> Result<()> + use<> {
        let observed = grants.media.then(|| self.0.clone());
        move |batch| {
            if let Some(observed) = &observed {
                let observed = observed.lock().map_err(runtime)?;
                for data in batch.columns().iter().flat_map(tl_columns::visible_blobs) {
                    if !observed.contains(data) {
                        return Err(Error::PermissionDenied("media outside projection".into()));
                    }
                }
            }
            Ok(())
        }
    }
}

#[tokio::test]
async fn media_requires_a_descriptor_seen_in_a_projected_batch() {
    let grants = QueryGrants { media: true, ..Default::default() };
    let observed = Observed::default();
    let check = observed.check(&grants);
    let value = [4u8; 52];
    let column = arrow_array::FixedSizeBinaryArray::try_from_iter([value].into_iter()).unwrap();
    let batch = RecordBatch::try_from_iter([("audio", Arc::new(column) as arrow_array::ArrayRef)]).unwrap();
    assert!(matches!(check(&batch), Err(Error::PermissionDenied(_))));
    let mut scan = observed.record(stream::iter([Ok(batch.clone())]).boxed());
    scan.try_next().await.unwrap().unwrap();
    check(&batch).unwrap();
}
