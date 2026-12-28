//! Relay a hosted SQL slice to one trusted joined node. The destination
//! writer grants one block at a time and the source assignment stays signed.
use super::*;
use std::io::{Seek, SeekFrom};

impl Nodes {
    /// Copy one scoped pack on a trusted node. Neither owner sees the bytes.
    pub(crate) async fn repack(&self, copy: tl_pack::PackCopy) -> Result<Option<String>> {
        self.maintenance(tl_stream::RemoteTask::Repack(copy)).await
    }

    pub(crate) async fn slice<S: tl_storage::ObjectStore>(
        &self,
        job: &QueryAssignment<(impl serde::Serialize, impl serde::Serialize, tl_store::IssuedGrants)>,
        mut writer: tl_store::SliceWriter<S>,
    ) -> Result<tl_store::SliceWriter<S>> {
        let catalog = job.request.2.reads.catalog_file()?;
        let (_, _, mut lease) = self.trusted().await?;
        let lane =
            &lease.guard.as_ref().and_then(|g| g.as_ref()).ok_or_else(|| runtime("lost slice slot"))?.lane;
        let exchange = async {
            let mut header = vec![b'S'];
            serde_json::to_writer(&mut header, job).map_err(runtime)?;
            if header.len() > 1 << 20 {
                return Err(invalid("slice assignment exceeds frame budget"));
            }
            lane.send(Payload::Bytes(header.into())).await?;
            if let Some((mut file, length)) = catalog {
                file.seek(SeekFrom::Start(0)).map_err(runtime)?;
                send_pack(lane, file, length).await?;
            }
            writer.open(receive(lane).await??)?;
            while let Some(info) = receive::<Option<tl_store::ReceivedBlock>>(lane).await?? {
                send(lane, &writer.reserve(info)?).await?;
                writer.accept(receive(lane).await??).await?;
            }
            receive::<()>(lane).await??;
            Ok(writer)
        };
        let writer = tokio::select! {
            _ = lease.online.closed() => return Err(runtime("slice worker disconnected")),
            result = timeout(Duration::from_secs(900), exchange) => {
                result.map_err(|_| runtime("slice grant expired"))??
            }
        };
        lease.guard.take();
        Ok(writer)
    }
}
