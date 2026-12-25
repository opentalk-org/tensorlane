//! Apply a hosted edit on one trusted joined node. The owner plans each
//! block and grants its upload; the node rewrites the rows.
use super::*;

impl Nodes {
    pub(crate) async fn edit<S: tl_storage::ObjectStore + Clone + 'static>(
        &self,
        input: tl_stream::EditInput,
        mut writer: tl_store::EditWriter<S>,
        may_store: impl FnOnce(Vec<&tl_core::Hash>) -> Result<()>,
    ) -> Result<(tl_store::EditGrant<S>, u64)> {
        let (_, _, mut lease) = self.trusted().await?;
        let lane =
            &lease.guard.as_ref().and_then(|g| g.as_ref()).ok_or_else(|| runtime("lost edit slot"))?.lane;
        send(lane, &tl_stream::RemoteTask::Edit(Box::new(input))).await?;
        let mut blobs = writer.blobs();
        let (rows, keys, files, stored): (_, _, _, Vec<_>) =
            next_output(lane, &mut blobs, None, true, None).await??;
        may_store(stored.iter().map(|(hash, _)| hash).collect())?;
        writer.plan(rows, keys, files, stored, &mut blobs)?;
        loop {
            let block = writer.next_block(&mut blobs)?;
            send(lane, &block).await?;
            if block.is_none() {
                break;
            }
            let (changes, mut info): (tl_stream::EditChanges, Option<tl_store::ReceivedBlock>) =
                next_output(lane, &mut blobs, None, true, None).await??;
            if let Some(info) = &mut info {
                blobs.authorize(info, true)?;
            }
            if let Some(grant) = writer.reserve(changes, info)? {
                send(lane, &grant).await?;
                writer.accept(receive(lane).await??).await?;
            }
        }
        receive::<()>(lane).await??;
        lease.guard.take();
        Ok((writer.advance()?, rows))
    }
}
