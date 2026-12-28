use super::{Observe, Port, Reply, Result, runtime, watch};
use tl_api::Resources;

pub(super) fn sample(
    mut info: tl_api::RunInfo,
    resources: impl FnOnce() -> Result<Resources>,
) -> Result<tl_api::RunInfo> {
    if let Some(progress) = &mut info.live {
        progress.nodes = resources()?.nodes;
        info.progress.prefetched_rows = progress
            .nodes
            .values()
            .filter_map(|node| node.usage.input_rows.get(&info.progress.run))
            .copied()
            .fold(0, u64::saturating_add);
    }
    Ok(info)
}

pub(super) async fn observe(
    port: Port<'_>,
    mut updates: watch::Receiver<tl_api::RunInfo>,
    mode: Observe,
    resources: impl Fn() -> Result<Resources> + Send,
) -> Result<()> {
    if let Observe::Wait { timeout_ms } = mode {
        let terminal = updates.wait_for(|info| info.progress.state.terminal());
        match timeout_ms {
            Some(ms) => {
                if let Ok(result) = tokio::time::timeout(std::time::Duration::from_millis(ms), terminal).await
                {
                    drop(result.map_err(runtime)?);
                }
            }
            None => drop(terminal.await.map_err(runtime)?),
        }
        // Snapshot again on deadline so a concurrent terminal value wins.
    }
    loop {
        let info = sample(updates.borrow_and_update().clone(), &resources)?;
        let follow = matches!(mode, Observe::Watch) && !info.progress.state.terminal();
        port.send(Reply::Run(Box::new(info))).await?;
        if !follow {
            return Ok(());
        }
        updates.changed().await.map_err(runtime)?;
    }
}
