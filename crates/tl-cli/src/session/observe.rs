use super::{Item, Observe, Operation, Path, Reply, Result, Session, invalid};

impl Session {
    pub async fn observe(
        &self,
        branch: String,
        run: Option<tl_run::RunId>,
        mode: Observe,
        emit: impl FnMut(&tl_api::RunInfo) -> Result<()>,
    ) -> Result<tl_api::RunInfo> {
        self.follow(None, branch, run, mode, emit).await
    }

    /// Reopen only an identified read subscription. Never repeat admission,
    /// infer a new latest run or reconnect on an explicit owner error.
    pub(crate) async fn follow(
        &self,
        remote: Option<&Path>,
        branch: String,
        run: Option<tl_run::RunId>,
        mode: Observe,
        mut emit: impl FnMut(&tl_api::RunInfo) -> Result<()>,
    ) -> Result<tl_api::RunInfo> {
        let start = tokio::time::Instant::now();
        let subscribe = |id, mode| Operation::Observe { branch: branch.clone(), run: id, mode };
        let mut responses = self.request(subscribe(run.clone(), mode)).await?;
        let mut last: Option<Box<tl_api::RunInfo>> = None;
        let mut reconnect = remote.filter(|_| self.hosted && !matches!(mode, Observe::Once));
        let mut resumed = false;
        let mut connection = None;
        loop {
            let item = match responses.next().await {
                Ok(Some(item)) => item,
                Ok(None) => break,
                Err(error @ tl_core::Error::Runtime(_))
                    if responses.lane.is_some() && reconnect.is_some() =>
                {
                    let id =
                        last.as_ref().map(|r| r.progress.run.clone()).or_else(|| run.clone()).ok_or(error)?;
                    let next =
                        connection.insert(Self::connect_in(reconnect.take().unwrap(), None, None).await?);
                    if next.store != self.store {
                        return Err(invalid("observer reconnected to a different store"));
                    }
                    let remaining = match mode {
                        Observe::Wait { timeout_ms: Some(ms) } => Observe::Wait {
                            timeout_ms: Some(ms.saturating_sub(start.elapsed().as_millis() as u64)),
                        },
                        _ => mode,
                    };
                    responses = next.request(subscribe(Some(id), remaining)).await?;
                    resumed = true;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let Item::Control(Reply::Run(info)) = item else {
                return Err(invalid("unexpected run observation"));
            };
            if std::mem::take(&mut resumed)
                && let Some(previous) = &last
                && previous.progress == info.progress
            {
                // A fresh watch begins with the owner's current snapshot.
                continue;
            }
            if run.as_ref().is_some_and(|id| *id != info.progress.run)
                || last.as_ref().is_some_and(|prev| {
                    !matches!(mode, Observe::Watch)
                        || prev.progress.run != info.progress.run
                        || prev.progress.state.terminal()
                        || prev.progress.sequence >= info.progress.sequence
                })
            {
                return Err(invalid("out of order run observation"));
            }
            emit(&info)?;
            last = Some(info);
        }
        let info = last.ok_or_else(|| invalid("missing run observation"))?;
        if matches!(mode, Observe::Watch | Observe::Wait { timeout_ms: None })
            && !info.progress.state.terminal()
        {
            return Err(invalid("run observation ended before completion"));
        }
        Ok(*info)
    }
}
