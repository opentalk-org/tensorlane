//! One SQL stream per reservation. Transfer orders carry only scoped
//! digests. The coordinator relays ordered result frames unchanged.
use super::*;

fn tagged<Q>(job: &QueryAssignment<Q>) -> QueryAssignment<tl_job::QueryTask<&Q, ()>> {
    QueryAssignment {
        id: job.id.clone(),
        expires_at_s: job.expires_at_s,
        request: tl_job::QueryTask::Query(&job.request),
    }
}

impl Nodes {
    pub(crate) fn dispatch_task(
        &self,
        job: &QueryAssignment<tl_job::QueryTask<impl serde::Serialize + Sync, impl serde::Serialize + Sync>>,
    ) -> Result<mpsc::Receiver<Payload>> {
        self.route(job, false, None, None)
    }

    fn route(
        &self,
        job: &QueryAssignment<impl serde::Serialize>,
        trusted: bool,
        pack: CatalogPack,
        pages: Option<tl_pack::Pager>,
    ) -> Result<mpsc::Receiver<Payload>> {
        let slot = self
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|w| !trusted || w.trusted)
            .find_map(|w| w.query.clone().try_reserve_owned().ok())
            .ok_or_else(|| runtime("no available eligible SQL node"))?;
        Self::submit_task(slot, job, pack, pages)
    }

    /// Lets a query return the files its rows name, if a node may read them.
    pub(crate) fn enable_media(&self, grants: &mut tl_store::IssuedGrants) {
        if self.0.lock().unwrap().iter().any(|w| w.trusted) {
            grants.enable_media();
        }
    }

    /// The diagnostic uses a node's authenticated control lane once per
    /// explicit request. An occupied node can omit the inventory.
    pub(crate) async fn diagnose(&self, state: &mut tl_api::Resources) -> Result<()> {
        use futures::{StreamExt, TryStreamExt};
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(runtime)?;
        let targets = self
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|w| state.nodes.contains_key(&w.id))
            .map(|w| (w.id.clone(), w.query.clone()))
            .collect::<Vec<_>>();
        let mut reports = futures::stream::iter(targets)
            .map(|(id, query)| async move {
                let Ok(slot) = query.try_reserve_owned() else { return Ok::<_, tl_core::Error>((id, None)) };
                let job = QueryAssignment {
                    id: crate::identity::token()?,
                    expires_at_s: now.as_secs() + 30,
                    request: tl_job::QueryTask::<(), ()>::Doctor,
                };
                let frames = Self::submit_task(slot, &job, None, None)?;
                let Ok(reply) = timeout(Duration::from_secs(10), Self::small_reply(&job.id, frames)).await
                else {
                    return Ok((id, None));
                };
                let cache =
                    serde_json::from_slice(&reply?).map_err(|_| invalid("invalid build inventory"))?;
                Ok((id, Some(cache)))
            })
            .buffer_unordered(8);
        while let Some((id, cache)) = reports.try_next().await? {
            state.nodes.get_mut(&id).ok_or(tl_core::Error::PlanStale)?.usage.build_cache = cache;
        }
        Ok(())
    }

    pub(super) async fn small_reply(
        expected: &str,
        mut frames: mpsc::Receiver<Payload>,
    ) -> Result<bytes::Bytes> {
        let mut bytes = Vec::new();
        while let Some(Payload::Bytes(frame)) = frames.recv().await {
            if frame.first() != Some(&0) {
                let (id, result): (String, Result<()>) = serde_json::from_slice(&frame).map_err(runtime)?;
                if id != expected {
                    return Err(invalid("unexpected node response"));
                }
                result?;
                return Ok(bytes.into());
            }
            if frame.len() < 2 || bytes.len() + frame.len() - 1 > 1 << 20 {
                return Err(invalid("invalid node frame"));
            }
            bytes.extend_from_slice(&frame[1..]);
        }
        Err(runtime("node disconnected before completion"))
    }

    pub(super) fn submit_task(
        slot: mpsc::OwnedPermit<Work>,
        job: &QueryAssignment<impl serde::Serialize>,
        pack: CatalogPack,
        pages: Option<tl_pack::Pager>,
    ) -> Result<mpsc::Receiver<Payload>> {
        let (tx, rx) = mpsc::channel(1);
        let payload = serde_json::to_vec(job).map_err(runtime)?;
        if payload.len() > 1 << 20 {
            return Err(invalid("SQL assignment exceeds frame budget"));
        }
        slot.send(Work {
            id: job.id.clone(),
            assignment: Payload::Bytes(payload.into()),
            pack,
            reply: tx,
            pages,
        });
        Ok(rx)
    }

    pub(crate) async fn query<Q: serde::Serialize + Sync, V: serde::Serialize + Sync>(
        &self,
        client: session::Port<'_>,
        job: &QueryAssignment<(Q, V, tl_store::IssuedGrants)>,
        mut budget: session::Budget,
    ) -> Result<()> {
        // Reserve without waiting for another query or holding the registry
        // during I/O. Every partition has one pending frame of backpressure.
        let slots: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .iter()
            // Only a trusted node may hold descriptors.
            .filter(|w| !job.request.2.reads.media || w.trusted)
            .filter_map(|w| Some((w.query.clone().try_reserve_owned().ok()?, w.peer.clone())))
            .take(8)
            .collect();
        let (query, views, grants) = &job.request;
        let mut streams = Vec::new();
        // The halves of a shuffle know only the files each has read itself.
        let whole = |parts: &Vec<tl_pack::QueryGrants>| {
            !grants.reads.media || parts.iter().all(|part| part.shuffle().is_none())
        };
        if let Some(parts) = grants.partitions(slots.len()).filter(whole) {
            let mut peers = Vec::new();
            let id = format!("sql-shuffle:{}", job.id);
            for (i, (part, (slot, peer))) in parts.into_iter().zip(slots).enumerate() {
                let key = if part.shuffle().is_some() {
                    peers.push(peer);
                    id.clone()
                } else {
                    format!("{}-{i}", job.id)
                };
                let work = QueryAssignment {
                    id: key,
                    expires_at_s: job.expires_at_s,
                    request: (query, views, part),
                };
                streams.push(Self::submit_task(slot, &tagged(&work), None, None)?);
            }
            // A variable-width bucket can exceed the exchange budget only
            // after decoding. Producers then report PlanStale before any
            // row frame, so cancel both and evaluate the whole statement once.
            if !peers.is_empty()
                && let Err(error) = peers::shuffle(id, peers, &mut streams).await
            {
                if !matches!(error, Error::PlanStale) {
                    return Err(error);
                }
                streams.clear();
                streams.push(self.route(
                    &tagged(job),
                    false,
                    grants.reads.catalog_file()?,
                    grants.reads.pager(),
                )?);
            }
        } else {
            let (slot, _) =
                slots.into_iter().next().ok_or_else(|| runtime("no available joined SQL node"))?;
            streams.push(Self::submit_task(
                slot,
                &tagged(job),
                grants.reads.catalog_file()?,
                grants.reads.pager(),
            )?);
        }
        // Dropping outstanding receivers cancels all remaining producers.
        for rx in streams {
            Self::relay(client, rx, &mut budget).await?;
        }
        Ok(())
    }

    async fn relay(
        client: session::Port<'_>,
        mut rx: mpsc::Receiver<Payload>,
        budget: &mut session::Budget,
    ) -> Result<()> {
        while let Some(frame) = rx.recv().await {
            let Payload::Bytes(data) = &frame else { return Err(runtime("a node sent a shared frame")) };
            if data.first() != Some(&0) {
                let (_, result): (String, Result<()>) = serde_json::from_slice(data).map_err(runtime)?;
                return result;
            }
            budget.frame(data.slice(1..))?;
            client.relay(frame).await?;
        }
        Err(runtime("SQL node disconnected before completion"))
    }
}
