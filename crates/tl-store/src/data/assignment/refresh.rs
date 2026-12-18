//! A replacement and its undo share a single immutable starting view.
//! Only the assigned node opens payloads and resolves concrete positions.
use super::super::{gather::Gather, patch::Patch, positions::Positions, table};
use super::*;
use tl_work::{ChangedUnit, SliceAction};

pub(super) struct StartingView {
    prior: TableRoot,
    original: TableRoot,
    dependencies: tl_core::Hash,
    pub(super) actions: Vec<SliceAction>,
}
impl StartingView {
    pub(super) fn bind<S>(
        store: &Store<S>,
        node: &OpNode,
        parent: &TableRoot,
        slots: &Map<SlotKey, Slot>,
        before: &tl_catalog::Completion,
        actions: &[SliceAction],
    ) -> Result<Self> {
        let prior = before.ports.get("").ok_or(Error::PlanStale)?;
        let aligned =
            |r: &TableRoot| r.domain == parent.domain && r.rows == parent.rows && r.blocks == parent.blocks;
        if !aligned(prior) || !actions.is_empty() && slots.values().any(|s| !s.shared() && !aligned(&s.root))
        {
            return Err(invalid("predicate selection requires aligned input blocks"));
        }
        let original = store.read(|tx, f| crate::history::refresh_base(tx, f, node, before))?;
        Ok(Self {
            prior: prior.clone(),
            original,
            dependencies: before.dependencies.clone(),
            actions: actions.into(),
        })
    }
    pub(super) fn binding(&self) -> (tl_core::Hash, TableRoot) {
        (self.dependencies.clone(), self.original.clone())
    }
}
impl<S: ObjectStore + Clone + 'static> JobAccess<S> {
    pub(super) fn guard(
        &self,
        frames: BoxStream<'static, Result<RecordBatch>>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let state = self.state.clone();
        let authorized = self.write.authorized.clone();
        Ok(stream::try_unfold((frames, state, authorized), |(frames, state, authorized)| async move {
            let check = || {
                if !authorized.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(Error::PlanStale);
                }
                current(&state)
            };
            check()?;
            let mut frames = frames;
            let batch = frames.try_next().await?;
            check()?;
            Ok(batch.map(|batch| (batch, (frames, state, authorized))))
        })
        .boxed())
    }

    pub(super) fn previous(
        &self,
        actions: &[SliceAction],
        projection: &[usize],
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        let view = self.refresh.as_ref().filter(|v| v.actions == actions).ok_or(Error::PlanStale)?;
        let mut schema = self.write.schema.clone();
        schema.extend(tl_graph::ROW_COLUMNS.map(|(name, ty)| Field::new(name, ty)));
        self.guard(self.store.scan(Scan { root: &view.prior.content, schema: &schema, projection }))
    }

    pub(super) async fn apply(
        &mut self,
        mut decisions: BoxStream<'_, Result<Vec<i8>>>,
    ) -> Result<ChangedUnit> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        let view = self.refresh.as_ref().ok_or(Error::PlanStale)?;
        let mut t = self.store.read(|tx, _| table(tx, &view.prior.content))?;
        if t.root != view.prior {
            return Err(Error::PlanStale);
        }
        let mut selected = Positions::default();
        let mut undo = Positions::default();
        let mut pending = Vec::new().into_iter();
        // Widths follow live membership after deletes. A SQL frame can
        // straddle blocks or stop halfway through one. Batch metadata reads
        // without holding a transaction while awaiting the worker.
        for start in (0..t.root.blocks).step_by(64) {
            let widths = self.store.read(|tx, _| {
                (start..t.root.blocks.min(start + 64))
                    .map(|block| {
                        let width = t.block(tx, block)?.rows;
                        if width > TableRoot::BLOCK_ROWS as u64 {
                            return Err(Error::PlanStale);
                        }
                        Ok((block, width))
                    })
                    .collect::<Result<Vec<_>>>()
            })?;
            for (block, width) in widths {
                let (replace, restore) = block_actions(width, &mut pending, &mut decisions).await?;
                selected.push(&self.store, block, replace)?;
                undo.push(&self.store, block, restore)?;
            }
        }
        finish_actions(pending, decisions).await?;
        let prior = if undo.rows == 0 || view.prior == view.original {
            view.prior.clone()
        } else if undo.rows == view.prior.rows {
            view.original.clone()
        } else {
            let mut index = 0;
            let schema = &self.write.schema;
            let projection: Vec<_> = (0..schema.len()).collect();
            while let Some((block, rows)) = undo.load(&self.store, index)? {
                let scan = Scan { root: &view.original.content, schema, projection: &projection };
                let frames = self.store.gather(scan, Gather::Block { index: block, rows: rows.clone() })?;
                let mut frames = self.guard(frames)?;
                let batch = frames.try_next().await?.ok_or(Error::PlanStale)?;
                self.store.merge_output(&mut t, block, &rows, &batch).await?;
                index += 1;
            }
            self.store.write(|tx, _| {
                current(&self.state)?;
                t.save(tx, Some(&view.prior))
            })?
        };
        current(&self.state)?;
        self.write.live(&self.store)?;
        let patch = Patch::refresh(prior, self.unit.clone(), selected)?;
        let change = patch.change.clone();
        self.write.layout = Layout::Patch(Box::new(patch));
        self.refresh = None;
        Ok(change)
    }
}

async fn block_actions(
    width: u64,
    pending: &mut std::vec::IntoIter<i8>,
    decisions: &mut BoxStream<'_, Result<Vec<i8>>>,
) -> Result<(Vec<u64>, Vec<u64>)> {
    let mut replace = Vec::new();
    let mut restore = Vec::new();
    for offset in 0..width {
        while pending.len() == 0 {
            *pending = decisions.try_next().await?.ok_or(Error::PlanStale)?.into_iter();
        }
        match pending.next() {
            Some(1) => replace.push(offset),
            Some(-1) => restore.push(offset),
            Some(0) => {}
            _ => return Err(invalid("invalid selection decision")),
        }
    }
    Ok((replace, restore))
}

async fn finish_actions(
    pending: std::vec::IntoIter<i8>,
    mut decisions: BoxStream<'_, Result<Vec<i8>>>,
) -> Result<()> {
    if pending.len() != 0 {
        return Err(Error::PlanStale);
    }
    while let Some(extra) = decisions.try_next().await? {
        if !extra.is_empty() {
            return Err(Error::PlanStale);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sparse_offsets_restart_at_each_live_block() -> Result<()> {
        let actions = [1, 0, -1, 1, -1, 0, 1, 1, -1];
        for cut in 0..=actions.len() {
            let mut decisions = stream::iter([
                Ok(actions[..cut].to_vec()),
                Ok(vec![]),
                Ok(actions[cut..].to_vec()),
                Ok(vec![]),
            ])
            .boxed();
            let mut pending = Vec::new().into_iter();
            for (width, want) in [
                (2, (vec![0], vec![])),
                (0, (vec![], vec![])),
                (3, (vec![1], vec![0, 2])),
                (4, (vec![1, 2], vec![3])),
            ] {
                assert_eq!(block_actions(width, &mut pending, &mut decisions).await?, want);
            }
            finish_actions(pending, decisions).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejected_actions_never_close_a_partial_selection() {
        async fn ingest(frames: Vec<Result<Vec<i8>>>) -> Result<()> {
            let mut pending = Vec::new().into_iter();
            let mut stream = stream::iter(frames).boxed();
            block_actions(2, &mut pending, &mut stream).await?;
            finish_actions(pending, stream).await
        }
        assert!(ingest(vec![Ok(vec![1])]).await.is_err(), "short mask");
        assert!(ingest(vec![Ok(vec![1, 2])]).await.is_err(), "unknown action");
        assert!(ingest(vec![Ok(vec![1, 0, 0])]).await.is_err(), "extra in frame");
        assert!(ingest(vec![Ok(vec![1, 0]), Ok(vec![-1])]).await.is_err(), "extra frame");
        assert!(matches!(
            ingest(vec![Ok(vec![1, 0]), Err(Error::VersionGone("gone".into()))]).await,
            Err(Error::VersionGone(_))
        ));
    }
}
