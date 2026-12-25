//! Each ordered SQL result has one rule ordinal per visible child. Fold
//! sibling ranges to their driver before applying statement precedence.
use crate::assignment::refresh::*;
use tl_table::Ranges;

struct Leg<'a> {
    port: String,
    ranges: Ranges,
    pending: std::vec::IntoIter<usize>,
    matches: BoxStream<'a, Result<Vec<usize>>>,
}

impl Leg<'_> {
    async fn matched<S>(&mut self, store: &Owner<S>, actions: &[SliceAction]) -> Result<usize> {
        let mut last = 0;
        for _ in self.ranges.next(store)? {
            while self.pending.len() == 0 {
                self.pending = self.matches.try_next().await?.ok_or(Error::PlanStale)?.into_iter();
            }
            let rule = self.pending.next().ok_or(Error::PlanStale)?;
            if rule != 0
                && actions.get(rule - 1).and_then(SliceAction::predicate).map(|p| p.0) != Some(&self.port)
            {
                return Err(invalid("decision outside assigned port"));
            }
            last = last.max(rule);
        }
        Ok(last)
    }

    async fn finish(mut self) -> Result<()> {
        self.ranges.finish()?;
        if self.pending.len() != 0 {
            return Err(Error::PlanStale);
        }
        while let Some(extra) = self.matches.try_next().await? {
            if !extra.is_empty() {
                return Err(Error::PlanStale);
            }
        }
        Ok(())
    }
}

pub(super) fn fold<'a, S: Sync>(
    view: &'a StartingView,
    store: &'a Owner<S>,
    mut decisions: Map<String, BoxStream<'a, Result<Vec<usize>>>>,
) -> Result<BoxStream<'a, Result<Vec<i8>>>> {
    let actions = &view.actions;
    let default = actions.iter().rposition(|a| a.predicate().is_none()).map_or(0, |i| i + 1);
    let mut legs = Vec::new();
    for port in actions.iter().filter_map(SliceAction::predicate).map(|p| p.0).collect::<tl_core::Set<_>>() {
        let matches = decisions.remove(port).ok_or(Error::PlanStale)?;
        let ranges = if view.bundled {
            store.read(|tx, _| Ranges::open(tx, &view.prior, port))?
        } else {
            Ranges::dense(view.parent.rows)
        };
        legs.push(Leg { port: port.into(), ranges, pending: Vec::new().into_iter(), matches });
    }
    if !decisions.is_empty() {
        return Err(Error::PlanStale);
    }
    let rows = view.parent.rows;
    Ok(stream::try_unfold((legs, rows), move |(mut legs, left)| async move {
        if left == 0 {
            for leg in legs {
                leg.finish().await?;
            }
            return Ok(None);
        }
        let count = left.min(TableRoot::BLOCK_ROWS as u64);
        let mut block = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let mut last = default;
            for leg in &mut legs {
                last = last.max(leg.matched(store, actions).await?);
            }
            block.push(if last == 0 {
                0
            } else if actions[last - 1].undo() {
                -1
            } else {
                1
            });
        }
        Ok(Some((block, (legs, left - count))))
    })
    .boxed())
}
