//! The `_pos`-ordered read of an input's committed fragments. Fragments mostly hold disjoint
//! position ranges, but an update re-inserts a row at its old position in a newer fragment, so
//! the read merges them by position: it holds one batch per fragment and sends, sliced from the
//! batch with the lowest next position, the run of rows below every other fragment's next one.

use arrow_array::RecordBatch;
use fg_model::ids::{FileId, Pos};
use fg_model::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, future::try_join_all};

pub(crate) type Rows = BoxStream<'static, Result<(FileId, RecordBatch)>>;

/// The unsent rows of a fragment's current batch.
struct Head {
    file: FileId,
    batch: RecordBatch,
    pos: Vec<Pos>,
    at: usize,
}

impl Head {
    fn next(&self) -> &Pos {
        &self.pos[self.at]
    }
}

/// The next non-empty batch of `rows`.
async fn head(rows: &mut Rows) -> Result<Option<Head>> {
    while let Some(read) = rows.next().await {
        let (file, batch) = read?;
        let pos =
            super::positions(&batch)?.ok_or_else(|| Error::Invalid("an ordered read needs _pos".into()))?;
        if !pos.is_empty() {
            return Ok(Some(Head { file, batch, pos, at: 0 }));
        }
    }
    Ok(None)
}

/// The rows of `fragments` in `_pos` order.
pub(crate) fn by_pos(fragments: Vec<Rows>) -> Rows {
    let state: (Vec<Rows>, Option<Vec<Option<Head>>>) = (fragments, None);
    let step = |(mut rows, heads): (Vec<Rows>, Option<Vec<Option<Head>>>)| async move {
        let mut heads = match heads {
            Some(heads) => heads,
            None => try_join_all(rows.iter_mut().map(head)).await?,
        };
        let live = (0..heads.len()).filter(|&i| heads[i].is_some());
        let key = |i: &usize| heads[*i].as_ref().map(Head::next);
        let Some(i) = live.clone().min_by(|a, b| key(a).cmp(&key(b))) else { return Ok(None) };
        let bound = live.filter(|&j| j != i).filter_map(|j| key(&j)).min().cloned();
        let h = heads[i].as_mut().expect("a live fragment");
        let below = h.pos[h.at..].iter().take_while(|p| bound.as_ref().is_none_or(|b| *p < b)).count();
        let n = below.max(1);
        let out = (h.file, h.batch.slice(h.at, n));
        h.at += n;
        if h.at == h.pos.len() {
            heads[i] = head(&mut rows[i]).await?;
        }
        Ok::<_, Error>(Some((out, (rows, Some(heads)))))
    };
    futures::stream::try_unfold(state, step).boxed()
}
