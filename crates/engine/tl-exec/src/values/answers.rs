//! A call repeated for a selection of its rows. The other rows keep their
//! earlier answers, so a later run looks for both, the newest first. A new
//! answer that is not on record would bring back the one that it replaced:
//! each row of such a call stores its answer or a note that it has none.
use super::{KEY_BYTES, Reuse, Slots, index::ValueEntry, keys};
use crate::Streams;
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use std::sync::Arc;
use tl_core::{Hash, Result, digest};
use tl_types::ValueMode;

/// The executable of one mark. The answers before any REFRESH have no mark.
pub(super) fn answered(op_hash: &str, mark: &str) -> Hash {
    if mark.is_empty() { op_hash.into() } else { digest("value-answers-v1", [op_hash, mark]) }
}

impl Reuse {
    /// Look for the answers of these marks, and store new ones under the first.
    pub(crate) fn answering(mut self, marks: &[Hash]) -> Self {
        if !marks.is_empty() {
            self.answers = marks.to_vec();
        }
        self
    }

    pub(super) fn partial(&self) -> bool {
        self.policy.probe == ValueMode::Off && self.policy.fill == ValueMode::Force && self.answers.len() > 1
    }

    /// The page to `commit` after its calls.
    pub(super) fn repeated(&self, page: &Slots) -> Option<Slots> {
        self.partial().then(|| page.clone())
    }

    /// Store what the first `count` rows of a page computed, and a note for
    /// each one without an answer: it failed, or was too large to keep.
    pub(super) async fn commit(
        &mut self,
        page: Option<Slots>,
        count: usize,
        inputs: &impl Streams,
    ) -> Result<()> {
        let (Some(page), Some(index)) = (page, inputs.value_index()) else { return Ok(()) };
        let Some(scope) = self.effective_op_hash(&page)? else { return Ok(()) };
        let mut start = 0;
        while start < count {
            let rows = page.iter().filter(|(slot, _)| !self.shared.contains(*slot));
            let columns: Vec<_> =
                rows.flat_map(|(_, b)| b.slice(start, count - start).columns().to_vec()).collect();
            let keys = keys::dedup(&columns.iter().collect::<Vec<_>>(), count - start, KEY_BYTES)?;
            let answer = |key: Box<[u8]>| ValueEntry {
                digest: digest("value-key-v1", [key.as_ref()]),
                // A later part of the page can repeat this key.
                batch: self.computed.get(&key).cloned().unwrap_or_else(unknown),
                key,
            };
            let entries: Vec<_> = keys.unique.into_iter().map(answer).collect();
            if !entries.is_empty() {
                index.commit_batch(&scope, &entries).await?;
            }
            // No answer was ever stored for a row whose key is too large.
            start += keys.rows.len().max(1);
        }
        self.computed.clear();
        Ok(())
    }
}

fn unknown() -> RecordBatch {
    RecordBatch::new_empty(Arc::new(Schema::empty()))
}
