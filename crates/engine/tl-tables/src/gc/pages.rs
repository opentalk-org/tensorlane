//! Listings of a store, which can be much larger than memory.
use tl_core::Result;
use tl_objects::{ObjectEntry, Objects};

const PAGE: usize = 1000;

/// The objects below a prefix, one page after the other.
pub(super) struct Pages<'a> {
    prefix: &'a str,
    after: Option<String>,
    ended: bool,
}

impl<'a> Pages<'a> {
    pub fn new(prefix: &'a str) -> Self {
        Self { prefix, after: None, ended: false }
    }

    pub async fn next(&mut self, objects: &dyn Objects) -> Result<Option<Vec<ObjectEntry>>> {
        if self.ended {
            return Ok(None);
        }
        let page = objects.list(self.prefix, self.after.as_deref(), PAGE).await?;
        self.ended = page.len() < PAGE;
        self.after = page.last().map(|entry| entry.key.clone());
        Ok(Some(page))
    }
}
