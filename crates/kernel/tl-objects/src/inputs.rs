//! Files outside the store that pipelines read, by the URI that the source names.
use std::sync::Arc;

use tl_core::{Error, Map, Result};
use tl_types::CasToken;

use crate::{ByteStream, Objects};

/// Places that input files may come from. A store that is not listed here is never asked, so an input cannot
/// name an object of the project's own store.
#[derive(Clone, Default)]
pub struct InputFiles {
    places: Arc<Map<String, Arc<dyn Objects>>>,
}

impl InputFiles {
    /// Read every URI that starts with `prefix`, such as `s3://bucket/` or `file:///data/`, from `store`. The rest
    /// of the URI is the key. The empty prefix is for relative paths, which start at the project.
    pub fn allow(mut self, prefix: impl Into<String>, store: Arc<dyn Objects>) -> Self {
        Arc::make_mut(&mut self.places).insert(prefix.into(), store);
        self
    }

    fn find<'a>(&self, uri: &'a str) -> Result<(&Arc<dyn Objects>, &'a str)> {
        let relative = !uri.contains("://") && !uri.starts_with(['/', '@']);
        let known = self.places.iter().filter(|(prefix, _)| prefix.is_empty() == relative);
        let known =
            known.filter_map(|(prefix, store)| Some((prefix.len(), store, uri.strip_prefix(&**prefix)?)));
        let (_, store, key) = known.max_by_key(|(len, ..)| *len).ok_or_else(|| {
            Error::PermissionDenied(format!("this project may not read input files from {uri}"))
        })?;
        Ok((store, key))
    }

    /// The current version of a file.
    pub async fn version(&self, uri: &str) -> Result<CasToken> {
        let (store, key) = self.find(uri)?;
        let meta = store.head(key).await?;
        Ok(meta.ok_or_else(|| Error::NotFound(format!("there is no input file {uri}")))?.token)
    }

    /// Exactly this version of a file. Fails with `PlanStale` as soon as the file is another one.
    pub async fn read(&self, uri: &str, version: &CasToken) -> Result<ByteStream> {
        let (store, key) = self.find(uri)?;
        store.get_stream(key, None, Some(version)).await
    }
}
