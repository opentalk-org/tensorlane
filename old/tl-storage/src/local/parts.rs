use super::{Local, blocking, io};
use crate::{Condition, Multipart, ObjectMeta, ObjectStore, Part};
use std::{io::Write, sync::Arc};
use tempfile::{NamedTempFile, TempDir};
use tl_core::{Error, Result, digest, invalid};

pub struct LocalUpload {
    store: Local,
    key: String,
    condition: Condition,
    parts: Arc<TempDir>,
}

impl ObjectStore for Local {
    fn namespace(&self) -> Option<&str> {
        None
    }
    type Upload = LocalUpload;
    async fn begin(&self, key: &str, condition: Condition) -> Result<LocalUpload> {
        self.path(key)?;
        let slot = self.reserve(|t| t.multipart += 1).await;
        let (store, key) = (self.clone(), key.to_owned());
        blocking(slot, move || {
            let parts = Arc::new(TempDir::new_in(store.0.staging.path()).map_err(io)?);
            Ok(LocalUpload { store, key, condition, parts })
        })
        .await
    }
}
impl Multipart for LocalUpload {
    async fn upload(&self, number: u32, bytes: &[u8]) -> Result<Part> {
        if !(1..=10000).contains(&number) {
            return Err(invalid("invalid part number"));
        }
        self.store.check(bytes.len() as u64)?;
        let slot = self.store.reserve(|t| t.multipart += 1).await;
        let (store, parts, data) = (self.store.clone(), self.parts.clone(), bytes.to_vec());
        blocking(slot, move || {
            let etag = digest("part", [&data]);
            let mut file = NamedTempFile::new_in(parts.path()).map_err(io)?;
            file.write_all(&data).map_err(io)?;
            store.count(|t| t.bytes_written += data.len() as u64);
            file.persist(parts.path().join(number.to_string())).map_err(|e| io(e.error))?;
            Ok(Part { number, etag })
        })
        .await
    }
    async fn complete(self, parts: Vec<Part>) -> Result<ObjectMeta> {
        if parts.is_empty() || parts.len() > 10000 {
            return Err(invalid("invalid multipart upload"));
        }
        let slot = self.store.reserve(|t| t.multipart += 1).await;
        blocking(slot, move || {
            let mut temp = NamedTempFile::new_in(self.store.0.staging.path()).map_err(io)?;
            for (index, part) in parts.into_iter().enumerate() {
                if part.number as usize != index + 1 {
                    return Err(invalid("missing or reordered part"));
                }
                let mut file =
                    std::fs::File::open(self.parts.path().join(part.number.to_string())).map_err(io)?;
                let len = file.metadata().map_err(io)?.len();
                self.store.check(len)?;
                let mut data = vec![0; len as usize];
                std::io::Read::read_exact(&mut file, &mut data).map_err(io)?;
                if digest("part", [&data]) != part.etag {
                    return Err(Error::PlanStale);
                }
                temp.write_all(&data).map_err(io)?;
            }
            self.store.install(self.key, temp, self.condition)
        })
        .await
    }
    async fn abort(self) -> Result<()> {
        let slot = self.store.reserve(|t| t.multipart += 1).await;
        blocking(slot, move || {
            Arc::into_inner(self.parts)
                .ok_or_else(|| invalid("part upload still in progress"))?
                .close()
                .map_err(io)
        })
        .await
    }
}
