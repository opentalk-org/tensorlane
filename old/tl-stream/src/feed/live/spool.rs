//! A deferred column has no durable read grant. Keep its bytes until the
//! owner closes the admission. Readers hold the anonymous file, never a path.
use super::*;
use std::{fs::File, os::unix::fs::FileExt};
use tl_core::runtime;

#[derive(Default)]
pub(crate) struct Run {
    pub pool: tl_pack::Pool,
    columns: Map<Hash, RetainedColumn>,
    ram: usize,
    disk: u64,
    file: Option<Arc<File>>,
}

impl FeedPipes {
    pub fn retire(&self, run: &str) -> Result<()> {
        self.1.lock().map_err(|_| Error::PlanStale)?.remove(run);
        Ok(())
    }

    pub fn column(&self, run: &str, hash: &Hash) -> Result<Option<RetainedColumn>> {
        let runs = self.1.lock().map_err(|_| Error::PlanStale)?;
        Ok(runs.get(run).and_then(|state| state.columns.get(hash)).cloned())
    }

    pub async fn import_column(&self, run: &str, hash: Hash, data: Bytes) -> Result<()> {
        if blake3::hash(&data).to_hex().as_str() != hash {
            return Err(invalid("temporary column checksum mismatch"));
        }
        self.retain(run, vec![(hash, data)]).await
    }

    pub async fn retain(&self, run: &str, items: Vec<(Hash, Bytes)>) -> Result<()> {
        // Reserve disjoint offsets before releasing the lock. Only expose
        // new ranges after a complete write. A cancelled write is unreachable.
        let mut writes = Vec::new();
        {
            let mut runs = self.1.lock().map_err(|_| Error::PlanStale)?;
            let state = Self::run(&mut runs, run)?;
            for (hash, bytes) in items {
                if state.columns.contains_key(&hash) {
                    continue;
                }
                if state.columns.len() + writes.len() >= 65_536 {
                    return Err(invalid("temporary column count exceeds capacity"));
                }
                if state.ram + bytes.len() <= 16 << 20 {
                    state.ram += bytes.len();
                    state.columns.insert(hash, RetainedColumn::Memory(bytes));
                    continue;
                }
                let offset = state.disk;
                state.disk = offset.saturating_add(bytes.len() as u64);
                if state.disk > 64 << 30 {
                    return Err(invalid("temporary column disk budget exceeded"));
                }
                if state.file.is_none() {
                    state.file = Some(Arc::new(tempfile::tempfile().map_err(runtime)?));
                }
                writes.push((hash, state.file.as_ref().unwrap().clone(), offset, bytes));
            }
        }
        if writes.is_empty() {
            return Ok(());
        }
        let columns = tokio::task::spawn_blocking(move || {
            writes
                .into_iter()
                .map(|(hash, file, offset, bytes)| {
                    file.write_all_at(&bytes, offset).map_err(runtime)?;
                    Ok((hash, RetainedColumn::File(file, offset, bytes.len())))
                })
                .collect::<Result<Vec<_>>>()
        })
        .await
        .map_err(runtime)??;
        let mut runs = self.1.lock().map_err(|_| Error::PlanStale)?;
        runs.get_mut(run).ok_or(Error::PlanStale)?.columns.extend(columns);
        Ok(())
    }
}

#[tokio::test]
async fn spilled_column_lives_until_last_projected_reader_drops() {
    let pipes = FeedPipes::default();
    let data = Bytes::from(vec![5; (16 << 20) + 1]);
    let hash = blake3::hash(&data).to_hex().to_string();
    assert!(pipes.import_column("run", hash.clone(), Bytes::from_static(b"bad")).await.is_err());
    pipes.import_column("run", hash.clone(), data.clone()).await.unwrap();
    let value = pipes.column("run", &hash).unwrap().unwrap();
    assert!(matches!(value, RetainedColumn::File(..)));
    assert!(pipes.column("other", &hash).unwrap().is_none());
    pipes.retire("run").unwrap();
    assert!(pipes.column("run", &hash).unwrap().is_none());
    assert_eq!(value.read().await.unwrap(), data);
}
