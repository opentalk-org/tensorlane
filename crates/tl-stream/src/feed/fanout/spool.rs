//! Bounded local retention of unread projections. Memory is charged by the
//! bytes a page actually retains. Overflow writes every lagging projection
//! into one file, so many small lags never cost one file or one MiB each.
use super::*;
use std::{
    collections::VecDeque,
    fs::File,
    io::Write,
    os::unix::fs::FileExt,
    sync::atomic::{AtomicUsize, Ordering},
};
use tl_core::runtime;
use tokio::task::spawn_blocking;

/// Disk is charged per filesystem block. One overflow round writes every
/// lagging projection into one file, so the disk share also bounds the
/// number of files. Files hold no open descriptor between reads.
const BLOCK: usize = 4 << 10;
/// A page retaining much more than its own rows is copied before queuing.
const SLACK: usize = 64 << 10;

pub(crate) struct Spool {
    pub memory: usize,
    pub disk: usize,
    used: Arc<AtomicUsize>,
}

impl Spool {
    pub(crate) fn new(memory: usize, disk: usize) -> Self {
        Self { memory, disk, used: Arc::default() }
    }

    pub(crate) fn disk_used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    pub(crate) async fn limit<'a>(&self, lags: impl Iterator<Item = &'a mut Lag>) -> Result<()> {
        let mut lags: Vec<_> = lags.collect();
        if lags.iter().map(|lag| lag.bytes).sum::<usize>() <= self.memory {
            return Ok(());
        }
        let mut parts = Vec::new();
        for (index, lag) in lags.iter_mut().enumerate() {
            if lag.pages.is_empty() {
                continue;
            }
            let pages = Vec::from(std::mem::take(&mut lag.pages));
            lag.bytes = 0;
            // Pages of small and of large files differ in layout.
            for run in pages.chunk_by(|a, b| a.schema_ref() == b.schema_ref()) {
                let schema = run[0].schema();
                let data = arrow_select::concat::concat_batches(&schema, run).map_err(runtime)?;
                let array = if data.num_columns() == 1 {
                    data.column(0).clone()
                } else {
                    Arc::new(arrow_array::StructArray::from(data))
                };
                parts.push((index, schema, tl_columns::encode_column(array).await?));
            }
        }
        let size = parts.iter().map(|(_, _, bytes)| bytes.len()).sum::<usize>();
        let charge = size.div_ceil(BLOCK).max(1) * BLOCK;
        // One queue spills at a time, so the check and update do not race.
        if charge > self.disk.saturating_sub(self.disk_used()) {
            return Err(runtime("iterator spill capacity exhausted"));
        }
        self.used.fetch_add(charge, Ordering::AcqRel);
        // The reservation returns when the last chunk drops, or right here.
        let reserved = Reserved { charge, used: self.used.clone() };
        let mut offset = 0u64;
        let mut chunks = Vec::with_capacity(parts.len());
        let mut contents = Vec::with_capacity(parts.len());
        for (index, schema, bytes) in parts {
            chunks.push((index, schema, offset, bytes.len()));
            offset += bytes.len() as u64;
            contents.push(bytes);
        }
        // Keep only the path. Wide fan-outs must not hold a descriptor per file.
        let written = spawn_blocking(move || {
            let mut file = tempfile::NamedTempFile::new()?;
            for bytes in contents {
                file.write_all(&bytes)?;
            }
            std::io::Result::Ok(file.into_temp_path())
        })
        .await
        .map_err(runtime)?
        .map_err(runtime)?;
        let file = Arc::new(Spill { file: written, _reserved: reserved });
        for (index, schema, offset, len) in chunks {
            lags[index].spilled.push_back(Chunk { file: file.clone(), offset, len, schema });
        }
        Ok(())
    }
}

/// One shared spill file. Its disk allowance returns, and the file is
/// removed, when its last chunk is read or discarded.
struct Spill {
    file: tempfile::TempPath,
    _reserved: Reserved,
}

struct Reserved {
    charge: usize,
    used: Arc<AtomicUsize>,
}

impl Drop for Reserved {
    fn drop(&mut self) {
        self.used.fetch_sub(self.charge, Ordering::AcqRel);
    }
}

#[derive(Default)]
pub(crate) struct Lag {
    // A row-domain slot needs only its cardinality. Coalesce empty-schema
    // pages independently of the payload slots, as the reader aligns cursors.
    pub count: usize,
    pages: VecDeque<RecordBatch>,
    spilled: VecDeque<Chunk>,
    pub bytes: usize,
}

impl Lag {
    pub(crate) fn is_empty(&self) -> bool {
        self.count == 0 && self.pages.is_empty() && self.spilled.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn spilled(&self) -> usize {
        self.spilled.len()
    }

    /// Charge what the page retains. A small slice of a large shared buffer
    /// is copied first, so its charge is also its real footprint.
    pub(crate) fn push(&mut self, page: RecordBatch) -> Result<()> {
        let own = tl_columns::visible_bytes(&page);
        let page = if page.get_array_memory_size() > own.saturating_mul(2).saturating_add(SLACK) {
            let rows = arrow_array::UInt32Array::from_iter_values(0..page.num_rows() as u32);
            arrow_select::take::take_record_batch(&page, &rows).map_err(runtime)?
        } else {
            page
        };
        self.bytes += charge(&page);
        self.pages.push_back(page);
        Ok(())
    }

    pub(crate) async fn pop(&mut self) -> Result<Message> {
        if self.count != 0 {
            return tl_columns::count_batch(std::mem::take(&mut self.count)).map(Some);
        }
        if let Some(chunk) = self.spilled.pop_front() {
            return chunk.read().await.map(Some);
        }
        let page = self.pages.pop_front();
        if let Some(page) = &page {
            self.bytes -= charge(page);
        }
        Ok(page)
    }
}

fn charge(page: &RecordBatch) -> usize {
    page.get_array_memory_size().saturating_add(256)
}

struct Chunk {
    file: Arc<Spill>,
    offset: u64,
    len: usize,
    schema: Arc<ArrowSchema>,
}

impl Chunk {
    async fn read(self) -> Result<RecordBatch> {
        let Self { file, offset, len, schema } = self;
        let bytes = spawn_blocking(move || {
            let mut bytes = vec![0; len];
            File::open(&file.file)?.read_exact_at(&mut bytes, offset)?;
            std::io::Result::Ok(bytes)
        })
        .await
        .map_err(runtime)?
        .map_err(runtime)?;
        let data = tl_columns::decode_column(bytes.into()).await?;
        let fields = if schema.fields.len() == 1 {
            vec![data]
        } else {
            use arrow_array::cast::AsArray;
            data.as_struct_opt().ok_or(Error::PlanStale)?.columns().to_vec()
        };
        RecordBatch::try_new(schema, fields).map_err(runtime)
    }
}
