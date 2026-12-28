//! File inputs have a closed version and an open row count.
//! Decode on the worker, retaining a bounded page and one in-flight frame.
mod layout;
mod local;
mod remote;
use super::{GitVfs, JobAssignment, RecordBatch, Schema, Sink};
use arrow_schema::{DataType, Fields};
use parquet::{
    arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder},
    file::reader::ChunkReader,
};
pub(super) use remote::version as remote_version;
use std::{
    io::{BufRead, Read, Seek, Write},
    sync::Arc,
};
use tl_core::{Result, invalid, runtime};
use tokio::sync::watch;

const ROWS: usize = 2048;

pub fn external_version(uri: String, format: String) -> futures::future::BoxFuture<'static, Result<String>> {
    Box::pin(async move {
        if uri.starts_with('/') || uri.starts_with("file://") {
            return local::version(&uri);
        }
        remote_version(uri, format).await
    })
}

// A null parent still reserves space for every fixed-width child in Arrow.
// Reserve half the frame allowance for variable data and builder overhead.
fn page_rows(fields: &Fields, ram: u64) -> Result<usize> {
    fn width(data: &DataType) -> u64 {
        match data {
            DataType::FixedSizeList(item, count) if item.data_type() == &DataType::Boolean => {
                (*count as u64).div_ceil(8)
            }
            DataType::FixedSizeList(item, count) => width(item.data_type()).saturating_mul(*count as u64),
            DataType::FixedSizeBinary(count) => *count as u64,
            DataType::Struct(fields) => columns(fields),
            _ => data.primitive_width().unwrap_or(8) as u64,
        }
    }
    fn columns(fields: &Fields) -> u64 {
        fields.iter().map(|f| width(f.data_type())).fold(0, u64::saturating_add)
    }
    let rows = ram / 8 / columns(fields).max(1);
    if rows == 0 {
        return Err(invalid("file input row exceeds worker memory"));
    }
    Ok(rows.min(ROWS as u64) as usize)
}

#[derive(Clone)]
pub(super) struct Input {
    pub(super) schema: Schema,
    source: Arc<GitVfs>,
    cancelled: watch::Receiver<bool>,
    embedded: bool,
    disk: u64,
    ram: u64,
}

impl Input {
    pub(super) fn bind(
        job: &JobAssignment,
        source: &Arc<GitVfs>,
        cancelled: &watch::Receiver<bool>,
        embedded: bool,
    ) -> Result<Self> {
        if source.preview() != tl_repo::Preview::Commit(job.git_sha.clone()) {
            return Err(invalid("file input requires the assigned Git revision"));
        }
        let tl_job::JobTask::Execute(work) = &job.task else {
            return Err(invalid("expected a file execution"));
        };
        Ok(Self {
            schema: work.operation.outputs.get("").ok_or_else(|| invalid("missing file output"))?.clone(),
            source: source.clone(),
            embedded,
            cancelled: cancelled.clone(),
            disk: job.resources.disk_bytes,
            ram: job.resources.ram_bytes,
        })
    }

    pub(super) async fn read(
        &self,
        task: tl_exec::Task<'_>,
        format: &str,
        uri: &str,
        sink: &Sink,
    ) -> Result<u64> {
        let schema = &self.schema;
        let local = uri.starts_with('/') || uri.starts_with("file://");
        let mut staged = None;
        let remote = if local {
            if !self.embedded {
                return Err(tl_core::Error::PermissionDenied("local file outside embedded worker".into()));
            }
            let input = self.clone();
            let path = uri.to_owned();
            let (file, proof) = tokio::task::spawn_blocking(move || {
                let mut file = tempfile::tempfile().map_err(runtime)?;
                let proof = local::snapshot(&path, input.disk, &mut file, || input.active())?;
                Ok::<_, tl_core::Error>((file, proof))
            })
            .await
            .map_err(runtime)??;
            let actual = tl_core::digest(
                "local-input-v1",
                [task.operation.id.0.as_str(), format, &tl_graph::schema_hash(schema), &proof],
            );
            if task.dependencies != actual {
                return Err(tl_core::Error::VersionGone("local input changed after planning".into()));
            }
            staged = Some(file);
            None
        } else if uri.contains("://") {
            let input = tl_pack::RemoteInput::probe(uri).await?;
            let id = &task.operation.id.0;
            let schema_hash = tl_graph::schema_hash(schema);
            if !input.ranges && task.dependencies != input.version(id, format, &schema_hash, "") {
                return Err(tl_core::Error::VersionGone("external input changed after planning".into()));
            }
            Some((input, id.clone(), task.dependencies.to_owned(), schema_hash))
        } else {
            None
        };
        let input = self.clone();
        let send = sink.0.clone();
        let path = uri.to_owned();
        let json = match format {
            "jsonl" => Some(schema.clone()),
            "parquet" => None,
            _ => return Err(invalid("unknown input file format")),
        };
        tokio::task::spawn_blocking(move || {
            let mut rows = 0u64;
            let mut emit = |frame: RecordBatch| {
                if frame.get_array_memory_size() as u64 > input.ram / 4 {
                    return Err(invalid("file input batch exceeds worker memory"));
                }
                rows = rows
                    .checked_add(frame.num_rows() as u64)
                    .ok_or_else(|| invalid("file row count overflow"))?;
                send.blocking_send(Some(frame)).map_err(|_| runtime("file reader closed"))
            };
            input.active()?;
            match (&json, remote, staged) {
                (Some(schema), None, None) => {
                    input
                        .source
                        .stream_file(&path, u64::MAX, |reader| input.jsonl(reader, schema, &mut emit))?;
                }
                // JSONL needs no random access. Stream every remote origin.
                (Some(schema), Some((remote, id, expected, schema_hash)), _) => {
                    let (reader, failure) = remote::Streamed::open(&remote, |proof| {
                        !remote.ranges || remote.version(&id, "jsonl", &schema_hash, proof) == expected
                    })?;
                    let mut reader = std::io::BufReader::new(reader);
                    input
                        .jsonl(&mut reader, schema, &mut emit)
                        .map_err(|e| failure.lock().unwrap_or_else(|e| e.into_inner()).take().unwrap_or(e))?;
                }
                (None, Some((remote, id, expected, schema_hash)), _) if remote.ranges => {
                    let limit = input.ram / 4;
                    let (reader, proof) = remote::Ranged::open(remote, limit.min(16 << 20))?;
                    if reader.version(&id, &schema_hash, &proof) != expected {
                        return Err(tl_core::Error::VersionGone(
                            "external input changed after planning".into(),
                        ));
                    }
                    let meta = ArrowReaderMetadata::load(&reader, Default::default())
                        .map_err(|e| reader.error(runtime(e)))?;
                    let spans = remote::spans(meta.metadata(), reader.input().len())?;
                    if spans.iter().all(|s| s.end - s.start <= limit) {
                        let open = || Ok(reader.clone());
                        let prefetch = |i: usize| reader.prefetch(spans[i].clone());
                        input.parquet(open, meta, prefetch, &mut emit).map_err(|e| reader.error(e))?;
                    } else {
                        // A row group larger than memory needs random access.
                        let mut file = tempfile::tempfile().map_err(runtime)?;
                        tokio::runtime::Handle::current().block_on(reader.input().download(
                            input.disk,
                            |bytes| {
                                input.active()?;
                                file.write_all(bytes).map_err(runtime)
                            },
                        ))?;
                        input.file_parquet(file, &mut emit)?;
                    }
                }
                (json, remote, staged) => {
                    // A Parquet footer needs random access. Stage responses
                    // without range support in the disk budget first.
                    let mut file = match staged {
                        Some(file) => file,
                        None => tempfile::tempfile().map_err(runtime)?,
                    };
                    if let Some((remote, id, expected, schema_hash)) = remote {
                        tokio::runtime::Handle::current().block_on(remote.download(input.disk, |bytes| {
                            input.active()?;
                            file.write_all(bytes).map_err(runtime)
                        }))?;
                        if remote.version(&id, "parquet", &schema_hash, "") != expected {
                            return Err(tl_core::Error::VersionGone(
                                "external input changed after planning".into(),
                            ));
                        }
                    } else if !local {
                        input.stage(&path, &mut file)?;
                    }
                    file.rewind().map_err(runtime)?;
                    match json {
                        Some(schema) => input.jsonl(&mut std::io::BufReader::new(file), schema, &mut emit)?,
                        None => input.file_parquet(file, &mut emit)?,
                    }
                }
            }
            Ok(rows)
        })
        .await
        .map_err(runtime)?
        .map_err(|e| {
            if local || uri.contains("://") { e } else { runtime(format!("{format} input {uri}: {e}")) }
        })
    }

    fn file_parquet(
        &self,
        file: std::fs::File,
        emit: &mut impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        let meta = ArrowReaderMetadata::load(&file, Default::default()).map_err(runtime)?;
        self.parquet(|| file.try_clone().map_err(runtime), meta, |_| Ok(()), emit)
    }

    /// Decode one row group at a time, so a batch never spans two groups
    /// and a ranged reader holds a single group.
    fn parquet<R: ChunkReader + 'static>(
        &self,
        open: impl Fn() -> Result<R>,
        meta: ArrowReaderMetadata,
        mut prefetch: impl FnMut(usize) -> Result<()>,
        emit: &mut impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        // A repository file supplies inline bytes, never storage handles.
        // Reject the internal representation even inside lists or empty files.
        if meta
            .schema()
            .flattened_fields()
            .iter()
            .any(|f| matches!(f.data_type(), DataType::FixedSizeBinary(52)))
        {
            return Err(invalid("Parquet blobs require inline binary data"));
        }
        let expected = u64::try_from(meta.metadata().file_metadata().num_rows()).map_err(runtime)?;
        if expected == 0 {
            // Preserve the actual file schema for normal writer validation.
            emit(layout::declared(&self.schema, RecordBatch::new_empty(meta.schema().clone()))?)?;
        }
        let count = page_rows(meta.schema().fields(), self.ram)?;
        let mut rows = 0u64;
        for group in 0..meta.metadata().num_row_groups() {
            self.active()?;
            prefetch(group)?;
            let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(open()?, meta.clone())
                .with_row_groups(vec![group])
                .with_batch_size(count)
                .build()
                .map_err(runtime)?;
            for batch in reader {
                self.active()?;
                let batch = batch.map_err(runtime)?;
                rows += batch.num_rows() as u64;
                emit(layout::declared(&self.schema, batch)?)?;
            }
        }
        if rows != expected {
            return Err(invalid("incomplete Parquet input"));
        }
        Ok(())
    }

    fn stage(&self, path: &str, file: &mut impl Write) -> Result<()> {
        self.source.stream_file(path, self.disk, |reader| {
            loop {
                self.active()?;
                let bytes = reader.fill_buf().map_err(runtime)?;
                if bytes.is_empty() {
                    return Ok(());
                }
                let count = bytes.len();
                file.write_all(bytes).map_err(runtime)?;
                reader.consume(count);
            }
        })
    }

    fn active(&self) -> Result<()> {
        if self.cancelled.has_changed().is_err() || *self.cancelled.borrow() {
            return Err(runtime("file input cancelled"));
        }
        Ok(())
    }

    fn jsonl(
        &self,
        source: &mut dyn BufRead,
        schema: &Schema,
        emit: &mut impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        // Use the same typed declaration as an SDK edit, including nested tensor axes.
        let schema = tl_columns::inline_schema(tl_sql::arrow_schema(schema)?);
        let mut page = Vec::new();
        let limit = self.ram / 64;
        let rows = page_rows(schema.fields(), self.ram)? as u64;
        let mut offset = 0;
        let mut count = 0;
        loop {
            let size = (&mut *source).take(limit + 1).read_until(b'\n', &mut page).map_err(runtime)? as u64;
            if size > limit {
                return Err(invalid("JSON line exceeds worker memory"));
            }
            count += u64::from(size != 0);
            if count != 0 && (count == rows || size == 0 || page.len() as u64 >= limit) {
                self.active()?;
                emit(tl_columns::decode_json_records(schema.clone(), &page, offset)?)?;
                page.clear();
                offset += count;
                count = 0;
            }
            if size == 0 {
                return Ok(());
            }
        }
    }
}

#[test]
fn parquet_staging_stops_after_cancelled_write() {
    use tl_repo::{GitRepository, Repository};

    struct Cancel {
        stop: watch::Sender<bool>,
        writes: usize,
    }
    impl Write for Cancel {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.writes += 1;
            self.stop.send(true).unwrap();
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let mut init = tl_repo::tool_command("git");
    assert!(init.current_dir(dir.path()).args(["init", "-q"]).status().unwrap().success());
    std::fs::write(dir.path().join("data"), vec![7; 128 * 1024]).unwrap();
    let repo = GitRepository::open(dir.path()).unwrap();
    let source = Arc::new(repo.working_tree(&Default::default()).unwrap());
    let (stop, cancelled) = watch::channel(false);
    let mut output = Cancel { stop, writes: 0 };
    let mut input = Input { schema: vec![], source, cancelled, embedded: true, disk: 8, ram: 0 };
    let err = input.stage("data", &mut output).unwrap_err();
    assert!(err.to_string().contains("exceeds staging capacity"));
    assert_eq!(output.writes, 0);
    input.disk = 128 * 1024;
    let err = input.stage("data", &mut output).unwrap_err();
    assert!(err.to_string().contains("file input cancelled"));
    assert_eq!(output.writes, 1);
}
