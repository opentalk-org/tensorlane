//! Parquet files in a directory, and a stage that reads them.
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, RecordBatch};
use async_trait::async_trait;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::{ColumnChunkMetaDataBuilder, ParquetMetaDataReader, ParquetMetaDataWriter};
use parquet::file::properties::WriterProperties;
use tl_core::{Map, Result, invalid};
use tl_graph::{InputSpec, OpKind, OpNode, PersistMode, Schema, TypeSpec};
use tl_objects::{ByteStream, InputFiles, LocalObjects, ObjectEntry, ObjectMeta, Objects, Payload};
use tl_types::{CasToken, WorkKind};
use tl_worker::{AdmissionBudget, LocalWorker, StageSpec, UnitReport, read_receipt};

use crate::support::store::store;
use crate::support::{Stages, config, node, soon, unit, work};

pub const FILE: &str = "rows.parquet";

pub fn nullable(ty: TypeSpec) -> TypeSpec {
    TypeSpec::Nullable(Box::new(ty))
}

pub fn list(ty: TypeSpec) -> TypeSpec {
    TypeSpec::List(Box::new(ty))
}

pub fn tensor(args: &[&str]) -> TypeSpec {
    TypeSpec::Tensor(args.iter().map(|arg| arg.to_string()).collect())
}

pub fn encode(batch: &RecordBatch, properties: WriterProperties) -> Vec<u8> {
    let mut data = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(properties)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    data
}

/// A file with these columns and at most `group` rows in each row group.
pub fn rows(columns: Vec<(&str, ArrayRef)>, group: usize) -> Vec<u8> {
    let batch = RecordBatch::try_from_iter_with_nullable(
        columns.into_iter().map(|(name, column)| (name, column, true)),
    );
    let properties = WriterProperties::builder().set_max_row_group_row_count(Some(group)).build();
    encode(&batch.unwrap(), properties)
}

/// `data` with another footer, in which `change` was made to every column of every row group.
pub fn with_columns(
    data: &[u8],
    change: impl Fn(ColumnChunkMetaDataBuilder) -> ColumnChunkMetaDataBuilder,
) -> Vec<u8> {
    let end = data.len() - 8;
    let footer = end - u32::from_le_bytes(data[end..end + 4].try_into().unwrap()) as usize;
    let mut metadata = ParquetMetaDataReader::decode_metadata(&data[footer..end]).unwrap().into_builder();
    let mut groups = metadata.take_row_groups();
    for chunk in groups.iter_mut().flat_map(|group| group.columns_mut()) {
        *chunk = change(chunk.clone().into_builder()).build().unwrap();
    }
    let mut changed = data[..footer].to_vec();
    let metadata = metadata.set_row_groups(groups).build();
    ParquetMetaDataWriter::new(&mut changed, &metadata).finish().unwrap();
    changed
}

/// The directory of the file, in which it can change between two reads.
struct Files {
    store: LocalObjects,
    place: PathBuf,
    reads: AtomicUsize,
    change: Option<(usize, Vec<u8>)>,
}

impl Files {
    fn change(&self, reads: usize) {
        if let Some((_, data)) = self.change.as_ref().filter(|(after, _)| *after == reads) {
            std::fs::write(self.place.join(FILE), data).unwrap();
        }
    }
}

#[async_trait]
impl Objects for Files {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        self.store.head(key).await
    }
    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        self.store.get(key).await
    }
    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        tag: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        self.change(self.reads.fetch_add(1, Ordering::SeqCst) + 1);
        self.store.get_ranges(key, ranges, tag).await
    }
    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        tag: Option<&CasToken>,
    ) -> Result<ByteStream> {
        self.store.get_stream(key, range, tag).await
    }
    async fn put(&self, _: &str, _: Payload) -> Result<CasToken> {
        Err(invalid("inputs are never written"))
    }
    async fn put_if_absent(&self, _: &str, _: Bytes) -> Result<Option<CasToken>> {
        Err(invalid("inputs are never written"))
    }
    async fn put_if_match(&self, _: &str, _: &CasToken, _: Bytes) -> Result<Option<CasToken>> {
        Err(invalid("inputs are never written"))
    }
    async fn delete_batch(&self, _: &[String]) -> Result<u64> {
        Err(invalid("inputs are never deleted"))
    }
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        self.store.list(prefix, after, limit).await
    }
    async fn server_time_ms(&self) -> Result<u64> {
        self.store.server_time_ms().await
    }
}

pub struct Read {
    pub pages: Vec<RecordBatch>,
    pub report: UnitReport,
    pub reserved: u64,
}

/// Read a file with `ram` bytes, or as many as a stage gets that names none. Another file takes its place before
/// the given number of reads after planning.
pub async fn read_with(
    data: &[u8],
    schema: Schema,
    ram: u64,
    change: Option<(usize, &[u8])>,
) -> Result<Read> {
    let store = store();
    let place = store.dir.path().join("project");
    std::fs::create_dir(&place).unwrap();
    std::fs::write(place.join(FILE), data).unwrap();
    let change = change.map(|(read, data)| (read, data.to_vec()));
    let files = Files { store: LocalObjects::read_only(&place).unwrap(), place, reads: 0.into(), change };
    let version = files.store.head(FILE).await?.unwrap().token;
    files.change(0);
    let inputs = InputFiles::default().allow("", Arc::new(files));
    let op = OpNode {
        id: node("file"),
        kind: OpKind::Input(InputSpec::External { format: "parquet".into(), uri: FILE.into() }),
        op_hash: tl_core::digest("test", ["file"]),
        inputs: Map::new(),
        outputs: Map::from([(String::new(), schema.clone())]),
        persist: PersistMode::Stored,
        actors: vec![],
        hints: Map::new(),
    };
    let stages = Arc::new(Stages::default());
    stages.add("file", move || {
        let mut spec = StageSpec::new(Arc::new(op.clone()), work(&op, WorkKind::Source, 1), "main");
        spec.resources = AdmissionBudget { ram_bytes: ram, ..Default::default() };
        spec.file_version = Some(version.clone());
        spec
    });
    let tables = store.tables.with_inputs(inputs);
    let worker = LocalWorker::new(config(), tables, stages, store.dir.path().join("scratch"))?;
    let report = soon(worker.run_unit(unit("run", "file", PersistMode::Stored))).await?;
    let outputs = Map::from([(String::new(), schema)]);
    let pages = read_receipt(&store.storage, &report.receipt, &outputs).await?.remove("").unwrap();
    Ok(Read { pages, report, reserved: ram })
}

/// All rows of a small file.
pub async fn read(data: &[u8], schema: Schema) -> Result<RecordBatch> {
    let Read { mut pages, report, .. } = read_with(data, schema, 0, None).await?;
    assert_eq!((pages.len(), report.failures.len()), (1, 0));
    Ok(pages.remove(0))
}

pub async fn refusal(data: &[u8], schema: Schema) -> String {
    let error = read(data, schema).await.unwrap_err();
    let text = error.to_string();
    assert!(text.contains(FILE), "{text}");
    text
}

pub fn numbers(column: &ArrayRef) -> Vec<Option<i64>> {
    column.as_primitive::<Int64Type>().iter().collect()
}

/// Eight random-looking bytes for each number.
pub fn noise(i: u64) -> i64 {
    (i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 1) as i64
}
