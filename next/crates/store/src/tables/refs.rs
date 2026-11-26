//! Stored views as position references (design §8). A filter view whose rows form long runs
//! of its input stores no rows: its dataset holds one row per run, `(fragment, offset,
//! rows)`, the run's rows in that fragment of the input at a fixed version (offsets count
//! rows after deletions). The schema metadata names the input, the version and the columns.
//! A node writes the reference rows as one base file of the view's publish (`write_refs`);
//! the coordinator commits them, and tags the input version `fgref.<view hex>.<view
//! version>` (`Tables::tag_move`), so gc keeps it while that view version is kept.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, RecordBatch, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt64Type};
use fg_core::{Error, Result};
use fg_protocol::{FileRef, FragmentRef};
use futures::{Stream, StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::fragment::FragReadConfig;

use crate::commit::{CommitBatch, Maintenance};
use crate::lance_err;
use crate::layout::Store;
use crate::tables::write::write_fragment;

pub const REF_TABLE: &str = "fg.ref.table";
pub const REF_VERSION: &str = "fg.ref.version";
/// JSON `[[input column, view column], ...]`, user columns only.
pub const REF_COLUMNS: &str = "fg.ref.columns";
/// The job that wrote the references: the `_job` of every row of that view version.
pub const REF_JOB: &str = "fg.ref.job";

/// Rows read per take: bounds the memory of a reference read.
const READ_ROWS: u64 = 8192;
/// Takes in flight per reference read.
const READS_IN_FLIGHT: usize = 8;

/// Where a reference view's rows are.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RefTarget {
    pub table: String,
    pub version: u64,
    pub columns: Vec<(String, String)>,
    pub job: String,
}

impl RefTarget {
    /// The target of a references dataset; `None` for a table of rows.
    pub fn of(ds: &Dataset) -> Option<RefTarget> {
        let m = &ds.schema().metadata;
        Some(RefTarget {
            table: m.get(REF_TABLE)?.clone(),
            version: m.get(REF_VERSION)?.parse().ok()?,
            columns: serde_json::from_str(m.get(REF_COLUMNS)?).ok()?,
            job: m.get(REF_JOB)?.clone(),
        })
    }

    fn metadata(&self) -> HashMap<String, String> {
        HashMap::from([
            (REF_TABLE.to_string(), self.table.clone()),
            (REF_VERSION.to_string(), self.version.to_string()),
            (
                REF_COLUMNS.to_string(),
                serde_json::to_string(&self.columns).unwrap_or_default(),
            ),
            (REF_JOB.to_string(), self.job.clone()),
        ])
    }

    /// The view's schema: `_id`, `_pos`, `_job`, then the columns, typed as in `input`.
    pub fn schema(&self, input: &Dataset) -> Result<SchemaRef> {
        let base = Schema::from(input.schema());
        let mut fields = vec![
            base.field_with_name("_id").map_err(Error::storage)?.clone(),
            base.field_with_name("_pos")
                .map_err(Error::storage)?
                .clone(),
            Field::new("_job", DataType::Utf8, true),
        ];
        for (from, to) in &self.columns {
            let f = base.field_with_name(from).map_err(Error::storage)?;
            fields.push(f.clone().with_name(to));
        }
        Ok(Arc::new(Schema::new(fields)))
    }
}

/// The tag on the input version a view version references.
pub fn ref_tag(view: &str, view_version: u64) -> String {
    let hex: String = view.bytes().map(|b| format!("{b:02x}")).collect();
    format!("fgref.{hex}.{view_version}")
}

/// `(view, view version)` of a tag made by [`ref_tag`].
pub fn parse_ref_tag(tag: &str) -> Option<(String, u64)> {
    let rest = tag.strip_prefix("fgref.")?;
    let (hex, version) = rest.rsplit_once('.')?;
    let bytes: Option<Vec<u8>> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect();
    Some((String::from_utf8(bytes?).ok()?, version.parse().ok()?))
}

/// Runs of selected rows, built from their row addresses in increasing order.
pub struct RunBuilder {
    input: Dataset,
    /// The current fragment and its deleted offsets, sorted.
    fragment: Option<(u64, Vec<u32>)>,
    runs: Vec<(u64, u64, u64)>,
    rows: u64,
}

impl RunBuilder {
    pub fn new(input: Dataset) -> RunBuilder {
        RunBuilder {
            input,
            fragment: None,
            runs: Vec::new(),
            rows: 0,
        }
    }

    /// A row address → runs.
    pub async fn push(&mut self, addr: u64) -> Result<()> {
        let (frag, physical) = (addr >> 32, (addr & 0xffff_ffff) as u32);
        if self.fragment.as_ref().map(|f| f.0) != Some(frag) {
            let f = self
                .input
                .get_fragment(frag as usize)
                .ok_or_else(|| Error::Storage(format!("no fragment {frag}")))?;
            let deleted = match f.get_deletion_vector().await.map_err(lance_err)? {
                Some(dv) => dv.to_sorted_iter().collect(),
                None => Vec::new(),
            };
            self.fragment = Some((frag, deleted));
        }
        let deleted = &self.fragment.as_ref().expect("set above").1;
        let offset = (physical - deleted.partition_point(|d| *d < physical) as u32) as u64;
        self.rows += 1;
        match self.runs.last_mut() {
            Some((f, start, n)) if *f == frag && *start + *n == offset => *n += 1,
            _ => self.runs.push((frag, offset, 1)),
        }
        Ok(())
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn runs(&self) -> usize {
        self.runs.len()
    }

    /// The runs as the rows of a reference dataset.
    pub fn finish(self) -> Result<RecordBatch> {
        let col = |i: usize| -> ArrayRef {
            Arc::new(UInt64Array::from_iter_values(self.runs.iter().map(
                |r| match i {
                    0 => r.0,
                    1 => r.1,
                    _ => r.2,
                },
            )))
        };
        RecordBatch::try_from_iter([("fragment", col(0)), ("offset", col(1)), ("rows", col(2))])
            .map_err(Error::storage)
    }
}

/// The view's reference rows as one base file for the view's publish (dedup D16): the runs
/// with the target in the schema metadata, through `write_fragment`.
/// plan gap: `write_fragment` needs the fragment ref that names the base file; this
/// signature has none, so the file is a new fragment named `data/<uuid>.lance`
/// (`FragmentRef::Id(0)`, its id assigned at build).
pub async fn write_refs(
    store: &Store,
    view: &str,
    runs: RecordBatch,
    target: &RefTarget,
) -> Result<(FileRef, Option<SchemaRef>)> {
    let schema = Arc::new(
        runs.schema()
            .as_ref()
            .clone()
            .with_metadata(target.metadata()),
    );
    let opts = arrow::array::RecordBatchOptions::new().with_row_count(Some(runs.num_rows()));
    let runs = RecordBatch::try_new_with_options(schema.clone(), runs.columns().to_vec(), &opts)
        .map_err(Error::storage)?;
    let (file, _) = write_fragment(store, view, schema.as_ref(), FragmentRef::Id(0), runs).await?;
    Ok((file, Some(schema)))
}

/// The batch that replaces `view` with an empty version of `schema`, kind `Drop` (the
/// coordinator queues it, spec 5.56).
pub fn overwrite(view: &str, schema: SchemaRef) -> CommitBatch {
    CommitBatch::maintenance(view, Maintenance::Overwrite(schema))
}

/// Takes of at most `READ_ROWS` rows covering the runs of one batch of a reference dataset.
fn takes(b: &RecordBatch) -> Vec<Result<(u64, u64, u64)>> {
    let col = |n: &str| match b.column_by_name(n) {
        Some(c) => Ok(c.as_primitive::<UInt64Type>().clone()),
        None => Err(Error::Storage(format!("reference dataset without {n}"))),
    };
    let (f, o, r) = match (col("fragment"), col("offset"), col("rows")) {
        (Ok(f), Ok(o), Ok(r)) => (f, o, r),
        (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => return vec![Err(e)],
    };
    let mut out = Vec::new();
    for i in 0..b.num_rows() {
        let (mut at, end) = (o.value(i), o.value(i) + r.value(i));
        while at < end {
            let n = READ_ROWS.min(end - at);
            out.push(Ok((f.value(i), at, n)));
            at += n;
        }
    }
    out
}

/// The rows of a reference view version, in its input's order: `refs` is the view's dataset,
/// `input` its input at the version the references name. `columns`: the view columns wanted
/// (`None`: all), in the view schema's order.
pub fn read_refs(
    refs: Dataset,
    input: Dataset,
    target: RefTarget,
    columns: Option<Vec<String>>,
) -> Result<(
    SchemaRef,
    impl Stream<Item = Result<RecordBatch>> + Send + 'static,
)> {
    let full = target.schema(&input)?;
    let wanted: Vec<usize> = match &columns {
        Some(c) => c
            .iter()
            .map(|n| full.index_of(n).map_err(Error::storage))
            .collect::<Result<_>>()?,
        None => (0..full.fields().len()).collect(),
    };
    let schema = Arc::new(full.project(&wanted).map_err(Error::storage)?);
    // Input columns to read, and how each output column is made.
    let mut read: Vec<String> = Vec::new();
    let mut make: Vec<Option<usize>> = Vec::new();
    for f in schema.fields() {
        let name = f.name();
        if name == "_job" {
            make.push(None);
            continue;
        }
        let from = match name.as_str() {
            "_id" | "_pos" => name.clone(),
            _ => target
                .columns
                .iter()
                .find(|(_, to)| to == name)
                .map(|(from, _)| from.clone())
                .ok_or_else(|| Error::Storage(format!("no column {name}")))?,
        };
        make.push(Some(read.len()));
        read.push(from);
    }
    let projection = Arc::new(input.schema().project(&read).map_err(lance_err)?);
    let input = Arc::new(input);
    let out = schema.clone();
    let job = target.job.clone();
    let runs = futures::stream::once(async move {
        refs.scan()
            .try_into_stream()
            .await
            .map(|s| s.map_err(lance_err))
            .map_err(lance_err)
    })
    .try_flatten()
    .map_ok(|b| futures::stream::iter(takes(&b)))
    .try_flatten();
    let rows = runs
        .map_ok(move |(f, o, n)| {
            let (input, projection) = (input.clone(), projection.clone());
            async move {
                let frag = input.get_fragment(f as usize).ok_or_else(|| {
                    Error::VersionGone(format!("fragment {f} of a referenced version"))
                })?;
                let reader = frag
                    .open(&projection, FragReadConfig::default())
                    .await
                    .map_err(lance_err)?;
                let parts: Vec<RecordBatch> = reader
                    .read_range(o as u32..(o + n) as u32, n as u32)
                    .await
                    .map_err(lance_err)?
                    .buffered(1)
                    .try_collect()
                    .await
                    .map_err(lance_err)?;
                let schema = Arc::new(Schema::from(projection.as_ref()));
                arrow::compute::concat_batches(&schema, &parts).map_err(Error::storage)
            }
        })
        .try_buffered(READS_IN_FLIGHT)
        .map(move |b: Result<RecordBatch>| {
            let b = b?;
            let cols: Vec<ArrayRef> = make
                .iter()
                .map(|m| match m {
                    Some(i) => b.column(*i).clone(),
                    None => Arc::new(StringArray::from(vec![job.as_str(); b.num_rows()])),
                })
                .collect();
            RecordBatch::try_new_with_options(
                out.clone(),
                cols,
                &arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
            )
            .map_err(Error::storage)
        });
    Ok((schema, rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ref_tags_round_trip() {
        let t = ref_tag("my view", 12);
        assert!(t.starts_with("fgref."));
        assert_eq!(parse_ref_tag(&t), Some(("my view".to_string(), 12)));
        assert_eq!(parse_ref_tag("literal-abc"), None);
    }
}
