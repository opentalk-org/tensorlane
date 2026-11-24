//! Stored views as position references (design §8). A filter view whose rows form long runs
//! of its input stores no rows: its dataset holds one row per run, `(fragment, offset,
//! rows)`, the run's rows in that fragment of the input at a fixed version (offsets count
//! rows after deletions, as `LanceFragment.to_table(offset=, limit=)` does). The schema
//! metadata names the input, the version and the columns. Writing references tags that
//! version of the input `fgref.<view hex>.<view version>`, so GC keeps it while that view
//! version is kept.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, RecordBatch, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt64Type};
use fg_core::{Error, Result};
use futures::{Stream, StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::fragment::FragReadConfig;
use lance::dataset::{WriteMode, WriteParams};

use crate::tables::handle::{Tables, lerr};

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
    /// The target of a dataset written by [`Tables::write_refs`]; `None` for a table of rows.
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

    pub async fn push(&mut self, addr: u64) -> Result<()> {
        let (frag, physical) = (addr >> 32, (addr & 0xffff_ffff) as u32);
        if self.fragment.as_ref().map(|f| f.0) != Some(frag) {
            let f = self
                .input
                .get_fragment(frag as usize)
                .ok_or_else(|| Error::Storage(format!("no fragment {frag}")))?;
            let deleted = match f.get_deletion_vector().await.map_err(lerr)? {
                Some(dv) => dv.to_sorted_iter().collect(),
                None => Vec::new(),
            };
            self.fragment = Some((frag, deleted));
        }
        let deleted = &self.fragment.as_ref().unwrap().1;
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

impl Tables {
    /// Replace `view` with references (a new version, whatever it held before) and tag the
    /// input version they point into.
    pub async fn write_refs(
        &self,
        view: &str,
        runs: RecordBatch,
        target: &RefTarget,
    ) -> Result<u64> {
        let schema = Arc::new(
            runs.schema()
                .as_ref()
                .clone()
                .with_metadata(target.metadata()),
        );
        let runs = runs.with_schema(schema.clone()).map_err(Error::storage)?;
        let version = self.overwrite(view, vec![runs], schema).await?;
        self.tag(&target.table, &ref_tag(view, version), target.version)
            .await?;
        Ok(version)
    }

    /// Replace a table with these rows: a new version with their schema.
    pub async fn overwrite(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
        schema: SchemaRef,
    ) -> Result<u64> {
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let mode = match self.latest(table).await? {
            Some(_) => WriteMode::Overwrite,
            None => WriteMode::Create,
        };
        let params = WriteParams {
            mode,
            ..self.create_params(table).await?
        };
        let batches = match schema.field_with_name("_pos") {
            Ok(_) => vec![crate::tables::order::sort_by_pos(
                arrow::compute::concat_batches(&schema, &batches).map_err(Error::storage)?,
            )?],
            Err(_) => batches,
        };
        let reader =
            arrow::record_batch::RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
        let ds = Dataset::write(reader, self.uri(table).as_str(), Some(params))
            .await
            .map_err(lerr)?;
        Ok(ds.version().version)
    }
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
    let projection = Arc::new(input.schema().project(&read).map_err(lerr)?);
    let input = Arc::new(input);
    let out = schema.clone();
    let job = target.job.clone();
    let runs = futures::stream::once(async move {
        refs.scan()
            .try_into_stream()
            .await
            .map(|s| s.map_err(lerr))
            .map_err(lerr)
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
                    .map_err(lerr)?;
                let parts: Vec<RecordBatch> = reader
                    .read_range(o as u32..(o + n) as u32, n as u32)
                    .await
                    .map_err(lerr)?
                    .buffered(1)
                    .try_collect()
                    .await
                    .map_err(lerr)?;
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
    use arrow::array::Int64Array;

    use super::*;
    use crate::tables::columns::{ROWADDR_COLUMN, SystemColumns, with_system_columns};

    fn rows(start: u64, n: u64) -> RecordBatch {
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(
                (start..start + n).map(|i| i as i64),
            )) as ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: (start..start + n).map(|i| format!("r{i:05}")).collect(),
                positions: (start..start + n).map(|i| vec![i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn references_read_back_the_selected_rows_after_deletions() {
        let tmp = fg_testing::TempStore::new();
        let store = crate::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        for start in (0..30_000).step_by(10_000) {
            t.append_rows("base", vec![rows(start, 10_000)])
                .await
                .unwrap();
        }
        // Deleted rows shift the offsets after them.
        t.delete("base", "x % 1000 = 7").await.unwrap();
        let base = t.latest("base").await.unwrap().unwrap();
        let keep = |x: i64| (2_000..9_000).contains(&x) || (15_000..25_000).contains(&x);
        let mut runs = RunBuilder::new(base.clone());
        let mut want = Vec::new();
        let mut scan = t.scan_addressed(&base, None, 4096).await.unwrap();
        while let Some(b) = scan.try_next().await.unwrap() {
            let a = b
                .column_by_name(ROWADDR_COLUMN)
                .unwrap()
                .as_primitive::<UInt64Type>();
            let x = b
                .column_by_name("x")
                .unwrap()
                .as_primitive::<arrow::datatypes::Int64Type>();
            for i in 0..b.num_rows() {
                if keep(x.value(i)) {
                    runs.push(a.value(i)).await.unwrap();
                    want.push(x.value(i));
                }
            }
        }
        assert!(
            runs.runs() < 30,
            "deletions split runs, nothing else: {}",
            runs.runs()
        );
        let target = RefTarget {
            table: "base".into(),
            version: base.version().version,
            columns: vec![("x".into(), "y".into())],
            job: "job-2".into(),
        };
        let v = t
            .write_refs("view", runs.finish().unwrap(), &target)
            .await
            .unwrap();
        assert_eq!(
            t.tag_version("base", &ref_tag("view", v)).await.unwrap(),
            Some(target.version)
        );
        assert_eq!(parse_ref_tag(&ref_tag("view", v)), Some(("view".into(), v)));
        let refs = t.latest("view").await.unwrap().unwrap();
        assert_eq!(RefTarget::of(&refs), Some(target.clone()));
        // Later edits of the input do not change what the references name.
        t.delete("base", "x < 5000").await.unwrap();
        let at = t.at("base", target.version).await.unwrap();
        let (schema, stream) = read_refs(refs, at, target, None).unwrap();
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            ["_id", "_pos", "_job", "y"]
        );
        let got: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        let got: Vec<i64> = got
            .iter()
            .flat_map(|b| {
                b.column(3)
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(got, want);
    }
}
