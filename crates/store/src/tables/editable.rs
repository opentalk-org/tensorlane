//! Editable tables (literal rows or `p.table(name)`): append, update, delete from any client.
//! Each edit is one commit, so one new version. An edit runs in two phases, as a job's
//! writes do: the process holding the rows (the data node on a cluster) writes them as
//! files (`Prepared`), and the coordinator reserves their positions and commits them
//! (`Tables::commit_edit`). The coordinator reads and writes no table data for it.

use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use fg_core::{Error, Result};
use futures::future::BoxFuture;

use crate::tables::columns::{SystemColumns, with_system_columns};
use crate::tables::handle::{CellWrite, Prepared, Tables, is_stale};

/// The `_id` column of client rows (`id` field, stringified by the client).
fn ids_of(rows: &RecordBatch) -> Result<Vec<String>> {
    let col = rows
        .column_by_name("_id")
        .ok_or_else(|| Error::Definition("rows need an id".into()))?;
    let col = col
        .as_string_opt::<i32>()
        .ok_or_else(|| Error::Definition("_id must be a string".into()))?;
    if col.null_count() > 0 {
        return Err(Error::Definition("every row needs an id".into()));
    }
    Ok(col
        .iter()
        .map(|s| s.unwrap_or_default().to_string())
        .collect())
}

fn user_columns(rows: &RecordBatch) -> RecordBatch {
    let keep: Vec<usize> = (0..rows.num_columns())
        .filter(|&i| !rows.schema().field(i).name().starts_with('_'))
        .collect();
    rows.project(&keep).expect("existing columns")
}

fn check_unique(ids: &[String]) -> Result<()> {
    let mut seen = std::collections::HashSet::with_capacity(ids.len());
    for id in ids {
        if !seen.insert(id) {
            return Err(Error::Definition(format!("duplicate _id {id:?}")));
        }
    }
    Ok(())
}

fn id_predicate(ids: &[String]) -> String {
    let list: Vec<String> = ids
        .iter()
        .map(|id| format!("'{}'", id.replace('\'', "''")))
        .collect();
    format!("_id IN ({})", list.join(","))
}

/// What a client asks of an editable table.
pub enum EditRequest {
    /// Rows appended; positions continue the table's append order.
    Append(RecordBatch),
    /// The table holds exactly these literal rows, in this order.
    Literal {
        rows: RecordBatch,
        hash: String,
    },
    /// Some user columns of one row.
    Update(RecordBatch),
    Delete(String),
}

impl EditRequest {
    /// The rows it writes.
    pub fn batch(&self) -> Option<&RecordBatch> {
        match self {
            EditRequest::Append(b) | EditRequest::Update(b) => Some(b),
            EditRequest::Literal { rows, .. } => Some(rows),
            EditRequest::Delete(_) => None,
        }
    }
}

/// Rows an edit could not write as files (they add or widen columns): the commit writes
/// them as rows.
pub(crate) enum Unprepared {
    Upsert(RecordBatch),
    Cells(RecordBatch),
}

/// One edit, written and ready to commit.
pub struct Edit {
    pub table: String,
    /// Committed first.
    pub(crate) unprepared: Option<Unprepared>,
    /// Committed in order.
    pub prepared: Vec<Prepared>,
    pub written: Vec<String>,
    pub deleted: Vec<String>,
    /// Positions the table holds after it (literal rows are `0..n`).
    pub positions: Option<u64>,
    /// A tag for the version it leads to (`literal-<hash>`).
    pub tag: Option<String>,
    pub rows: u64,
}

pub enum Committed {
    /// The new version (`None`: nothing changed).
    Version(Option<u64>),
    /// The table changed since the edit was written: write it again.
    Stale,
}

/// The coordinator's side of an edit: in-process, or a node runtime's calls to it.
pub trait EditCommitter: Send + Sync {
    /// Declare `table` editable and reserve `n` positions for it; the first one.
    /// Positions for `n` rows, and the head version the edit is written on when the
    /// committer made its manifest known here (`Tables::know_manifest_bytes`).
    fn reserve<'a>(&'a self, table: &'a str, n: u64) -> BoxFuture<'a, Result<(u64, Option<u64>)>>;
    fn commit(&self, edit: Edit) -> BoxFuture<'_, Result<Committed>>;
}

impl Tables {
    /// Run a client's edit of `table`: write it here, have `coord` commit it, write it again
    /// while it is stale; then keep the `_id` index up to date from here.
    pub async fn edit(
        &self,
        coord: &dyn EditCommitter,
        table: &str,
        req: EditRequest,
    ) -> Result<Option<u64>> {
        let (start, mut head) = match &req {
            EditRequest::Append(rows) => {
                let ids = ids_of(rows)?;
                check_unique(&ids)?;
                let (s, h) = coord.reserve(table, ids.len() as u64).await?;
                (Some(s), h)
            }
            EditRequest::Literal { .. } => (Some(coord.reserve(table, 0).await?.0), None),
            _ => (None, None),
        };
        loop {
            // The first write goes on the head the reservation named; a stale one again on
            // the latest version.
            let on = head.take();
            let Some(edit) = self.write_edit(table, &req, start.unwrap_or(0), on).await? else {
                return Ok(None);
            };
            if let Committed::Version(v) = coord.commit(edit).await? {
                return Ok(v);
            }
        }
    }

    /// The first phase of an edit: its rows as files. `None`: literal rows the table holds
    /// already.
    async fn write_edit(
        &self,
        table: &str,
        req: &EditRequest,
        start: u64,
        on: Option<u64>,
    ) -> Result<Option<Edit>> {
        let mut edit = Edit {
            table: table.to_string(),
            unprepared: None,
            prepared: Vec::new(),
            written: Vec::new(),
            deleted: Vec::new(),
            positions: None,
            tag: None,
            rows: 0,
        };
        match req {
            EditRequest::Append(rows) => {
                let ids = ids_of(rows)?;
                let positions = (0..ids.len() as u64).map(|i| vec![start + i]).collect();
                let batch = system_rows(ids.clone(), positions, rows)?;
                self.upsert_edit(&mut edit, table, batch, on).await?;
                edit.written = ids;
            }
            EditRequest::Literal { rows, hash } => {
                let ids = ids_of(rows)?;
                check_unique(&ids)?;
                let tag = literal_tag(hash);
                let existing = self.latest(table).await?;
                if let Some(ds) = &existing
                    && ds.tags().get_version(&tag).await.is_ok()
                {
                    return Ok(None);
                }
                let n = ids.len() as u64;
                let batch = system_rows(ids.clone(), (0..n).map(|i| vec![i]).collect(), rows)?;
                self.upsert_edit(&mut edit, table, batch, None).await?;
                if existing.is_some() {
                    let keep: std::collections::HashSet<&str> =
                        ids.iter().map(String::as_str).collect();
                    let gone = self.ids_where(table, |id| !keep.contains(id)).await?;
                    if !gone.is_empty()
                        && let Some(p) = self.prepare_delete(table, &id_predicate(&gone)).await?
                    {
                        edit.prepared.push(p);
                    }
                }
                edit.positions = Some(n);
                edit.tag = Some(tag);
                edit.written = ids;
            }
            EditRequest::Update(values) => {
                let ids = ids_of(values)?;
                let id = &ids[0];
                self.check_row(table, id).await?;
                let mut fields = vec![Field::new("_id", DataType::Utf8, false)];
                let mut cols = vec![values.column_by_name("_id").unwrap().clone()];
                let user = user_columns(values);
                for (f, c) in user.schema().fields().iter().zip(user.columns()) {
                    fields.push(f.as_ref().clone().with_nullable(true));
                    cols.push(c.clone());
                }
                let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
                    .map_err(Error::storage)?;
                match self.prepare_cells(table, &batch).await? {
                    Some((p, _)) => edit.prepared.push(p),
                    None => edit.unprepared = Some(Unprepared::Cells(batch)),
                }
                edit.rows = 1;
                edit.written = vec![id.clone()];
            }
            EditRequest::Delete(id) => {
                self.check_row(table, id).await?;
                let p = self
                    .prepare_delete(table, &id_predicate(std::slice::from_ref(id)))
                    .await?
                    .ok_or_else(|| Error::NotFound(format!("table {table}")))?;
                edit.prepared.push(p);
                edit.deleted = vec![id.clone()];
            }
        }
        Ok(Some(edit))
    }

    async fn upsert_edit(
        &self,
        edit: &mut Edit,
        table: &str,
        batch: RecordBatch,
        on: Option<u64>,
    ) -> Result<()> {
        edit.rows = batch.num_rows() as u64;
        match self.prepare_upsert_on(table, &batch, on).await? {
            Some(p) => edit.prepared.push(p),
            None => edit.unprepared = Some(Unprepared::Upsert(batch)),
        }
        Ok(())
    }

    async fn check_row(&self, table: &str, id: &str) -> Result<()> {
        let Some(ds) = self.latest(table).await? else {
            return Err(Error::NotFound(format!("table {table}")));
        };
        let n = ds
            .count_rows(Some(format!("_id = '{}'", id.replace('\'', "''"))))
            .await
            .map_err(Error::storage)?;
        if n == 0 {
            return Err(Error::NotFound(format!("row {id:?} in {table}")));
        }
        Ok(())
    }

    /// The second phase of an edit, on the coordinator: its commits, its tag and the edits
    /// journal. Positions and the commit record are the caller's (they are in the catalog).
    pub async fn commit_edit(&self, edit: Edit) -> Result<Committed> {
        let table = &edit.table;
        let mut version = match edit.unprepared {
            Some(Unprepared::Upsert(b)) => self.upsert_rows(table, vec![b]).await?,
            Some(Unprepared::Cells(batch)) => {
                self.write_cells(table, vec![CellWrite { batch }]).await?
            }
            None => None,
        };
        for p in edit.prepared {
            match self.commit_prepared(table, p).await {
                Ok(v) => version = Some(v),
                Err(e) if is_stale(&e) => return Ok(Committed::Stale),
                Err(e) => return Err(e),
            }
        }
        if let Some(tag) = &edit.tag
            && let Some(v) = version.or(self.latest_version(table).await?)
        {
            // Only the last literal rows written stay tagged: rows switched back to earlier
            // literal rows are written again.
            self.untag_literals(table, tag).await?;
            self.tag(table, tag, v).await?;
        }
        if let Some(v) = version {
            self.changes.record(table, v, edit.written, edit.deleted);
        }
        Ok(Committed::Version(version))
    }

    async fn untag_literals(&self, table: &str, keep: &str) -> Result<()> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(());
        };
        let tags = ds.tags().list().await.map_err(Error::storage)?;
        for tag in tags.keys() {
            if tag.starts_with("literal-") && tag != keep {
                ds.tags().delete(tag).await.map_err(Error::storage)?;
            }
        }
        Ok(())
    }
}

impl Edit {
    /// As a node runtime sends it to the coordinator: JSON, and its unprepared rows as the
    /// body.
    pub fn into_wire(self) -> (serde_json::Value, Option<RecordBatch>) {
        let (kind, body) = match self.unprepared {
            Some(Unprepared::Upsert(b)) => (Some("upsert"), Some(b)),
            Some(Unprepared::Cells(b)) => (Some("cells"), Some(b)),
            None => (None, None),
        };
        let prepared: Vec<String> = self.prepared.iter().map(|p| hex(&p.encode())).collect();
        let v = serde_json::json!({
            "table": self.table,
            "unprepared": kind,
            "prepared": prepared,
            "written": self.written,
            "deleted": self.deleted,
            "positions": self.positions,
            "tag": self.tag,
            "rows": self.rows,
        });
        (v, body)
    }

    pub fn from_wire(v: &serde_json::Value, body: Option<RecordBatch>) -> Result<Edit> {
        let bad = || Error::Protocol("a malformed edit".into());
        let strings = |k: &str| -> Result<Vec<String>> {
            serde_json::from_value(v[k].clone()).map_err(|_| bad())
        };
        let unprepared = match (v["unprepared"].as_str(), body) {
            (Some("upsert"), Some(b)) => Some(Unprepared::Upsert(b)),
            (Some("cells"), Some(b)) => Some(Unprepared::Cells(b)),
            (None, _) => None,
            _ => return Err(bad()),
        };
        let prepared = strings("prepared")?
            .iter()
            .map(|h| Prepared::decode(&unhex(h).ok_or_else(bad)?))
            .collect::<Result<_>>()?;
        Ok(Edit {
            table: v["table"].as_str().ok_or_else(bad)?.to_string(),
            unprepared,
            prepared,
            written: strings("written")?,
            deleted: strings("deleted")?,
            positions: v["positions"].as_u64(),
            tag: v["tag"].as_str().map(str::to_string),
            rows: v["rows"].as_u64().unwrap_or(0),
        })
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}

fn system_rows(
    ids: Vec<String>,
    positions: Vec<Vec<u64>>,
    rows: &RecordBatch,
) -> Result<RecordBatch> {
    with_system_columns(
        SystemColumns {
            ids,
            positions,
            job: None,
            parents: None,
            call: None,
        },
        &user_columns(rows),
    )
}

fn literal_tag(hash: &str) -> String {
    format!("literal-{}", &hash[..hash.len().min(24)])
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::Store;
    use arrow::array::{ArrayRef, Int64Array, StringArray};

    use super::*;

    /// The coordinator's side in this process: a position counter and `commit_edit`.
    struct Here<'a> {
        tables: &'a Tables,
        next: AtomicU64,
    }

    impl EditCommitter for Here<'_> {
        fn reserve<'a>(&'a self, _: &'a str, n: u64) -> BoxFuture<'a, Result<(u64, Option<u64>)>> {
            Box::pin(async move { Ok((self.next.fetch_add(n, Ordering::SeqCst), None)) })
        }

        fn commit(&self, edit: Edit) -> BoxFuture<'_, Result<Committed>> {
            let (wire, body) = edit.into_wire();
            Box::pin(async move { self.tables.commit_edit(Edit::from_wire(&wire, body)?).await })
        }
    }

    fn client(ids: &[&str], xs: &[i64]) -> RecordBatch {
        RecordBatch::try_from_iter([
            ("_id", Arc::new(StringArray::from(ids.to_vec())) as ArrayRef),
            ("x", Arc::new(Int64Array::from(xs.to_vec())) as ArrayRef),
        ])
        .unwrap()
    }

    async fn contents(t: &Tables) -> Vec<(String, i64)> {
        let ds = t.latest("t").await.unwrap().unwrap();
        let mut out = Vec::new();
        for b in t
            .scan(&ds, Some(&["_id".into(), "x".into()]), None, 100)
            .await
            .unwrap()
        {
            let ids = b.column(0).as_string::<i32>();
            let xs = b.column(1).as_primitive::<arrow::datatypes::Int64Type>();
            out.extend((0..b.num_rows()).map(|i| (ids.value(i).to_string(), xs.value(i))));
        }
        out.sort();
        out
    }

    #[tokio::test]
    async fn edits_are_written_here_and_committed_there() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let here = Here {
            tables: &t,
            next: AtomicU64::new(0),
        };
        let append = |ids: &[&str], xs: &[i64]| EditRequest::Append(client(ids, xs));
        t.edit(&here, "t", append(&["a", "b"], &[1, 2]))
            .await
            .unwrap();
        // An upsert replaces "a" and appends "c", in one commit.
        let before = t.latest_version("t").await.unwrap().unwrap();
        let v = t
            .edit(&here, "t", append(&["a", "c"], &[10, 3]))
            .await
            .unwrap();
        assert_eq!(v, Some(before + 1));
        let row = |id: &str, x| (id.to_string(), x);
        assert_eq!(
            contents(&t).await,
            vec![row("a", 10), row("b", 2), row("c", 3)]
        );
        t.edit(&here, "t", EditRequest::Update(client(&["b"], &[20])))
            .await
            .unwrap();
        t.edit(&here, "t", EditRequest::Delete("c".into()))
            .await
            .unwrap();
        assert_eq!(contents(&t).await, vec![row("a", 10), row("b", 20)]);
        let literal = || EditRequest::Literal {
            rows: client(&["b", "d"], &[2, 4]),
            hash: "h1".into(),
        };
        assert!(t.edit(&here, "t", literal()).await.unwrap().is_some());
        assert_eq!(contents(&t).await, vec![row("b", 2), row("d", 4)]);
        assert_eq!(
            t.edit(&here, "t", literal()).await.unwrap(),
            None,
            "unchanged"
        );
        let c = t.changes_since("t", 0).unwrap();
        assert!(c.written.contains(&"d".to_string()));
        assert_eq!(c.deleted, vec!["c".to_string()]);
    }
}
