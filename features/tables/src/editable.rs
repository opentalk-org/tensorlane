//! Editable tables (literal rows or `p.table(name)`): append, update, delete from any client.
//! Each edit is one commit, so one new version.

use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use fg_catalog::Catalog;
use fg_core::{Error, Result};

use crate::columns::{SystemColumns, with_system_columns};
use crate::tables::{CellWrite, Tables};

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

impl Tables {
    /// Append client rows; positions continue the table's append order.
    pub async fn append(
        &self,
        catalog: &Catalog,
        table: &str,
        rows: &RecordBatch,
    ) -> Result<Option<u64>> {
        let ids = ids_of(rows)?;
        check_unique(&ids)?;
        catalog.ensure_table(table, "editable").await?;
        let start = catalog.reserve_positions(table, ids.len() as i64).await? as u64;
        let positions = (0..ids.len() as u64).map(|i| vec![start + i]).collect();
        let batch = with_system_columns(
            SystemColumns {
                ids: ids.clone(),
                positions,
                job: None,
                parents: None,
                call: None,
            },
            &user_columns(rows),
        )?;
        let v = self.upsert_rows(table, vec![batch]).await?;
        if let Some(v) = v {
            self.changes.record(table, v, ids, vec![]);
        }
        Ok(v)
    }

    /// Make the table hold exactly these literal rows, in this order. Writes nothing (no new
    /// version) when they are unchanged.
    pub async fn sync_literal(
        &self,
        catalog: &Catalog,
        table: &str,
        rows: &RecordBatch,
        content_hash: &str,
    ) -> Result<Option<u64>> {
        catalog.ensure_table(table, "editable").await?;
        let ids = ids_of(rows)?;
        check_unique(&ids)?;
        if let Some(ds) = self.latest(table).await?
            && ds
                .tags()
                .get_version(&literal_tag(content_hash))
                .await
                .is_ok()
        {
            return Ok(None);
        }
        let existed = self.latest(table).await?.is_some();
        let n = ids.len() as u64;
        let positions = (0..n).map(|i| vec![i]).collect();
        let batch = with_system_columns(
            SystemColumns {
                ids: ids.clone(),
                positions,
                job: None,
                parents: None,
                call: None,
            },
            &user_columns(rows),
        )?;
        let mut version = self.upsert_rows(table, vec![batch]).await?;
        if existed {
            let keep: std::collections::HashSet<&str> = ids.iter().map(String::as_str).collect();
            let gone = self.ids_where(table, |id| !keep.contains(id)).await?;
            if let Some(v) = self.delete_ids(table, &gone).await? {
                version = Some(v);
            }
        }
        let current = catalog.table(table).await?.map(|t| t.next_pos).unwrap_or(0);
        if (current as u64) < n {
            catalog.reserve_positions(table, n as i64 - current).await?;
        }
        if let Some(v) = version.or(self.latest_version(table).await?) {
            self.tag(table, &literal_tag(content_hash), v).await?;
        }
        if let Some(v) = version {
            self.changes.record(table, v, ids, vec![]);
        }
        Ok(version)
    }

    /// Update some user columns of one row.
    pub async fn update_row(&self, table: &str, values: &RecordBatch) -> Result<Option<u64>> {
        let ids = ids_of(values)?;
        if self.latest(table).await?.is_none() {
            return Err(Error::NotFound(format!("table {table}")));
        }
        let ds = self.latest(table).await?.unwrap();
        let id = &ids[0];
        if ds
            .count_rows(Some(format!("_id = '{}'", id.replace('\'', "''"))))
            .await
            .map_err(Error::storage)?
            == 0
        {
            return Err(Error::NotFound(format!("row {id:?} in {table}")));
        }
        let mut fields = vec![Field::new("_id", DataType::Utf8, false)];
        let mut cols = vec![values.column_by_name("_id").unwrap().clone()];
        let user = user_columns(values);
        for (f, c) in user.schema().fields().iter().zip(user.columns()) {
            fields.push(f.as_ref().clone().with_nullable(true));
            cols.push(c.clone());
        }
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Error::storage)?;
        let v = self.write_cells(table, vec![CellWrite { batch }]).await?;
        if let Some(v) = v {
            self.changes.record(table, v, vec![id.clone()], vec![]);
        }
        Ok(v)
    }

    pub async fn delete_row(&self, table: &str, id: &str) -> Result<Option<u64>> {
        let predicate = format!("_id = '{}'", id.replace('\'', "''"));
        let found = match self.latest(table).await? {
            Some(ds) => ds
                .count_rows(Some(predicate.clone()))
                .await
                .map_err(Error::storage)?,
            None => 0,
        };
        if found == 0 {
            return Err(Error::NotFound(format!("row {id:?} in {table}")));
        }
        let v = self.delete(table, &predicate).await?;
        if let Some(v) = v {
            self.changes.record(table, v, vec![], vec![id.to_string()]);
        }
        Ok(v)
    }
}

fn literal_tag(hash: &str) -> String {
    format!("literal-{}", &hash[..hash.len().min(24)])
}
