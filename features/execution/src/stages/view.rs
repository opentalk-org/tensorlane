//! A SQL node (`p.view`). This stage runs the query once its inputs are complete and
//! committed, then makes the view's table hold exactly the result; its key is hash(SQL,
//! params, input versions), so an unchanged view over unchanged inputs is a hit.
//! Row-local views streaming per batch are not implemented yet.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::RecordBatch;
use fg_cache::hash_row_values;
use fg_core::{Error, Hasher, Key, Result, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{CallRecord, CallStatus, NodeKind, NodeSpec, Progress};
use fg_sql::{Params, Snapshot};
use fg_tables::{HASH_COLUMN, SystemColumns, with_system_columns};
use futures::{StreamExt, TryStreamExt};

use crate::edge::{Msg, Sender};
use crate::runtime::Ctx;
use crate::util::{is_user_column, set_column, str_array, strings};

pub struct ViewStage {
    name: String,
    sql: String,
    params: serde_json::Map<String, serde_json::Value>,
    store: bool,
    inputs: Vec<String>,
}

impl ViewStage {
    pub fn new(_ctx: &Arc<Ctx>, index: &GraphIndex<'_>, node: &NodeSpec) -> Result<ViewStage> {
        let NodeKind::View {
            sql,
            params,
            store,
            inputs,
        } = &node.kind
        else {
            return Err(Error::Planning(format!("{} is not a view", node.id)));
        };
        let name = index
            .table_of(&node.id)
            .ok_or_else(|| Error::Planning(format!("view {} has no name", node.id)))?;
        Ok(ViewStage {
            name: name.to_string(),
            sql: sql.clone(),
            params: params.clone().into_iter().collect(),
            store: *store,
            inputs: inputs.clone(),
        })
    }

    pub async fn run(self, ctx: Arc<Ctx>, out: Option<Sender>) -> Result<()> {
        let mut snap = Snapshot::default();
        let mut key = Hasher::new("fg-view");
        key.field(self.sql.as_bytes()).field(
            serde_json::Value::Object(self.params.clone())
                .to_string()
                .as_bytes(),
        );
        for t in &self.inputs {
            ctx.wait_done(t).await?;
            let v = match ctx.plan.fixed.get(t) {
                Some(v) => {
                    snap.versions.insert(t.clone(), *v);
                    *v
                }
                None => ctx.tables.latest_version(t).await?.unwrap_or(0),
            };
            key.field(t.as_bytes()).field(&v.to_le_bytes());
        }
        let key: Key = key.finish();
        if self.store
            && !ctx.refresh(&self.name)
            && let Some(prev) = ctx.control.find_call(key).await?
            && prev.status == CallStatus::Succeeded
            && let Some(ds) = ctx.tables.latest(&self.name).await?
        {
            if let Some(o) = &out {
                let mut s = ctx
                    .tables
                    .scan_stream(&ds, None, None, ctx.config.batch_rows)
                    .await?;
                while let Some(b) = s.next().await {
                    o.send(Msg {
                        batch: b.map_err(Error::storage)?,
                        fresh: false,
                    })
                    .await?;
                }
            }
            return Ok(());
        }
        let params = if self.params.is_empty() {
            Params::None
        } else {
            Params::Named(self.params.clone())
        };
        let result: Vec<RecordBatch> = ctx
            .sql
            .query(&self.sql, &params, &snap)
            .await?
            .try_collect()
            .await
            .map_err(Error::sql)?;
        let mut seen = HashSet::new();
        let mut rows = Vec::new();
        let mut pos = 0u64;
        for b in result {
            if b.num_rows() == 0 {
                continue;
            }
            let ids: Vec<String> = match b.column_by_name("_id") {
                Some(_) => strings(&b, "_id")
                    .into_iter()
                    .map(|s| {
                        s.ok_or_else(|| Error::Sql(format!("view {}: _id is NULL", self.name)))
                    })
                    .collect::<Result<_>>()?,
                None => {
                    return Err(Error::Sql(format!(
                        "view {} must select a unique _id",
                        self.name
                    )));
                }
            };
            for id in &ids {
                if !seen.insert(id.clone()) {
                    return Err(Error::Sql(format!(
                        "view {}: duplicate _id {id:?}",
                        self.name
                    )));
                }
            }
            let keep: Vec<usize> = (0..b.num_columns())
                .filter(|i| is_user_column(b.schema().field(*i).name()))
                .collect();
            let user = b.project(&keep).map_err(Error::storage)?;
            let positions = (0..ids.len() as u64).map(|i| vec![pos + i]).collect();
            pos += ids.len() as u64;
            let mut r = with_system_columns(
                SystemColumns {
                    ids,
                    positions,
                    job: Some(ctx.job_id.clone()),
                    parents: None,
                    call: None,
                },
                &user,
            )?;
            let hashes = hash_row_values(user.columns(), user.num_rows());
            r = set_column(
                &r,
                HASH_COLUMN,
                str_array(hashes.iter().map(|h| Some(h.to_hex())).collect()),
                Default::default(),
            )?;
            rows.push(r);
        }
        if self.store {
            ctx.sink(&self.name).flush().await?;
            ctx.tables.replace_rows(&self.name, rows.clone()).await?;
            if let Some(v) = ctx.tables.latest_version(&self.name).await? {
                ctx.control
                    .committed(fg_protocol::CommitRecord {
                        job_id: ctx.job_id.clone(),
                        table: self.name.clone(),
                        lance_version: v,
                        rows: pos,
                    })
                    .await?;
            }
            ctx.control
                .record_call(CallRecord {
                    id: new_call_id(),
                    job_id: ctx.job_id.clone(),
                    op: self.name.clone(),
                    call_key: key,
                    table: Some(self.name.clone()),
                    status: CallStatus::Succeeded,
                    rows_out: pos,
                    result_blob: None,
                    cursor: None,
                })
                .await?;
        }
        ctx.control.progress(
            &ctx.job_id,
            &self.name,
            Progress {
                rows_in: pos,
                done: pos,
                cached: 0,
                failed: 0,
            },
        );
        if let Some(o) = &out {
            for r in rows {
                o.send(Msg {
                    batch: r,
                    fresh: true,
                })
                .await?;
            }
        }
        Ok(())
    }
}
