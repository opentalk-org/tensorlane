//! `t.of(T)`: the rows of a yields table whose `type` is `T`, with `T`'s fields as columns.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, AsArray, BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use fg_core::{Error, Result};
use fg_graph::GraphIndex;
use fg_protocol::{NodeKind, NodeSpec};
use fg_store::sql::{Params, Snapshot};
use futures::TryStreamExt;

use super::yields::Scope;
use crate::execution::commit::Write;
use crate::execution::edge::{Msg, Receiver, Sender};
use crate::execution::runtime::Ctx;
use crate::execution::util::{delete_ids, is_user_column, positions, quote, strings};

pub struct OfStage {
    base: String,
    table: String,
    type_name: String,
    fields: Option<Vec<String>>,
    schema: Option<String>,
    /// The yields come from a `by=` call: the first `_pos` element is the partition.
    by: bool,
    scope: Option<Scope>,
}

impl OfStage {
    pub fn new(_ctx: &Arc<Ctx>, index: &GraphIndex<'_>, node: &NodeSpec) -> Result<OfStage> {
        let NodeKind::Of {
            table,
            type_name,
            fields,
            schema,
        } = &node.kind
        else {
            return Err(Error::Planning(format!("{} is not an of()", node.id)));
        };
        let out = index
            .table_of(&node.id)
            .ok_or_else(|| Error::Planning(format!("{} has no table", node.id)))?;
        let by = match index.producers(table).first().copied().map(|n| &n.kind) {
            Some(NodeKind::Call { op, .. }) => index.op(op)?.options.by.is_some(),
            _ => false,
        };
        Ok(OfStage {
            base: table.clone(),
            table: out.to_string(),
            type_name: type_name.clone(),
            fields: fields.clone(),
            schema: schema.clone(),
            by,
            scope: Scope::of(index, &node.id),
        })
    }

    pub async fn run(self, ctx: Arc<Ctx>, mut input: Receiver, out: Option<Sender>) -> Result<()> {
        // The call that yielded last in each partition: with no stored yields table to
        // replace them in, the rows of its earlier attempts and earlier runs go at the end.
        let mut last_call: HashMap<u64, String> = HashMap::new();
        // Rows the yields table no longer holds: rows from before this job, or rows of
        // calls that a later call of their partition replaced. Without them nothing is swept.
        let mut sweep = ctx.tables.latest(&self.table).await?.is_some();
        while let Some(msg) = input.recv().await? {
            ctx.check_cancelled()?;
            if msg.kind.is_deleted() {
                let ids: Vec<String> = strings(&msg.batch, "_id")
                    .into_iter()
                    .flatten()
                    .map(|s| match &self.scope {
                        Some(w) => quote(&format!("{}:{s}", w.name)),
                        None => quote(&s),
                    })
                    .collect();
                for chunk in ids.chunks(1000) {
                    ctx.sink(&self.table)
                        .write(Write::Delete(format!("_id IN ({})", chunk.join(","))))
                        .await?;
                }
                if let Some(o) = &out {
                    let rows = match msg.batch.column_by_name("type") {
                        Some(_) => Msg::deleted_rows(self.select(&msg.batch)?),
                        None => msg,
                    };
                    o.send(rows).await?;
                }
                continue;
            }
            let b = self.select(&msg.batch)?;
            if b.num_rows() == 0 {
                continue;
            }
            if msg.kind.is_fresh() {
                let calls = strings(&b, "_call");
                for (pos, call) in positions(&b).into_iter().zip(calls) {
                    let part = if self.by {
                        pos.get(usize::from(self.scope.is_some()))
                            .copied()
                            .unwrap_or(0)
                    } else {
                        0
                    };
                    if let Some(call) = call
                        && last_call
                            .insert(part, call.clone())
                            .is_some_and(|c| c != call)
                    {
                        sweep = true;
                    }
                }
            }
            if msg.kind.is_fresh() || ctx.tables.latest(&self.table).await?.is_none() {
                sweep |= !msg.kind.is_fresh();
                ctx.sink(&self.table)
                    .write(Write::Upsert(b.clone()))
                    .await?;
            }
            if let Some(o) = &out {
                o.send(Msg::rows(b, msg.kind.is_fresh())).await?;
            }
        }
        ctx.sink(&self.table).flush().await?;
        let (mine, base) = futures::try_join!(
            ctx.tables.latest(&self.table),
            ctx.tables.latest(&self.base)
        )?;
        if let Some(hex) = &self.schema
            && mine.is_none()
        {
            let schema = fg_store::tables::of_schema(&self.table, hex)?;
            ctx.tables
                .create_empty(&self.table, Arc::new(schema))
                .await?;
        }
        if base.is_none() && !last_call.is_empty() {
            self.drop_other_calls(&ctx, &last_call, out.as_ref())
                .await?;
        }
        drop(out);
        if sweep
            && ctx.plan.limit.is_none()
            && mine.is_some_and(|d| {
                self.scope.is_none() || d.schema().field(fg_core::SOURCE_COLUMN).is_some()
            })
            && base.is_some()
        {
            let prefix = match &self.scope {
                Some(w) => format!("{} || ", quote(&format!("{}:", w.name))),
                None => String::new(),
            };
            let sql = format!(
                "SELECT _id FROM \"{}\" WHERE {}",
                self.table,
                Scope::filter(
                    self.scope.as_ref(),
                    &format!(
                        "_id NOT IN (SELECT {prefix}_id FROM \"{}\" WHERE \"type\" = {})",
                        self.base,
                        quote(&self.type_name)
                    )
                )
            );
            let gone = ctx
                .sql
                .query(&sql, &Params::None, &Snapshot::default())
                .await?
                .map_err(Error::sql);
            let sink = ctx.sink(&self.table);
            delete_ids(gone, |p| sink.write(Write::Delete(p))).await?;
            ctx.sink(&self.table).flush().await?;
        }
        Ok(())
    }

    /// Delete the rows no call in `last_call` yielded; readers in this job get the deletes.
    async fn drop_other_calls(
        &self,
        ctx: &Arc<Ctx>,
        last_call: &HashMap<u64, String>,
        out: Option<&Sender>,
    ) -> Result<()> {
        let calls: Vec<String> = last_call.values().map(|c| quote(c)).collect();
        let columns = match out {
            Some(_) => "*, _pos, _job, _parent, _call, _cursor",
            None => "_id",
        };
        let sql = format!(
            "SELECT {columns} FROM \"{}\" WHERE {}",
            self.table.replace('"', "\"\""),
            Scope::filter(
                self.scope.as_ref(),
                &format!("_call IS NULL OR _call NOT IN ({})", calls.join(","))
            )
        );
        let mut rows = ctx
            .sql
            .query(&sql, &Params::None, &Snapshot::default())
            .await?;
        let sink = ctx.sink(&self.table);
        while let Some(b) = rows.try_next().await.map_err(Error::sql)? {
            let ids: Vec<String> = strings(&b, "_id")
                .into_iter()
                .flatten()
                .map(|s| quote(&s))
                .collect();
            for chunk in ids.chunks(1000) {
                sink.write(Write::Delete(format!("_id IN ({})", chunk.join(","))))
                    .await?;
            }
            if let Some(o) = out
                && b.num_rows() > 0
            {
                o.send(Msg::deleted_rows(b)).await?;
            }
        }
        sink.flush().await
    }

    fn select(&self, b: &RecordBatch) -> Result<RecordBatch> {
        let Some(t) = b.column_by_name("type") else {
            return Ok(b.slice(0, 0));
        };
        let t = t.as_string::<i32>();
        let mask = BooleanArray::from(
            (0..t.len())
                .map(|i| !t.is_null(i) && t.value(i) == self.type_name)
                .collect::<Vec<_>>(),
        );
        let f = filter_record_batch(b, &mask).map_err(Error::storage)?;
        let f = match &self.scope {
            Some(w) => w.apply(&f)?,
            None => f,
        };
        let keep: Vec<usize> = (0..f.num_columns())
            .filter(|i| {
                let name = f.schema().field(*i).name().clone();
                if !is_user_column(&name) {
                    return name.starts_with('_') && !name.starts_with("__fg_");
                }
                if name == "type" {
                    return false;
                }
                match &self.fields {
                    Some(fs) => fs.contains(&name),
                    None => f.column(*i).null_count() < f.num_rows(),
                }
            })
            .collect();
        f.project(&keep).map_err(Error::storage)
    }
}
