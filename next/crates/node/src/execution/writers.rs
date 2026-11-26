//! Several writers per table (design §3.3): each writer keeps only its own rows, tagged by
//! `Scope::apply`, and is recorded as its own call `<table>:<writer>`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Builder, ListBuilder, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema};
use async_trait::async_trait;
use fg_core::{Error, Hasher, Result, StoredKey, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{CallRecord, CallStatus, Msg, NodeKind, PosRange, RowKind, SourceArm};

use crate::execution::expand::Scope;
use crate::execution::runtime::Ctx;
use crate::execution::stage::{
    Outlets, Produced, StageSpec, Unit, UnitKind, Variant, output_schema,
};
use crate::execution::util::{pos_after, positions};

const INPUT: &str = "__fg_input";

pub struct WritersOp {
    table: String,
    arms: Vec<SourceArm>,
    by_input: BTreeMap<String, usize>,
    out: Option<Outlets>,
}

impl WritersOp {
    pub fn new(
        _ctx: &Ctx,
        spec: &StageSpec,
        index: &GraphIndex<'_>,
        out: Outlets,
    ) -> Result<WritersOp> {
        let node = index.try_node(&spec.node)?;
        let arms = match &node.kind {
            NodeKind::View { sources, .. } if !sources.is_empty() => sources.clone(),
            _ => return Err(Error::Planning(format!("{} has no sources", node.id))),
        };
        let table = index
            .table_of(&node.id)
            .ok_or_else(|| Error::Planning(format!("{} has no table", node.id)))?;
        let by_input = arms
            .iter()
            .enumerate()
            .map(|(i, a)| (a.table.clone(), i))
            .collect();
        Ok(WritersOp {
            table: table.to_string(),
            arms,
            by_input,
            out: Some(out),
        })
    }

    /// A column writer's column renamed `value` (system columns kept), then the writer's scope.
    fn tag(&self, arm: &SourceArm, rows: &RecordBatch) -> Result<RecordBatch> {
        let Some(c) = &arm.column else {
            return scope(arm).apply(rows);
        };
        let src_field = rows.schema().field_with_name(c).map_err(|_| {
            Error::Storage(format!(
                "{}: writer {} has no column {c}",
                self.table, arm.name
            ))
        })?.clone();
        let value = rows.column_by_name(c).expect("checked above");
        let schema = rows.schema();
        let keep: Vec<usize> = (0..rows.num_columns())
            .filter(|&i| {
                let name = schema.field(i).name();
                name != c && name != "value" && !name.starts_with('~') && !name.starts_with("__fg_")
            })
            .collect();
        let sys = rows.project(&keep).map_err(Error::storage)?;
        let mut fields: Vec<Field> = sys
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(
            Field::new("value", value.data_type().clone(), true)
                .with_metadata(src_field.metadata().clone()),
        );
        let mut cols = sys.columns().to_vec();
        cols.push(value.clone());
        scope(arm).apply(
            &RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Error::storage)?,
        )
    }

    fn check_types(&self, ctx: &Ctx, rows: &RecordBatch, arm: &SourceArm) -> Result<()> {
        let Some((c, new, old)) = fg_store::tables::schema::type_conflict(
            &rows.schema(),
            output_schema(ctx, &self.table)?.as_ref(),
        ) else {
            return Ok(());
        };
        let detail = format!(
            "{}: column {c} is {new} in writer {:?} and {old} in the table",
            self.table, arm.name
        );
        Err(Error::TypeConflict {
            table: self.table.clone(),
            column: c,
            detail,
        })
    }

    fn deleted(&self, arm: &SourceArm, rows: &RecordBatch) -> Result<(Vec<PosRange>, RecordBatch)> {
        // plan gap: a `Deleted` batch without `_pos` names no rows to delete; it still goes on.
        let pos = if rows.column_by_name("_pos").is_some() {
            positions(rows)
        } else {
            Vec::new()
        };
        let ranges = pos
            .into_iter()
            .map(|p| [vec![arm.rank as i64], p].concat())
            .map(|lo| PosRange {
                hi: pos_after(&lo),
                lo,
                call: None,
            })
            .collect();
        Ok((ranges, scope(arm).apply(rows)?))
    }
}

fn scope(arm: &SourceArm) -> Scope {
    Scope {
        name: arm.name.clone(),
        rank: arm.rank,
    }
}

/// `[rank] ++ _pos` for every row of a `_pos` list column.
pub fn writer_pos(rank: u64, pos: &ArrayRef) -> Result<ArrayRef> {
    let list = pos
        .as_list_opt::<i32>()
        .ok_or_else(|| Error::Storage("_pos is not a list".into()))?;
    let mut b = ListBuilder::new(Int64Builder::new()).with_field(Arc::new(Field::new(
        "item",
        DataType::Int64,
        true,
    )));
    for i in 0..list.len() {
        b.values().append_value(rank as i64);
        if !list.is_null(i) {
            b.values()
                .append_slice(list.value(i).as_primitive::<Int64Type>().values());
        }
        b.append(true);
    }
    Ok(Arc::new(b.finish()))
}

fn with_input(rows: &RecordBatch, input: &str) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new_with_metadata(
        rows.schema().fields().clone(),
        HashMap::from([(INPUT.to_string(), input.to_string())]),
    ));
    crate::execution::util::replace_schema(rows.clone(), schema)
}

#[async_trait]
impl Variant for WritersOp {
    async fn misses(
        &self,
        _ctx: &Ctx,
        rows: &RecordBatch,
        _keys: &[StoredKey],
    ) -> Result<Vec<Unit>> {
        Ok(vec![Unit {
            rows: with_input(rows, &self.arms[0].table)?,
            keys: Vec::new(),
            kind: UnitKind::Rows,
        }])
    }

    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced> {
        let input = unit.rows.schema().metadata().get(INPUT).cloned();
        let arm = &self.arms[input
            .and_then(|t| self.by_input.get(&t).copied())
            .unwrap_or(0)];
        let rows = crate::execution::util::replace_schema(
            unit.rows.clone(),
            Arc::new(Schema::new(unit.rows.schema().fields().clone())),
        )?;
        let rows = self.tag(arm, &rows)?;
        self.check_types(ctx, &rows, arm)?;
        Ok(Produced {
            rows: Some(rows),
            ..Produced::empty()
        })
    }

    async fn take(&self, _ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>> {
        let (Some(&i), Some(out)) = (self.by_input.get(input), &self.out) else {
            return Ok(None);
        };
        match &msg.kind {
            RowKind::Fresh | RowKind::Replayed if msg.batch.num_rows() == 0 => Ok(Some(Vec::new())),
            RowKind::Fresh | RowKind::Replayed => Ok(Some(vec![Unit {
                rows: with_input(&msg.batch, input)?,
                keys: Vec::new(),
                kind: UnitKind::Rows,
            }])),
            RowKind::Deleted => {
                let (ranges, rows) = self.deleted(&self.arms[i], &msg.batch)?;
                out.deletes(ranges, Some(rows)).await?;
                Ok(Some(Vec::new()))
            }
            RowKind::Settled(_) | RowKind::ParentEnded { .. } => {
                out.send(msg.clone(), None).await.map(|_| Some(Vec::new()))
            }
            // Fragment ends, cells and blobs name the input's fragments: run_stage's.
            _ => Ok(None),
        }
    }

    async fn end(&mut self, ctx: &Ctx, _out: &Outlets) -> Result<()> {
        self.out.take();
        for arm in &self.arms {
            let version = ctx
                .lease
                .inputs
                .get(&arm.table)
                .map(|h| h.version)
                .or_else(|| ctx.plan.fixed.get(&arm.table).copied())
                .unwrap_or(0);
            let limit = ctx.plan.cap(&arm.table);
            let mut key = Hasher::new("fg-source");
            key.field(self.table.as_bytes())
                .field(arm.name.as_bytes())
                .field(arm.table.as_bytes());
            key.field(&arm.rank.to_le_bytes())
                .field(&version.to_le_bytes())
                .field(&limit.unwrap_or(u64::MAX).to_le_bytes());
            let cursor = serde_json::json!({"table": arm.table, "rank": arm.rank, "version": version, "limit": limit});
            // plan gap: rows per writer are not counted (rows_out 0, as today).
            ctx.publisher.call_end(CallRecord {
                id: new_call_id(),
                job_id: ctx.job.clone(),
                op: format!("{}:{}", self.table, arm.name),
                call_key: key.finish(),
                table: Some(self.table.clone()),
                status: CallStatus::Succeeded,
                rows_out: 0,
                result_blob: None,
                cursor: Some(cursor.to_string()),
                base: None,
                rows_cached: 0,
                gpu_seconds: 0.0,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fg_store::tables::columns::pos_array;

    #[test]
    fn writer_pos_puts_the_rank_first() {
        let pos = pos_array(vec![vec![3], vec![4, 1]]);
        let out = writer_pos(7, &pos).unwrap();
        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "_pos",
                out.data_type().clone(),
                false,
            )])),
            vec![out],
        )
        .unwrap();
        assert_eq!(positions(&b), vec![vec![7, 3], vec![7, 4, 1]]);
    }

    #[test]
    fn input_metadata_is_set() {
        let pos = pos_array(vec![vec![1]]);
        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "_pos",
                pos.data_type().clone(),
                false,
            )])),
            vec![pos],
        )
        .unwrap();
        let tagged = with_input(&b, "src").unwrap();
        assert_eq!(
            tagged.schema().metadata().get(INPUT).map(String::as_str),
            Some("src")
        );
    }
}
