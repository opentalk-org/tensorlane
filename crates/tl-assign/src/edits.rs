//! Copy only affected blocks. Ordinals in a mask are relative to the old
//! live block. Permanent IDs survive compaction of holes after a deletion.
use crate::jobs::Jobs;
use arrow_array::{RecordBatch, UInt64Array};
use arrow_select::take::take_record_batch;
use tl_columns::take_rows;
use tl_core::{Error, Map, Result, invalid};
use tl_graph::TargetPort;
use tl_owner::Head;
use tl_pack::ReadGrant;
use tl_storage::ObjectStore;
use tl_table::{Affected, Block, Groups, Table};
pub(crate) mod files;
pub(crate) use files::EditBatch;
pub(crate) mod remote;
pub(crate) mod stage;
pub(super) use remote::block_reads;
pub(crate) use stage::StagedEdit;

impl<S: ObjectStore> Jobs<'_, S> {
    async fn keyed(
        self,
        t: &mut Table,
        data: RecordBatch,
        ids: Option<Vec<String>>,
        delete: bool,
        affected: &mut Affected,
    ) -> Result<()> {
        let primary = t.schema.iter().enumerate().filter(|(_, f)| f.key).map(|(i, _)| i).collect::<Vec<_>>();
        if primary.is_empty() && ids.is_none() {
            return Err(invalid("edit requires primary key"));
        }
        let by_id = ids.is_some();
        let keys = if let Some(keys) = ids {
            if !delete {
                tl_columns::validate_batch(&t.schema, &data)?;
            }
            keys
        } else if delete {
            let fields = primary.iter().map(|&i| t.schema[i].clone()).collect();
            tl_columns::validate_batch(&fields, &data)?;
            tl_columns::hash_rows(data.columns())?
        } else {
            tl_columns::validate_batch(&t.schema, &data)?;
            tl_columns::primary_keys(&t.schema, &data)?
        };
        tl_table::tables(self.owner).remember(affected, &keys)?;
        let (grouped, new) = tl_table::tables(self.owner).edit_keys(t, &keys, delete, by_id)?;
        affected.prior = keys;
        for (i, updates) in grouped {
            if delete {
                tl_table::tables(self.owner)
                    .delete_rows(t, i, updates.keys().copied().collect(), &primary, affected)
                    .await?;
                continue;
            }
            let positions = updates.keys().copied().collect::<Vec<_>>();
            let source = updates.values().copied().collect::<Vec<_>>();
            let mut columns = Map::new();
            for (column, values) in data.columns().iter().enumerate() {
                if by_id || !t.schema[column].key {
                    columns.insert(column, take_rows(values, &source)?);
                }
            }
            if !columns.is_empty() {
                let changed =
                    tl_table::tables(self.owner).patch(t, i, &positions, columns, Some(affected)).await?;
                if !changed.is_empty() {
                    let rows = affected.rows.entry(i).or_default();
                    rows.extend(changed);
                    rows.sort_unstable();
                }
            }
        }
        if !new.is_empty() {
            let batch = take_record_batch(&data, &UInt64Array::from(new))
                .map_err(|e| Error::Schema(e.to_string()))?;
            affected.inserted(&batch)?;
            tl_table::tables(self.owner).append_blocks(t, &batch).await?;
        }
        Ok(())
    }
}

pub type BlobRequest<'a> =
    dyn FnMut(Vec<String>) -> futures::future::BoxFuture<'a, Result<Vec<Option<ReadGrant>>>> + Send + 'a;
