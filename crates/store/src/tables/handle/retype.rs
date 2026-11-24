use super::*;

/// Cells of a recipe the stored column holds no cell of, of a type the stored one does not
/// hold (an op whose output type changed): the column is dropped, and `add_missing_columns`
/// adds it back with their type and metadata, its other cells NULL (they are stale, design
/// §3.3). The type unification rule holds within one recipe only. Should the process stop
/// in between, the next write adds the column back the same way.
pub(super) async fn retype_for_recipe(ds: &mut Dataset, batch: &RecordBatch) -> Result<()> {
    use arrow::array::FixedSizeBinaryArray;
    let schema = batch.schema();
    for f in schema.fields() {
        let name = f.name();
        if name.starts_with('_') || f.data_type() == &DataType::Null {
            continue;
        }
        let rc = crate::tables::columns::internal_recipe_column(name);
        let (Some(stored), Some(recipes)) =
            (ds.schema().field(name).cloned(), batch.column_by_name(&rc))
        else {
            continue;
        };
        let stored_arrow = Field::from(&stored);
        // Cells that fit the stored type (struct fields None in the whole batch, left out by
        // `drop_null_columns`) are cast to it: not a type change.
        if kind_of(&stored_arrow) == kind_of(f)
            && unify(stored_arrow.data_type(), f.data_type()).as_ref()
                == Some(stored_arrow.data_type())
        {
            continue;
        }
        let Some(recipes) = recipes.as_any().downcast_ref::<FixedSizeBinaryArray>() else {
            continue;
        };
        let incoming: HashSet<&[u8]> = recipes.iter().flatten().collect();
        if incoming.is_empty() || ds.schema().field(&rc).is_none() {
            continue;
        }
        if holds_recipe(ds, &rc, &incoming).await? {
            continue;
        }
        let old_id = stored.id;
        let stale: Vec<String> = ds
            .load_indices()
            .await
            .map_err(lerr)?
            .iter()
            .filter(|i| i.fields.contains(&old_id))
            .map(|i| i.name.clone())
            .collect();
        for i in stale {
            ds.drop_index(&i).await.map_err(lerr)?;
        }
        // Its key and recipe columns share its data files and describe the same stale cells:
        // all three go, and come back as a new column's.
        let key = crate::tables::columns::internal_key_column(name);
        let gone: Vec<&str> = [name.as_str(), key.as_str(), rc.as_str()]
            .into_iter()
            .filter(|c| ds.schema().field(c).is_some())
            .collect();
        ds.drop_columns(&gone).await.map_err(lerr)?;
    }
    Ok(())
}

/// Whether a cell of `ds` has one of `recipes` in recipe column `rc`, read batch by batch
/// up to the first one.
pub(super) async fn holds_recipe(ds: &Dataset, rc: &str, recipes: &HashSet<&[u8]>) -> Result<bool> {
    let mut held = ds
        .scan()
        .project(&[rc])
        .map_err(lerr)?
        .try_into_stream()
        .await
        .map_err(lerr)?;
    while let Some(b) = held.try_next().await.map_err(lerr)? {
        let Some(r) = b
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
        else {
            return Ok(true);
        };
        if r.iter().flatten().any(|k| recipes.contains(k)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Make the dataset able to store `batch`: columns it lacks are added (all NULL), and a
/// column whose stored type is narrower than the unified type (design's unification rule,
/// `schema::unify`) is rewritten at that type. Where the types do not unify, NULL-only
/// parts take the other side's type (`schema::adopt`): a batch's, or the stored column's,
/// rewritten at the type of the batch. Anything else is an error.
pub(super) async fn add_missing_columns(ds: &mut Dataset, batch: &RecordBatch) -> Result<()> {
    let schema = batch.schema();
    let existing = Schema::from(ds.schema());
    for (f, col) in schema.fields().iter().zip(batch.columns()) {
        let Ok(stored) = existing.field_with_name(f.name()) else {
            continue;
        };
        // A column None in every row so far takes the batch's type and metadata (a blob, a
        // dataclass, a pickle).
        if stored.metadata().contains_key(NO_VALUES) && !f.metadata().contains_key(NO_VALUES) {
            if f.data_type() != stored.data_type() {
                Box::pin(widen_column(ds, stored, f.data_type().clone())).await?;
            }
            set_metadata(ds, f.name(), f.metadata().clone()).await?;
            continue;
        }
        let t = match unify(stored.data_type(), f.data_type()) {
            Some(t) => t,
            None if adopt(col, stored.data_type()).is_some() => continue,
            None => widened(stored.data_type(), f.data_type()),
        };
        if &t != stored.data_type() {
            Box::pin(widen_column(ds, stored, t)).await.map_err(|e| {
                Error::Storage(format!(
                    "column {} has type {} but the table stores {} ({e})",
                    f.name(),
                    f.data_type(),
                    stored.data_type()
                ))
            })?;
        }
    }
    let existing = Schema::from(ds.schema());
    let new: Vec<Field> = schema
        .fields()
        .iter()
        .filter(|f| f.data_type() != &DataType::Null && existing.field_with_name(f.name()).is_err())
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    if new.is_empty() {
        return Ok(());
    }
    let with_meta: Vec<(String, std::collections::HashMap<String, String>)> = new
        .iter()
        .filter(|f| !f.metadata().is_empty())
        .map(|f| (f.name().clone(), f.metadata().clone()))
        .collect();
    ds.add_columns(
        NewColumnTransform::AllNulls(Arc::new(Schema::new(new))),
        None,
        None,
    )
    .await
    .map_err(lerr)?;
    // Adding columns keeps types but not field metadata; the metadata tells readers how to
    // rebuild values (dataclass, blob, pickle), so it is set explicitly.
    for (name, meta) in with_meta {
        set_metadata(ds, &name, meta).await?;
    }
    Ok(())
}

pub(super) async fn set_metadata(
    ds: &mut Dataset,
    name: &str,
    meta: std::collections::HashMap<String, String>,
) -> Result<()> {
    ds.update_field_metadata()
        .replace(name, meta.into_iter().collect::<Vec<_>>())
        .map_err(lerr)?
        .await
        .map_err(lerr)?;
    Ok(())
}

/// Rewrite one column at a wider type: the values cast into a new column (data files in
/// the same fragments), the old column dropped, the new one renamed to its name.
pub(super) async fn widen_column(ds: &mut Dataset, stored: &Field, to: DataType) -> Result<()> {
    const TMP: &str = "__fg_widen";
    let name = stored.name().clone();
    // Left by a widening that stopped before its drop.
    if ds.schema().field(TMP).is_some() {
        ds.drop_columns(&[TMP]).await.map_err(lerr)?;
    }
    let out = Arc::new(Schema::new(vec![Field::new(TMP, to.clone(), true)]));
    let mapper = {
        let (name, out, to) = (name.clone(), out.clone(), to.clone());
        move |b: &RecordBatch| -> lance::Result<RecordBatch> {
            let col = b.column_by_name(&name).expect("read column");
            let cast = match unify(col.data_type(), &to) {
                Some(t) if t == to => cast_unified(col, &to)
                    .map_err(|e| lance::Error::invalid_input(e.to_string()))?,
                _ => adopt(col, &to).ok_or_else(|| {
                    lance::Error::invalid_input(format!("{name} holds values of another type"))
                })?,
            };
            RecordBatch::try_new(out.clone(), vec![cast])
                .map_err(|e| lance::Error::invalid_input(e.to_string()))
        }
    };
    ds.add_columns(
        NewColumnTransform::BatchUDF(lance::dataset::BatchUDF {
            mapper: Box::new(mapper),
            output_schema: out,
            result_checkpoint: None,
        }),
        Some(vec![name.clone()]),
        None,
    )
    .await
    .map_err(lerr)?;
    ds.drop_columns(&[name.as_str()]).await.map_err(lerr)?;
    ds.alter_columns(&[lance::dataset::ColumnAlteration::new(TMP.into()).rename(name.clone())])
        .await
        .map_err(lerr)?;
    if !stored.metadata().is_empty() {
        set_metadata(ds, &name, stored.metadata().clone()).await?;
    }
    Ok(())
}
