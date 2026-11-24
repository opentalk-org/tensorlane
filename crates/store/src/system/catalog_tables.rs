use std::sync::Arc;

use crate::catalog::Catalog;
use crate::tables::Tables;
use arrow::array::{
    ArrayRef, BooleanArray, Float64Array, ListBuilder, RecordBatch, StringArray, StringBuilder,
    StructBuilder, TimestampMicrosecondArray, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use fg_core::{Error, Result};

/// System tables served from the catalog.
pub const CATALOG_TABLES: [&str; 6] = ["jobs", "ops", "recipes", "tables", "versions", "workers"];

pub(crate) fn ts() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

pub(crate) fn strings(v: Vec<Option<String>>) -> ArrayRef {
    Arc::new(StringArray::from(v))
}

pub(crate) fn times(v: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC"))
}

pub(crate) fn string_list(values: Vec<Vec<String>>) -> ArrayRef {
    let mut b = ListBuilder::new(StringBuilder::new());
    for v in values {
        for s in v {
            b.values().append_value(s);
        }
        b.append(true);
    }
    Arc::new(b.finish())
}

fn json_strings(s: &str) -> Vec<String> {
    match serde_json::from_str::<serde_json::Value>(s) {
        Ok(serde_json::Value::Array(a)) => a
            .into_iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| v.to_string())
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn input_fields() -> Fields {
    Fields::from(vec![
        Field::new("node", DataType::Utf8, true),
        Field::new("table", DataType::Utf8, true),
        Field::new("version", DataType::UInt64, true),
    ])
}

/// Build one catalog-backed system table (`jobs`, `ops`, `recipes`, `tables`, `workers`);
/// `fg.tables` adds each table's size from `tables`.
pub async fn catalog_table(catalog: &Catalog, tables: &Tables, name: &str) -> Result<RecordBatch> {
    match name {
        "tables" => crate::system::definitions::tables_table(catalog, tables).await,
        "jobs" => {
            let jobs = catalog.jobs().await?;
            let mut inputs =
                ListBuilder::new(StructBuilder::from_fields(input_fields(), jobs.len()));
            for j in &jobs {
                let parsed: Vec<serde_json::Value> =
                    serde_json::from_str(&j.inputs).unwrap_or_default();
                for i in parsed {
                    let s = inputs.values();
                    s.field_builder::<StringBuilder>(0)
                        .unwrap()
                        .append_option(i["node"].as_str());
                    s.field_builder::<StringBuilder>(1)
                        .unwrap()
                        .append_option(i["table"].as_str());
                    s.field_builder::<UInt64Builder>(2)
                        .unwrap()
                        .append_option(i["version"].as_u64());
                    s.append(true);
                }
                inputs.append(true);
            }
            let schema = Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("name", DataType::Utf8, true),
                Field::new("status", DataType::Utf8, false),
                Field::new("submitted", ts(), true),
                Field::new("started", ts(), true),
                Field::new("finished", ts(), true),
                Field::new("git_commit", DataType::Utf8, true),
                Field::new("git_dirty_hash", DataType::Utf8, true),
                Field::new("bundle", DataType::Utf8, true),
                Field::new("client_host", DataType::Utf8, true),
                Field::new(
                    "targets",
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    true,
                ),
                Field::new("pinned", DataType::Boolean, false),
                Field::new(
                    "inputs",
                    DataType::List(Arc::new(Field::new(
                        "item",
                        DataType::Struct(input_fields()),
                        true,
                    ))),
                    true,
                ),
            ]);
            RecordBatch::try_new(
                Arc::new(schema),
                vec![
                    strings(jobs.iter().map(|j| Some(j.id.clone())).collect()),
                    strings(jobs.iter().map(|j| j.name.clone()).collect()),
                    strings(jobs.iter().map(|j| Some(j.status.clone())).collect()),
                    times(jobs.iter().map(|j| Some(j.submitted)).collect()),
                    times(jobs.iter().map(|j| j.started).collect()),
                    times(jobs.iter().map(|j| j.finished).collect()),
                    strings(jobs.iter().map(|j| j.git_commit.clone()).collect()),
                    strings(jobs.iter().map(|j| j.git_dirty_hash.clone()).collect()),
                    strings(jobs.iter().map(|j| j.bundle.clone()).collect()),
                    strings(jobs.iter().map(|j| j.client_host.clone()).collect()),
                    string_list(jobs.iter().map(|j| json_strings(&j.targets)).collect()),
                    Arc::new(BooleanArray::from(
                        jobs.iter().map(|j| j.pinned).collect::<Vec<_>>(),
                    )),
                    Arc::new(inputs.finish()),
                ],
            )
            .map_err(Error::storage)
        }
        "ops" => {
            let ops = catalog.ops().await?;
            let current = crate::system::definitions(catalog).await?.ops_current(&ops);
            let schema = Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("op_key", DataType::Utf8, false),
                Field::new("code_hash", DataType::Utf8, false),
                Field::new("packages", DataType::Utf8, true),
                Field::new(
                    "reaches",
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    true,
                ),
                Field::new("init", DataType::Utf8, true),
                Field::new("args", DataType::Utf8, true),
                Field::new("defined_in_job", DataType::Utf8, true),
                Field::new("doc", DataType::Utf8, true),
                Field::new("current", DataType::Boolean, false),
                Field::new("keeps", DataType::Utf8, true),
            ]);
            RecordBatch::try_new(
                Arc::new(schema),
                vec![
                    strings(ops.iter().map(|o| Some(o.name.clone())).collect()),
                    strings(ops.iter().map(|o| Some(o.op_key.clone())).collect()),
                    strings(ops.iter().map(|o| Some(o.code_hash.clone())).collect()),
                    strings(ops.iter().map(|o| Some(o.packages.clone())).collect()),
                    string_list(ops.iter().map(|o| json_strings(&o.reaches)).collect()),
                    strings(ops.iter().map(|o| Some(o.init.clone())).collect()),
                    strings(ops.iter().map(|o| Some(o.args.clone())).collect()),
                    strings(ops.iter().map(|o| o.defined_in_job.clone()).collect()),
                    strings(ops.iter().map(|o| o.doc.clone()).collect()),
                    Arc::new(BooleanArray::from(current)),
                    strings(ops.iter().map(|o| o.keeps.clone()).collect()),
                ],
            )
            .map_err(Error::storage)
        }
        "recipes" => {
            let rs = catalog.all_recipes().await?;
            let current = crate::system::definitions::recipes_current(&rs, &catalog.drops().await?);
            let schema = Schema::new(vec![
                Field::new("table_name", DataType::Utf8, false),
                Field::new("column", DataType::Utf8, false),
                Field::new("op_key", DataType::Utf8, true),
                Field::new("job", DataType::Utf8, true),
                Field::new("defined", ts(), true),
                Field::new("current", DataType::Boolean, false),
            ]);
            RecordBatch::try_new(
                Arc::new(schema),
                vec![
                    strings(rs.iter().map(|r| Some(r.table_name.clone())).collect()),
                    strings(rs.iter().map(|r| Some(r.column.clone())).collect()),
                    strings(
                        rs.iter()
                            .map(|r| (!r.op_key.is_empty()).then(|| r.op_key.clone()))
                            .collect(),
                    ),
                    strings(rs.iter().map(|r| r.job.clone()).collect()),
                    times(rs.iter().map(|r| Some(r.defined)).collect()),
                    Arc::new(BooleanArray::from(current)),
                ],
            )
            .map_err(Error::storage)
        }
        "versions" => {
            // Project tables only: system tables and op caches are not read by version.
            let vs: Vec<_> = catalog
                .all_versions()
                .await?
                .into_iter()
                .filter(|(t, ..)| !t.starts_with("fg.") && !t.starts_with("cache:"))
                .collect();
            let schema = Schema::new(vec![
                Field::new("table_name", DataType::Utf8, false),
                Field::new("version", DataType::Int64, false),
                Field::new("job", DataType::Utf8, true),
                Field::new("committed", ts(), true),
                Field::new("rows", DataType::Int64, false),
            ]);
            RecordBatch::try_new(
                Arc::new(schema),
                vec![
                    strings(vs.iter().map(|v| Some(v.0.clone())).collect()),
                    Arc::new(arrow::array::Int64Array::from_iter_values(
                        vs.iter().map(|v| v.1),
                    )),
                    strings(vs.iter().map(|v| v.2.clone()).collect()),
                    times(vs.iter().map(|v| Some(v.3)).collect()),
                    Arc::new(arrow::array::Int64Array::from_iter_values(
                        vs.iter().map(|v| v.4),
                    )),
                ],
            )
            .map_err(Error::storage)
        }
        "workers" => {
            let ws = catalog.workers().await?;
            let schema = Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("process", DataType::Utf8, false),
                Field::new("host", DataType::Utf8, true),
                Field::new("env", DataType::Utf8, true),
                Field::new("cpu", DataType::Float64, true),
                Field::new("gpu", DataType::Float64, true),
                Field::new("memory", DataType::Utf8, true),
                Field::new(
                    "ops",
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    true,
                ),
                Field::new("transport", DataType::Utf8, true),
                Field::new("started", ts(), true),
                Field::new("alive", DataType::Boolean, false),
                Field::new("status", DataType::Utf8, false),
                Field::new("reason", DataType::Utf8, true),
            ]);
            RecordBatch::try_new(
                Arc::new(schema),
                vec![
                    strings(ws.iter().map(|w| Some(w.name.clone())).collect()),
                    strings(ws.iter().map(|w| Some(w.process.clone())).collect()),
                    strings(ws.iter().map(|w| Some(w.host.clone())).collect()),
                    strings(ws.iter().map(|w| w.env.clone()).collect()),
                    Arc::new(Float64Array::from(
                        ws.iter().map(|w| w.cpu).collect::<Vec<_>>(),
                    )),
                    Arc::new(Float64Array::from(
                        ws.iter().map(|w| w.gpu).collect::<Vec<_>>(),
                    )),
                    strings(ws.iter().map(|w| Some(w.memory.clone())).collect()),
                    string_list(ws.iter().map(|w| json_strings(&w.ops)).collect()),
                    strings(ws.iter().map(|w| Some(w.transport.clone())).collect()),
                    times(ws.iter().map(|w| Some(w.started)).collect()),
                    Arc::new(BooleanArray::from(
                        ws.iter().map(|w| w.alive).collect::<Vec<_>>(),
                    )),
                    strings(
                        ws.iter()
                            .map(|w| Some(w.status.as_str().to_string()))
                            .collect(),
                    ),
                    strings(ws.iter().map(|w| w.reason.clone()).collect()),
                ],
            )
            .map_err(Error::storage)
        }
        other => Err(Error::NotFound(format!("system table fg.{other}"))),
    }
}
