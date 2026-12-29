//! Columns of the 13 system tables, each with a type for its rows.
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use tl_core::{Result, runtime};
use tl_graph::{Field, Schema, TypeSpec};

/// Milliseconds since 1970.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Time(pub u64);

/// A type of the columns of system tables.
trait Value: Sized {
    fn ty() -> TypeSpec;
    fn column(values: impl Iterator<Item = Option<Self>>) -> ArrayRef;
}

/// A column with or without missing values.
trait Cell: Sized {
    fn ty() -> TypeSpec;
    fn column(values: impl Iterator<Item = Self>) -> ArrayRef;
}

fn number(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

macro_rules! values {
    ($($type:ty: $spec:ident in $array:ty, $value:ident => $stored:expr;)+) => {$(
        impl Value for $type {
            fn ty() -> TypeSpec {
                TypeSpec::$spec
            }

            fn column(values: impl Iterator<Item = Option<Self>>) -> ArrayRef {
                Arc::new(values.map(|value| value.map(|$value| $stored)).collect::<$array>())
            }
        }

        impl Cell for $type {
            fn ty() -> TypeSpec {
                TypeSpec::$spec
            }

            fn column(values: impl Iterator<Item = Self>) -> ArrayRef {
                <$type as Value>::column(values.map(Some))
            }
        }
    )+};
}

values! {
    String: Str in StringArray, text => text;
    u64: Int in Int64Array, value => number(value);
    f64: Float in Float64Array, value => value;
    bool: Bool in BooleanArray, flag => flag;
    Time: Timestamp in TimestampMicrosecondArray, time => number(time.0).saturating_mul(1000);
}

impl<T: Value> Cell for Option<T> {
    fn ty() -> TypeSpec {
        TypeSpec::Nullable(Box::new(T::ty()))
    }

    fn column(values: impl Iterator<Item = Self>) -> ArrayRef {
        T::column(values)
    }
}

/// The rows of one system table.
pub(crate) trait SystemRow: Clone + Sized {
    const TABLE: &'static str;
    fn schema() -> Schema;
    fn columns(rows: &[Self]) -> Vec<ArrayRef>;

    fn batch(rows: &[Self]) -> Result<RecordBatch> {
        let columns = Self::columns(rows);
        let fields = Self::schema().into_iter().zip(&columns).map(|(field, array)| {
            let nullable = matches!(field.ty, TypeSpec::Nullable(_));
            arrow_schema::Field::new(field.name, array.data_type().clone(), nullable)
        });
        let schema = arrow_schema::Schema::new(fields.collect::<Vec<_>>());
        RecordBatch::try_new(Arc::new(schema), columns).map_err(runtime)
    }
}

macro_rules! tables {
    ($($(#[$doc:meta])* $name:literal: $row:ident { $($column:ident: $type:ty,)+ })+) => {
        $(
            $(#[$doc])*
            #[derive(Clone, Debug, Default, PartialEq)]
            pub(crate) struct $row {
                $(pub $column: $type,)+
            }

            impl SystemRow for $row {
                const TABLE: &'static str = $name;

                fn schema() -> Schema {
                    vec![$(Field::new(stringify!($column), <$type as Cell>::ty()),)+]
                }

                fn columns(rows: &[Self]) -> Vec<ArrayRef> {
                    vec![$(<$type as Cell>::column(rows.iter().map(|row| row.$column.clone())),)+]
                }
            }
        )+

        /// Columns of a system table. `None` for any other name.
        pub(crate) fn schema(table: &str) -> Option<Schema> {
            match table {
                $($name => Some($row::schema()),)+
                _ => None,
            }
        }
    };
}

tables! {
    /// A run. Kept with its commit, like the next three tables.
    "jobs": JobRow {
        id: String,
        name: String,
        description: Option<String>,
        status: String,
        submitted: Time,
        started: Option<Time>,
        finished: Option<Time>,
        parent_job: Option<String>,
        git_sha: Option<String>,
        base_git_sha: Option<String>,
        dirty_worktree: bool,
        run_message: Option<String>,
        targets: String,
        options: String,
        pinned: bool,
    }
    "calls": CallRow {
        id: String,
        job: String,
        op: String,
        op_hash: String,
        call_key: String,
        worker: String,
        attempt: u64,
        status: String,
        rows_in: Option<u64>,
        rows_out: Option<u64>,
        rows_cached: Option<u64>,
        worker_s: Option<f64>,
        wait_s: Option<f64>,
        blob_s: Option<f64>,
        transfer_s: Option<f64>,
        bytes_in: Option<u64>,
        bytes_out: Option<u64>,
        peak_ram_bytes: Option<u64>,
        peak_vram_bytes: Option<u64>,
    }
    "errors": ErrorRow {
        job: String,
        op: String,
        call: Option<String>,
        attempts: u64,
        error_type: String,
        message: String,
        traceback: Option<String>,
        _id: Option<String>,
        time: Time,
    }
    "logs": LogRow {
        job: String,
        op: String,
        worker: String,
        process: String,
        stream: String,
        line: String,
        time: Time,
    }
    "refs": RefRow {
        name: String,
        kind: String,
        commit_id: Option<String>,
        updated_at: Time,
    }
    "pins": PinRow {
        id: String,
        kind: String,
        label: Option<String>,
        lineage_hash: Option<String>,
        snapshot_hash: Option<String>,
        created_at: Time,
    }
    "ops": OpRow {
        name: String,
        hash: String,
        code_hash: Option<String>,
        packages: Option<String>,
        reaches: Option<String>,
        init: Option<String>,
        args: Option<String>,
        doc: Option<String>,
        current: bool,
        keeps: Option<String>,
    }
    "tables": TableRow {
        name: String,
        node: String,
        port: Option<String>,
        rows: u64,
        columns: String,
        version: String,
    }
    "edges": EdgeRow {
        source: String,
        source_port: Option<String>,
        target: String,
        slot: String,
    }
    "nodes": NodeRow {
        id: String,
        name: String,
        kind: String,
        op_hash: String,
        persist: String,
        state: String,
        rows: Option<u64>,
    }
    "workers": WorkerRow {
        id: String,
        addr: String,
        region: String,
        labels: String,
        cpu_millis: u64,
        ram_bytes: u64,
        gpu_millis: u64,
        vram_bytes: Option<u64>,
        free_disk_bytes: u64,
        heartbeat: Time,
    }
    "versions": VersionRow {
        commit_id: String,
        parent: Option<String>,
        job: Option<String>,
        git_sha: Option<String>,
        message: Option<String>,
        tables: u64,
        created_at: Time,
    }
    "projects": ProjectRow {
        id: String,
        name: String,
        current: bool,
        refs_backend: String,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_become_columns_of_the_declared_types() {
        let row = ErrorRow { job: "j".into(), _id: Some("r".into()), time: Time(5), ..ErrorRow::default() };
        let page = ErrorRow::batch(&[row, ErrorRow::default()]).unwrap();
        assert_eq!((page.num_rows(), page.num_columns()), (2, schema("errors").unwrap().len()));
        let id = page.column_by_name("_id").unwrap();
        assert_eq!((id.null_count(), id.is_valid(0)), (1, true));
        assert!(!page.schema_ref().field_with_name("time").unwrap().is_nullable());
        assert_eq!(JobRow::batch(&[]).unwrap().num_rows(), 0);
        assert!(schema("views").is_none());
    }
}
