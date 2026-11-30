//! Catalog tables, each declared once by `records!`, which generates the struct, its DDL for
//! SQLite and Postgres, and the row codec. Ids, keys and states are stored in their text forms
//! and times as microseconds since the epoch, so a generic provider can serve them as SQL.

use crate::{Error, Result, ids::JobId, ids::TableId, key::Key};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Backend {
    Sqlite,
    Postgres,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SqlType {
    Int,
    Text,
    Bool,
    /// Microseconds since the epoch, UTC.
    Time,
}

/// One catalog cell.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Value {
    Null,
    Int(i64),
    Text(String),
    Bool(bool),
}

/// Microseconds since the epoch, UTC.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Time(pub i64);

/// Enums stored and shown as one word per variant.
macro_rules! words {
    ($($name:ident { $($(#[$doc:meta])* $v:ident = $s:literal,)+ })+) => {$(
        #[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
        #[serde(rename_all = "lowercase")]
        pub enum $name { $($(#[$doc])* $v),+ }
        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $($name::$v => $s),+ }
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }
        impl FromStr for $name {
            type Err = Error;
            fn from_str(s: &str) -> Result<$name> {
                let word = [$($name::$v),+].into_iter().find(|w| w.as_str() == s);
                word.ok_or_else(|| Error::Corrupt(format!("{} {s:?}", stringify!($name))))
            }
        }
    )+};
}

words! {
    JobState {
        Queued = "queued",
        Running = "running",
        Succeeded = "succeeded",
        /// Some rows failed (`fg.errors`).
        Partial = "partial",
        Failed = "failed",
        Cancelled = "cancelled",
    }
    TableKind {
        Editable = "editable",
        Op = "op",
        View = "view",
    }
}

/// A Rust type stored in one column.
pub trait Field: Sized {
    const TYPE: SqlType;
    const NULLABLE: bool = false;
    fn to_value(&self) -> Value;
    fn from_value(v: Value) -> Result<Self>;
}

pub trait Record: Sized {
    const TABLE: &'static str;
    const COLUMNS: &'static [(&'static str, SqlType, bool)];
    const KEY: &'static [&'static str];
    fn to_row(&self) -> Vec<Value>;
    fn from_row(row: Vec<Value>) -> Result<Self>;
    fn ddl(b: Backend) -> String {
        let column = |&(name, t, nullable): &(&str, SqlType, bool)| {
            let t = match (t, b) {
                (SqlType::Int | SqlType::Time, Backend::Sqlite) => "INTEGER",
                (SqlType::Int | SqlType::Time, Backend::Postgres) => "BIGINT",
                (SqlType::Text, _) => "TEXT",
                (SqlType::Bool, _) => "BOOLEAN",
            };
            format!("{name} {t}{}", if nullable { "" } else { " NOT NULL" })
        };
        let columns: Vec<_> = Self::COLUMNS.iter().map(column).collect();
        let (columns, key) = (columns.join(", "), Self::KEY.join(", "));
        format!(
            "CREATE TABLE IF NOT EXISTS {} ({columns}, PRIMARY KEY ({key}));\n",
            Self::TABLE
        )
    }
}

fn bad(v: &Value, want: &str) -> Error {
    Error::Corrupt(format!("catalog value {v:?}, expected {want}"))
}

impl Field for u64 {
    const TYPE: SqlType = SqlType::Int;
    fn to_value(&self) -> Value {
        Value::Int(i64::try_from(*self).expect("u64 column over i64::MAX"))
    }
    fn from_value(v: Value) -> Result<u64> {
        match v {
            Value::Int(i) if i >= 0 => Ok(i as u64),
            v => Err(bad(&v, "unsigned integer")),
        }
    }
}

impl Field for TableId {
    const TYPE: SqlType = SqlType::Int;
    fn to_value(&self) -> Value {
        self.0.to_value()
    }
    fn from_value(v: Value) -> Result<TableId> {
        u64::from_value(v).map(TableId)
    }
}

impl Field for Time {
    const TYPE: SqlType = SqlType::Time;
    fn to_value(&self) -> Value {
        Value::Int(self.0)
    }
    fn from_value(v: Value) -> Result<Time> {
        match v {
            Value::Int(i) => Ok(Time(i)),
            v => Err(bad(&v, "time")),
        }
    }
}

impl Field for bool {
    const TYPE: SqlType = SqlType::Bool;
    fn to_value(&self) -> Value {
        Value::Bool(*self)
    }
    fn from_value(v: Value) -> Result<bool> {
        match v {
            Value::Bool(b) => Ok(b),
            v => Err(bad(&v, "bool")),
        }
    }
}

impl Field for String {
    const TYPE: SqlType = SqlType::Text;
    fn to_value(&self) -> Value {
        Value::Text(self.clone())
    }
    fn from_value(v: Value) -> Result<String> {
        match v {
            Value::Text(s) => Ok(s),
            v => Err(bad(&v, "text")),
        }
    }
}

/// Types stored as their text form.
macro_rules! text_field {
    ($($t:ty),+) => {$(
        impl Field for $t {
            const TYPE: SqlType = SqlType::Text;
            fn to_value(&self) -> Value {
                Value::Text(self.to_string())
            }
            fn from_value(v: Value) -> Result<$t> {
                String::from_value(v)?.parse()
            }
        }
    )+};
}
text_field!(JobId, Key, JobState, TableKind);

impl<T: Field> Field for Option<T> {
    const TYPE: SqlType = T::TYPE;
    const NULLABLE: bool = true;
    fn to_value(&self) -> Value {
        self.as_ref().map_or(Value::Null, T::to_value)
    }
    fn from_value(v: Value) -> Result<Option<T>> {
        match v {
            Value::Null => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

macro_rules! records {
    ($($(#[$doc:meta])* $name:ident $table:literal key($($k:ident),+) { $($f:ident: $t:ty),+ $(,)? })+) => {
        $(
            $(#[$doc])*
            #[derive(Clone, PartialEq, Eq, Debug)]
            pub struct $name { $(pub $f: $t),+ }
            impl Record for $name {
                const TABLE: &'static str = $table;
                const COLUMNS: &'static [(&'static str, SqlType, bool)] =
                    &[$((stringify!($f), <$t as Field>::TYPE, <$t as Field>::NULLABLE)),+];
                const KEY: &'static [&'static str] = &[$(stringify!($k)),+];
                fn to_row(&self) -> Vec<Value> {
                    vec![$(self.$f.to_value()),+]
                }
                fn from_row(row: Vec<Value>) -> Result<Self> {
                    let n = row.len();
                    let mut row = row.into_iter();
                    let r = $name { $($f: Field::from_value(row.next().ok_or_else(|| width($table, n))?)?),+ };
                    match row.next() {
                        None => Ok(r),
                        Some(_) => Err(width($table, n)),
                    }
                }
            }
        )+
        /// The DDL of every catalog table.
        pub fn ddl(b: Backend) -> String {
            [$($name::ddl(b)),+].join("")
        }
    };
}

fn width(table: &str, n: usize) -> Error {
    Error::Corrupt(format!("{table} row: {n} columns"))
}

records! {
    Table "tables" key(id) { id: TableId, name: String, kind: TableKind, defined: Time }
    /// The visibility point: the committed version of each table.
    Head "heads" key(table_id) { table_id: TableId, version: u64 }
    Version "versions" key(table_id, version) {
        table_id: TableId, version: u64, job: Option<JobId>, committed: Time, rows: u64,
    }
    Recipe "recipes" key(table_id, column_name, op_key) {
        table_id: TableId, column_name: String, op_key: Key, job: Option<JobId>, defined: Time,
    }
    Job "jobs" key(id) {
        id: JobId, name: Option<String>, status: JobState, submitted: Time, started: Option<Time>,
        finished: Option<Time>, git_commit: Option<String>, git_dirty_hash: Option<String>,
        bundle: Option<Key>, client_host: Option<String>, pinned: bool,
    }
}

#[cfg(test)]
mod tests;
