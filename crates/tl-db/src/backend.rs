//! Backend contract. A write serializes conflicting updates through commit.
//! Reads see a single snapshot. An error rolls back the entire closure.
use crate::{Relation, Transaction, postgres::Postgres, sqlite::Sqlite};
use tl_core::{Result, invalid};

/// Authority record of an unfinished SQLite to PostgreSQL cutover.
pub const CUTOVER: &str = "control/cutover";

pub enum Backend {
    Sqlite(Sqlite),
    Postgres(Postgres),
}

impl Backend {
    pub fn connect(dir: &std::path::Path, create: bool) -> Result<Self> {
        let sqlite = Sqlite::connect(dir, create)?;
        if !create && sqlite.transaction(false, |tx| tx.lookup(Relation::Authority, CUTOVER))?.is_some() {
            return Err(invalid("PostgreSQL cutover in progress, resume with migrate=true"));
        }
        Ok(Self::Sqlite(sqlite))
    }
}

impl Database for Backend {
    fn transaction<T>(&self, write: bool, work: impl FnOnce(&dyn Transaction) -> Result<T>) -> Result<T> {
        match self {
            Self::Sqlite(db) => db.transaction(write, work),
            Self::Postgres(db) => db.transaction(write, work),
        }
    }
    fn stats(&self) -> DatabaseStats {
        match self {
            Self::Sqlite(db) => db.stats(),
            Self::Postgres(db) => db.stats(),
        }
    }
}

#[derive(Default, Debug, Clone, Copy)]
pub struct DatabaseStats {
    pub transactions: u64,
    pub writes: u64,
    pub queries: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub pages_read: u64,
    pub pages_written: u64,
}

pub trait Database: Send + Sync {
    fn transaction<T>(&self, write: bool, work: impl FnOnce(&dyn Transaction) -> Result<T>) -> Result<T>;
    fn stats(&self) -> DatabaseStats;
}
