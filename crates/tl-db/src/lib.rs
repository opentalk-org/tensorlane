//! The catalog database: SQLite and PostgreSQL backends behind one transactional key-value contract.
#![forbid(unsafe_code)]
mod backend;
mod cutover;
mod heads;
mod inventory;
mod peek;
mod postgres;
mod relation;
mod sqlite;
mod transaction;

#[cfg(test)]
mod tests;

// The transactional key-value contract every storage crate writes through.
pub use inventory::Inventory;
pub use relation::Relation;
pub use transaction::{Exclusive, LOCATION_BATCH, LOCATION_BYTES, Transaction, decode, encode};

// The backends. tl-owner opens them; other crates only pass `PostgresConfig`.
pub use backend::{Backend, CUTOVER, Database, DatabaseStats};
pub use postgres::{Postgres, PostgresConfig};
pub use sqlite::Sqlite;

// Copying a SQLite catalog to PostgreSQL, for tl-owner.
pub use cutover::{PayloadLocation, cut_over_to_postgres};

// Read-only looks at a catalog without becoming its owner.
pub use peek::{Peek, peek, peek_postgres};

// Watching a branch head for movement.
pub use heads::HeadWatch;
