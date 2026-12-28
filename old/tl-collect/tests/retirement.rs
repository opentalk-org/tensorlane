//! Removal of a whole store over the public API: against the S3 stub and
//! PostgreSQL.
#[path = "retirement/postgres.rs"]
mod postgres;
#[path = "retirement/stub.rs"]
mod stub;
