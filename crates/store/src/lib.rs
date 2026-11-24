//! The project store: Lance dataset locations, content-addressed blobs and the local disk
//! cache (design §8). Works on a local directory (test mode) or an object store URL
//! (`s3://`, `gs://`, R2 through the S3 API).

pub mod auth;
mod blobs;
pub mod cache;
pub mod catalog;
pub mod coverage;
mod credentials;
mod disk;
mod layout;
pub mod partitions;
mod refs;
mod session;
pub mod sql;
pub mod system;
pub mod tables;

pub use blobs::{BLOB_READS, BlobStore};
pub use credentials::{CredentialSource, Credentials, StoreOptions};

pub use layout::{LANCE_FORMAT, Store, Unseen, cache_uri, table_uri};
pub use refs::{batch_blobs, blob_hashes, has_blob_fields, is_blob};
pub use session::LanceSession;
