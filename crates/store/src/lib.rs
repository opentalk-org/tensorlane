//! The project store: Lance dataset locations, content-addressed blobs and the local disk
//! cache (design §8). Works on a local directory (test mode) or an object store URL
//! (`s3://`, `gs://`, R2 through the S3 API).

mod blobs;
mod credentials;
mod disk;
mod layout;
mod refs;
mod session;

pub use blobs::{BLOB_CHUNK, BLOB_READS, BlobStore};
pub use credentials::{CredentialSource, Credentials, StoreOptions};

pub use layout::{LANCE_FORMAT, Store, Unseen, cache_uri, table_uri};
pub use refs::{batch_blobs, blob_hashes, has_blob_fields, is_blob};
pub use session::LanceSession;
