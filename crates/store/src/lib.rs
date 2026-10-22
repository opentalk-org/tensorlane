//! The project store: Lance dataset locations, content-addressed blobs and the local disk
//! cache (design §8). Works on a local directory (test mode) or an object store URL
//! (`s3://`, `gs://`, R2 through the S3 API).

mod blobs;
mod credentials;
mod layout;

pub use blobs::BlobStore;
pub use credentials::{CredentialSource, Credentials, StoreOptions};
pub use layout::{CONTRACT_VERSION, Store};
