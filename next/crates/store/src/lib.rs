//! fg-store (spec §5): store paths, Lance tables, the Lance side of the group commit, op
//! caches, coverage, blobs, the disk caches, the catalog, SQL and system tables, gc.

pub mod blobs;
pub mod commit;
pub mod coverage;
pub mod credentials;
pub mod disk;
pub mod gc;
pub mod layout;
pub mod refs;
pub mod session;
pub mod system;
pub mod tables; // tables/mod.rs declares its own submodules
pub mod auth {
    pub mod policy;
    pub mod registry;
    pub mod stores;
    pub mod sts;
}
pub mod cache {
    pub mod keys;
    pub mod keyset;
    pub mod probe;
    pub mod store;
}
pub mod catalog {
    pub mod db;
    pub mod records;
    pub mod schema;
}
pub mod sql {
    pub mod classify;
    pub mod current;
    pub mod engine;
    pub mod external;
    pub mod functions;
    pub mod json;
    pub mod provider;
    pub mod refs;
    pub mod rewrite;
    pub mod writers;
    pub use engine::{catalog_only, parse};
}

pub use blobs::{Blobs, PackFile, PrunePlan};
pub use catalog::db::{Catalog, CatalogTx, VersionFiles, VersionKind, VersionRow};
pub use commit::{CommitBatch, Committer, Maintenance, Records, RewriteGroup};
pub use coverage::Coverage;
pub use credentials::Credentials;
pub use disk::{BlockCache, IdPages, Pin};
pub use fg_protocol::{Params, VersionRef};
pub use gc::{Collected, DropPlan};
pub use layout::Store;
pub use session::{HeadsHandler, LanceSession};
pub use sql::engine::{CatalogView, SqlContext, SqlEngine, parse, table_data};
pub use tables::{Head, Placed, TableKind, Tables, VersionInfo};
/// `pb::ManifestDelta`, `pb::Manifest`, `pb::DataFragment` as interfaces §2.2 names them.
pub mod pb {
    pub use crate::tables::open::ManifestDelta;
    pub use lance_table::format::pb::{DataFragment, Manifest};
}
// Crate-private helpers every file shares (error mapping, unique names), defined in layout.rs.
pub(crate) use layout::{lance_err, new_uuid, store_err};
