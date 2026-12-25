//! Tables of one store: immutable roots, the blocks and indexes behind them,
//! and the readers, writers, patches and signed scan grants over them. Only
//! the storage crates may depend on this crate.
#![forbid(unsafe_code)]
#[cfg(test)]
#[path = "tests/blobs.rs"]
mod blobs;
mod changes;
mod columns;
mod coverage;
mod descriptors;
mod filter;
mod gather;
mod identity;
mod layout;
mod overlay;
mod packs;
mod patch;
mod positions;
mod reader;
mod remote;
mod step;
mod table;
mod tables;
mod writer;

// The handle over the tables of one owner, for the storage crates.
pub use tables::{Tables, tables};

// A table root, its blocks and what a scan may skip.
pub use gather::Gather;
pub use positions::Positions;
pub use table::{BLOCK_ROWS, Block, Extents, Pruning, Table};

// Signed scans, issued here and read by a client.
pub use remote::{IssuedGrants, ordered::split_key_ranges, pages::Room};

// Writing a table under a lease. Only assignments create the layout.
pub use descriptors::refresh_descriptors;
pub use packs::Alignment;
pub use writer::{
    Layout, Parent, WriteUnit,
    bundle::{Bundle, Frame, Replacement},
    dense::{DenseWriter, Written},
    live::bind_live,
    ranges::Ranges,
};

// Row filters and their selections.
pub use filter::{Filter, selected::SelectedRows};
pub use step::{MapPrefix, MapStep};

// Edits and the groups they change.
pub use changes::{
    Affected, ChangedPage,
    dependency::Projection,
    groups::{GroupDelta, GroupPatch, Groups, Position, field_sets, register_fields, register_groups},
    import::Membership,
};
pub use patch::{Patch, TableDelta};

// Which part of a unit an output covers.
pub use coverage::{bundle_coverage, delivered_coverage, table_coverage};

// Permanent row IDs of one table.
pub use identity::{allocate_ids, display_ids, read_ids};
