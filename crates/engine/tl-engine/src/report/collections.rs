//! What collections did, as the store remembers it.
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_api::CollectionMode;
use tl_core::Result;
use tl_refs::RefKeys;
use tl_tables::{decode_cbor, encode_cbor};
use tl_types::{GcMode, GcReport};

use crate::engine::LocalEngine;
use crate::run::update_ref;

/// Collections that the store remembers.
const COLLECTIONS: usize = 64;

/// One collection that deleted something or looked for it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Collection {
    pub at_ms: u64,
    pub mode: GcMode,
    pub deleted_objects: u64,
    pub deleted_bytes: u64,
    pub compacted_packs: u64,
    // Records of older engines lack these.
    #[serde(default)]
    pub expired_failures: u64,
    #[serde(default)]
    pub evicted_commits: u64,
    #[serde(default)]
    pub evicted_bytes: u64,
}

/// What a request for a collection asks for.
pub fn gc_mode(mode: CollectionMode) -> GcMode {
    match mode {
        CollectionMode::Manual => GcMode::Manual,
        CollectionMode::Auto => GcMode::Auto,
        CollectionMode::Compact => GcMode::Compact,
        CollectionMode::Full => GcMode::Full,
    }
}

impl LocalEngine {
    /// The last collections of the store, the newest first.
    pub(super) async fn collections(&self) -> Result<Vec<Collection>> {
        let state = self.stores().refs().get(&RefKeys::control("collections")).await?;
        Ok(state.body.map(|body| decode_cbor(&body)).transpose()?.unwrap_or_default())
    }

    /// Remember a collection that is over.
    pub(crate) async fn note_collection(&self, report: &GcReport) -> Result<()> {
        let done = Collection {
            at_ms: report.server_time_ms,
            mode: report.mode,
            deleted_objects: report.deleted_objects,
            deleted_bytes: report.deleted_bytes,
            compacted_packs: report.compacted_packs,
            expired_failures: report.expired_failures,
            evicted_commits: report.evicted_commits,
            evicted_bytes: report.evicted_bytes,
        };
        let add = |found: Option<&Bytes>| {
            let mut all: Vec<Collection> =
                found.map(|body| decode_cbor(body)).transpose()?.unwrap_or_default();
            all.insert(0, done.clone());
            all.truncate(COLLECTIONS);
            Ok(Some(encode_cbor(&all)?.into()))
        };
        update_ref(&**self.stores().refs(), &RefKeys::control("collections"), add).await.map(drop)
    }
}

#[test]
fn records_of_older_engines_are_still_read() {
    #[derive(Serialize)]
    struct Older {
        at_ms: u64,
        mode: GcMode,
        deleted_objects: u64,
        deleted_bytes: u64,
        compacted_packs: u64,
    }
    let older =
        Older { at_ms: 1, mode: GcMode::Full, deleted_objects: 2, deleted_bytes: 3, compacted_packs: 4 };
    let found: Vec<Collection> = decode_cbor(&encode_cbor(&[older]).unwrap()).unwrap();
    let same = Collection {
        at_ms: 1,
        mode: GcMode::Full,
        deleted_objects: 2,
        deleted_bytes: 3,
        compacted_packs: 4,
        expired_failures: 0,
        evicted_commits: 0,
        evicted_bytes: 0,
    };
    assert_eq!(found, [same]);
}
