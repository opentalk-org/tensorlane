//! Freeing space, and withdrawing a table.
use tl_api::{Change, Gc};
use tl_core::Result;
use tl_engine::gc_mode;

use super::Local;

impl Local {
    pub(super) async fn gc(&self, gc: Gc) -> Result<Vec<Change>> {
        gc.check()?;
        let (engine, policy) = (self.engine(), &self.opened.retention);
        let stamp = engine.gc_stamp(&self.caller).await?;
        if let Some(table) = gc.drop {
            let left = engine.withdraw(&self.caller, &gc.branch, &table, gc.dry_run, policy).await?.candidate;
            return Ok(vec![Change::Collection {
                dry_run: gc.dry_run,
                target: Some(table),
                protected: left.protected,
                retired_bytes: if gc.dry_run { 0 } else { left.bytes },
                expired_failures: 0,
                reclaimable_bytes: left.bytes,
                deleted_bytes: 0,
                selected: 1,
                selected_bytes: left.bytes,
                stamp,
                mode: gc.mode,
                evicted_commits: 0,
                evicted_bytes: 0,
                compacted_packs: 0,
            }]);
        }
        let done = engine.gc(&self.caller, gc_mode(gc.mode), gc.dry_run, policy).await?;
        let bytes = |when: bool| if when { done.deleted_bytes } else { 0 };
        let mut changes = vec![Change::Collection {
            dry_run: gc.dry_run,
            target: None,
            protected: false,
            retired_bytes: 0,
            expired_failures: done.expired_failures,
            reclaimable_bytes: bytes(gc.dry_run),
            deleted_bytes: bytes(!gc.dry_run),
            selected: done.deleted_objects,
            selected_bytes: done.deleted_bytes,
            stamp,
            mode: gc.mode,
            evicted_commits: done.evicted_commits,
            evicted_bytes: done.evicted_bytes,
            compacted_packs: done.compacted_packs,
        }];
        if gc.dry_run && !gc.brief {
            let left = engine.leftovers(&self.caller, &gc.branch, policy).await?.into_iter();
            changes.extend(left.map(|left| Change::candidate(left, policy, done.server_time_ms)));
        }
        Ok(changes)
    }
}
