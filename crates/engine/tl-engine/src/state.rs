//! The unit cache: complete results by the key of what they were computed from, so that other branches find
//! them. Losing an entry costs work and never correctness, so nothing here can fail a run.
use bytes::Bytes;
use tl_core::{Hash, Result};
use tl_refs::RefKeys;
use tl_run::MIN_ORPHAN_GRACE_S;
use tl_storage::{Storage, TreeEdit};
use tl_tables::{CacheRef, decode_cbor, encode_cbor};
use tl_types::{CasToken, Completion, NodeState, PagePtr, PortCompletion, UnitKey};

use crate::engine::now_ms;
use crate::stores::EngineStores;

const CAS_ATTEMPTS: usize = 4;

/// The entry of a complete result. `None` for one that a cache cannot repeat.
pub(crate) fn completion(key: UnitKey, node: &NodeState) -> Option<Completion> {
    if !node.is_stored() || node.original.is_some() || node.result.journal.is_some() {
        return None;
    }
    let result = &node.result;
    let ports = result.tables.iter().map(|(port, table)| PortCompletion {
        port: port.clone(),
        table: table.clone(),
        rows: table.rows,
    });
    let coverage = &result.proof.coverage;
    Some(Completion {
        unit_key: key,
        ports: ports.collect(),
        scopes: coverage.scopes,
        completed: coverage.completed,
        proof: Some(result.proof.clone()),
        counts: result.counts.clone(),
        routes: result.routes.clone(),
        created_ms: now_ms(),
        op_hash: Some(node.op_hash.clone()),
        ..Completion::default()
    })
}

/// The result behind an entry, if it is whole, belongs to `key`, and its data is there.
fn result(key: &Hash, data: &[u8]) -> Option<tl_types::NodeResult> {
    let completion: Completion = decode_cbor(data).ok()?;
    let whole = completion.is_complete() && completion.unit_key.0 == *key && completion.expired_ms.is_none();
    let proof = completion.proof.filter(|_| whole)?;
    let tables = completion.ports.into_iter().map(|port| (port.port, port.table)).collect();
    let result = tl_types::NodeResult {
        proof,
        tables,
        counts: completion.counts,
        routes: completion.routes,
        journal: None,
    };
    let proof = &result.proof;
    let listed =
        proof.available.len() == proof.ports.len() && proof.available.iter().eq(result.tables.keys());
    listed.then_some(result)
}

impl EngineStores {
    async fn cache_root(&self) -> Result<(Option<PagePtr>, Option<CasToken>)> {
        let state = self.refs().get(RefKeys::cache_units()).await?;
        let root = state.body.as_ref().map(|body| decode_cbor::<CacheRef>(body)).transpose()?;
        Ok((root.map(|cache| cache.root), state.token))
    }

    /// Complete results by key, with one probe of the ref store and one of the tree for what it lacks.
    /// An entry that cannot be read is a miss.
    pub(crate) async fn cached(&self, keys: &[Hash]) -> Vec<Option<tl_types::NodeResult>> {
        let found = self.cached_bytes(keys).await.unwrap_or_else(|_| vec![None; keys.len()]);
        keys.iter().zip(found).map(|(key, data)| result(key, &data?)).collect()
    }

    async fn cached_bytes(&self, keys: &[Hash]) -> Result<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let names: Vec<_> = keys.iter().map(String::as_str).collect();
        let mut found = self.refs().batch_get(&names).await?;
        // Collection expires entries in the tree alone, and gives everybody this long to notice.
        let old = now_ms().saturating_sub(MIN_ORPHAN_GRACE_S * 1000);
        for copy in &mut found {
            let fresh =
                |data: &Bytes| decode_cbor::<Completion>(data).is_ok_and(|known| known.created_ms > old);
            *copy = copy.take().filter(fresh);
        }
        let missing: Vec<_> = (0..keys.len()).filter(|&i| found[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(found);
        }
        let Some(root) = self.cache_root().await?.0 else { return Ok(found) };
        let lookups: Vec<_> = missing.iter().map(|&i| (root, keys[i].as_bytes())).collect();
        let entries = self.storage().tree_get_batch(&lookups, tl_storage::SlabTier::Demand).await?;
        let mut fresh = Vec::new();
        for (i, entry) in missing.into_iter().zip(entries) {
            fresh.extend(entry.clone().map(|data| (keys[i].as_str(), data)));
            found[i] = entry;
        }
        if !fresh.is_empty() {
            self.refs().batch_put(&fresh).await?;
        }
        Ok(found)
    }

    /// Add entries. While others keep changing the cache, or without a store, they are lost.
    pub(crate) async fn remember(&self, entries: &[Completion]) {
        // The caller has published its results already, or not. Either way this changes nothing about them.
        let _lost = self.try_remember(entries).await;
    }

    async fn try_remember(&self, entries: &[Completion]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut records = Vec::with_capacity(entries.len());
        for entry in entries {
            records.push((entry.unit_key.0.as_str(), Bytes::from(encode_cbor(entry)?)));
        }
        let edit = |(key, value): &(&str, Bytes)| TreeEdit {
            key: key.as_bytes().to_vec(),
            value: Some(value.clone()),
        };
        let edits: Vec<_> = records.iter().map(edit).collect();
        for _ in 0..CAS_ATTEMPTS {
            let (root, token) = self.cache_root().await?;
            let next = self.storage().tree_update(root.as_ref(), &edits).await?;
            let body = encode_cbor(&CacheRef { root: next })?;
            if root == Some(next)
                || self.refs().cas(RefKeys::cache_units(), token.as_ref(), Some(body.into())).await?
            {
                return self.refs().batch_put(&records).await;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tl_core::Map;
    use tl_types::{NodeResult, TableHandle, TableRoot};

    use super::*;

    #[test]
    fn only_whole_results_enter_and_leave_the_cache() {
        let port = String::new();
        let mut result = NodeResult::default();
        result.proof.ports = Map::from([(port.clone(), TableHandle::default())]);
        result.proof.available.insert(port.clone());
        (result.proof.coverage.scopes, result.proof.coverage.completed) = (2, 2);
        result.tables.insert(port, TableRoot { rows: 2, ..TableRoot::default() });
        let node = NodeState { result: result.clone(), ..NodeState::default() };
        let key = UnitKey("key".into());
        let entry = completion(key.clone(), &node).unwrap();
        let read = |entry: &Completion| super::result(&key.0, &encode_cbor(entry).unwrap());
        assert_eq!(read(&entry), Some(result));
        assert_eq!(read(&Completion { completed: 1, ..entry.clone() }), None);
        assert_eq!(read(&Completion { unit_key: UnitKey("other".into()), ..entry.clone() }), None);
        assert_eq!(read(&Completion { expired_ms: Some(1), ..entry.clone() }), None);
        assert_eq!(read(&Completion { ports: Vec::new(), ..entry }), None);
        let actor = NodeResult { journal: Some(TableRoot::default()), ..node.result.clone() };
        assert!(completion(key.clone(), &NodeState { result: actor, ..NodeState::default() }).is_none());
        let open = NodeState { gaps: Some(Default::default()), ..node };
        assert!(completion(key, &open).is_none());
    }
}
