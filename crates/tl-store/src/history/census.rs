//! What removing a store would delete, counted from its catalog without
//! becoming the owner: runs, data branches, commits and the runs still in
//! flight. One read snapshot; never locks, creates or writes a file.
use std::path::Path;
use tl_core::{Result, digest};
use tl_db::{Peek, Relation, Transaction, decode, peek};
use tl_owner::{LastOwner, Run};
use tl_run::{RunId, StoreId};

/// Runs decoded per catalog page while looking for active ones.
const RUN_PAGE: usize = 1024;
/// Active runs named in a census; the count covers the rest.
const NAMED: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreCensus {
    pub store: StoreId,
    pub runs: u64,
    /// Data branches, excluding the failed-run namespace.
    pub branches: u64,
    pub commits: u64,
    /// Runs admitted by the current owner term without an outcome: only a
    /// live owner can still finish them. At most `NAMED` are listed.
    pub active: Vec<RunId>,
    pub active_count: u64,
    /// The bucket namespace when payloads live in object storage, None on disk.
    pub bucket: Option<String>,
    /// Retired, its purge unfinished (`crate::Standing::Retired`).
    pub retired: bool,
    /// Binds a confirmation to this census: it changes with every run,
    /// commit, branch move and owner term.
    pub token: String,
}

/// Count the catalog in `store_dir`. `Ok(None)` without a SQLite catalog.
pub fn store_census(store_dir: &Path) -> Result<Option<StoreCensus>> {
    peek(&store_dir.join("catalog"), |tx| count(tx))
}

impl<S> crate::Store<S> {
    /// The same census through an open owner (a hosted store, SQLite or
    /// PostgreSQL), in one read transaction.
    pub fn census(&self) -> Result<StoreCensus> {
        self.owner.read(|tx, _| count(&tx))
    }
}

/// The reads a census needs, from a peek or an owner's transaction.
trait Catalog {
    fn lookup(&self, relation: Relation, key: &str) -> Result<Option<Vec<u8>>>;
    /// Rows of `relation` outside the key range `skip`.
    fn count(&self, relation: Relation, skip: Option<(&str, &str)>) -> Result<u64>;
    fn rows(&self, relation: Relation, after: &str, limit: usize) -> Result<Vec<(String, Vec<u8>)>>;
}

impl Catalog for Peek<'_> {
    fn lookup(&self, relation: Relation, key: &str) -> Result<Option<Vec<u8>>> {
        self.raw(relation, key)
    }
    fn count(&self, relation: Relation, skip: Option<(&str, &str)>) -> Result<u64> {
        Peek::count(self, relation, skip)
    }
    fn rows(&self, relation: Relation, after: &str, limit: usize) -> Result<Vec<(String, Vec<u8>)>> {
        Peek::rows(self, relation, after, limit)
    }
}

impl Catalog for &dyn Transaction {
    fn lookup(&self, relation: Relation, key: &str) -> Result<Option<Vec<u8>>> {
        Transaction::lookup(*self, relation, key)
    }
    fn count(&self, relation: Relation, skip: Option<(&str, &str)>) -> Result<u64> {
        let (mut total, mut after) = (0u64, String::new());
        loop {
            let page = self.page(relation, "", &after)?;
            let Some(last) = page.last() else { return Ok(total) };
            let outside = |k: &&String| skip.is_none_or(|(low, high)| k.as_str() < low || k.as_str() >= high);
            total += page.iter().filter(outside).count() as u64;
            after = last.clone();
        }
    }
    fn rows(&self, relation: Relation, after: &str, limit: usize) -> Result<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::new();
        let mut after = after.to_owned();
        while out.len() < limit {
            let page = self.page(relation, "", &after)?;
            let Some(last) = page.last().cloned() else { break };
            for key in page.into_iter().take(limit - out.len()) {
                let body = Transaction::lookup(*self, relation, &key)?.ok_or(tl_core::Error::PlanStale)?;
                out.push((key, body));
            }
            after = last;
        }
        Ok(out)
    }
}

fn get<T: serde::de::DeserializeOwned>(
    tx: &impl Catalog,
    relation: Relation,
    key: &str,
) -> Result<Option<T>> {
    tx.lookup(relation, key)?.as_deref().map(decode).transpose()
}

fn count(tx: &impl Catalog) -> Result<StoreCensus> {
    let owner: LastOwner = get(tx, Relation::Authority, "owner")?
        .ok_or_else(|| tl_core::Error::Runtime("catalog has no owner record".into()))?;
    let bucket: Option<String> = get(tx, Relation::Authority, "payload-location")?;
    let runs = tx.count(Relation::Run, None)?;
    let commits = tx.count(Relation::Commit, None)?;
    // Failed refs live under `failed/`; '0' follows '/' in binary order.
    let branches = tx.count(Relation::Branch, Some(("failed/", "failed0")))?;
    let mut moves = Vec::new();
    let mut after = String::new();
    loop {
        let page = tx.rows(Relation::Branch, &after, RUN_PAGE)?;
        let Some((last, _)) = page.last() else { break };
        after = last.clone();
        moves.extend(page.into_iter().flat_map(|(key, body)| [key.into_bytes(), body]));
    }
    let (mut active, mut active_count) = (Vec::new(), 0u64);
    let mut after = String::new();
    loop {
        let page = tx.rows(Relation::Run, &after, RUN_PAGE)?;
        let Some((last, _)) = page.last() else { break };
        after = last.clone();
        for (id, body) in page {
            let run: Run = decode(&body)?;
            if run.outcome.is_none() && run.head.owner_term >= owner.term {
                active_count += 1;
                if active.len() < NAMED {
                    active.push(id);
                }
            }
        }
    }
    let counts = [owner.term, runs, commits, branches].map(u64::to_be_bytes);
    let fields = [owner.store.0.as_bytes()].into_iter().chain(counts.iter().map(|c| &c[..]));
    let token = digest("store-census-v1", fields.chain(moves.iter().map(Vec::as_slice)));
    let retired = tx.lookup(Relation::Authority, tl_owner::RETIREMENT)?.is_some();
    Ok(StoreCensus {
        store: owner.store,
        runs,
        branches,
        commits,
        active,
        active_count,
        bucket,
        retired,
        token,
    })
}
