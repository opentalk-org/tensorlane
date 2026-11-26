//! `follow=True` (design §3.4, spec 3.38, 5.64, 7.18): followers, settle markers, followed views.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray};
use arrow::buffer::Buffer;
use arrow_schema::Schema;
use fg_core::{Error, Key, Result, StoredKey};
use fg_protocol::{Body, BodyIdx, FragmentRef, Notice, VersionRef};
use fg_store::cache::keys::hash_row_values;
use fg_store::tables::Head;
use fg_store::tables::columns::{KEY_COLUMN, key_at};
use fg_store::tables::read::{self, Changes, DIFF_ROWS, Order};
use futures::TryStreamExt;
use lance::Dataset;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};

use crate::execution::edge::{Kind, Msg, MsgExt};
use crate::execution::runtime::Ctx;
use crate::execution::stage::Outlets;
use crate::execution::util::strings;

const ID_BATCH: usize = 1000;
const DIFF_PASSES: usize = 4;

/// One batch as `Deleted` (full old rows, C2) or `Fresh`; returns its rows.
async fn send(
    out: &Outlets,
    b: RecordBatch,
    deleted: bool,
    fragment: Option<FragmentRef>,
) -> Result<u64> {
    let n = b.num_rows() as u64;
    if n > 0 {
        out.send(
            if deleted {
                Msg::deleted_rows(b)
            } else {
                Msg::rows(b, true, fragment)
            },
            fragment,
        )
        .await?;
    }
    Ok(n)
}

async fn send_ids(out: &Outlets, ds: &Dataset, ids: &[&str], deleted: bool) -> Result<u64> {
    if ids.is_empty() {
        return Ok(0);
    }
    if !deleted {
        return send_fresh_ids(out, ds, ids).await;
    }
    let columns: Vec<String> = ds.schema().fields.iter().map(|f| f.name.clone()).collect();
    let mut n = 0;
    for chunk in ids.chunks(ID_BATCH) {
        n += send(
            out,
            read::by_ids(ds, &StringArray::from(chunk.to_vec()), &columns).await?,
            true,
            None,
        )
        .await?;
    }
    Ok(n)
}

/// Sends fresh rows grouped by their true Lance fragment id, emitting `FragmentEnd` per fragment.
async fn send_fresh_ids(out: &Outlets, ds: &Dataset, ids: &[&str]) -> Result<u64> {
    if ids.is_empty() {
        return Ok(0);
    }
    let columns: Vec<String> = ds.schema().fields.iter().map(|f| f.name.clone()).collect();
    let proj = ds
        .schema()
        .project(columns.as_slice())
        .map_err(Error::storage)?;
    let mut by_frag: BTreeMap<u64, Vec<(Vec<i64>, u64)>> = BTreeMap::new();
    for chunk in ids.chunks(ID_BATCH) {
        let found = read::existing_rows(ds, chunk).await?;
        for (_, (addr, origin)) in found {
            by_frag.entry(addr >> 32).or_default().push((origin.pos, addr));
        }
    }
    let mut total = 0u64;
    for (frag_id, mut entries) in by_frag {
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        let fragment = FragmentRef::Id(frag_id);
        let mut frows = 0u64;
        for chunk in entries.chunks(ID_BATCH) {
            let addrs: Vec<u64> = chunk.iter().map(|(_, addr)| *addr).collect();
            let batch = ds
                .take_rows(&addrs, proj.clone())
                .await
                .map_err(Error::storage)?;
            frows += send(out, batch, false, Some(fragment)).await?;
        }
        total += frows;
        if frows > 0 {
            out.send(
                Msg::marker(Kind::FragmentEnd { fragment, rows: frows }, Some(fragment)),
                Some(fragment),
            )
            .await?;
        }
    }
    Ok(total)
}

async fn send_all(out: &Outlets, ds: &Dataset, deleted: bool) -> Result<u64> {
    if deleted {
        let mut s = read::scan(ds, &[], None, Order::Pos)?;
        let mut n = 0;
        while let Some(b) = s.try_next().await.map_err(Error::storage)? {
            n += send(out, b, true, None).await?;
        }
        return Ok(n);
    }
    let mut n = 0;
    for f in ds.manifest().fragments.iter() {
        let fragment = FragmentRef::Id(f.id);
        let mut scan = ds.scan();
        scan.with_fragments(vec![f.clone()]);
        scan.scan_in_order(true);
        let mut s = scan.try_into_stream().await.map_err(Error::storage)?;
        let mut frows = 0u64;
        while let Some(b) = s.try_next().await.map_err(Error::storage)? {
            frows += send(out, b, false, Some(fragment)).await?;
        }
        n += frows;
        if frows > 0 {
            out.send(
                Msg::marker(Kind::FragmentEnd { fragment, rows: frows }, Some(fragment)),
                Some(fragment),
            )
            .await?;
        }
    }
    Ok(n)
}

fn inline_rows(body: Option<&Body>, idx: Option<BodyIdx>) -> Result<Option<RecordBatch>> {
    match (body, idx) {
        (Some(body), Some(i)) => Ok(Some(fg_protocol::ipc_decode(Buffer::from(
            body.get(i)?.to_vec(),
        ))?)),
        _ => Ok(None),
    }
}

/// Follows a followed editable table: per commit `Deleted` old rows, `Fresh` rows, `Settled(v)`.
pub struct Follower {
    table: String,
    version: u64,
    held: Option<Dataset>,
    /// Computed columns written by this job on `table`, ignored when diffing commits.
    ignore_columns: HashSet<String>,
    notices: broadcast::Receiver<Notice>,
    out: Outlets,
}

impl Follower {
    #[allow(dead_code)]
    pub async fn new(ctx: &Ctx, table: &str, out: Outlets) -> Result<Self> {
        Self::new_with_notices(ctx, table, out, ctx.control.committed()).await
    }

    pub async fn new_with_notices(
        ctx: &Ctx,
        table: &str,
        out: Outlets,
        notices: broadcast::Receiver<Notice>,
    ) -> Result<Self> {
        let (version, held) = match ctx.lease.inputs.get(table) {
            Some(head) if head.version > 0 => (head.version, Some(ctx.open_input(table).await?)),
            Some(head) => (head.version, None),
            None if fg_graph::APPENDED_TABLES.contains(&table) => (0, None),
            None => {
                return Err(Error::Planning(format!(
                    "{table} is not an input of this lease"
                )));
            }
        };
        let ignore_columns: HashSet<String> = ctx
            .graph
            .table(table)
            .map(|t| {
                t.columns
                    .iter()
                    .filter(|c| ctx.plan.listed.contains(&c.node))
                    .map(|c| c.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        Ok(Follower {
            table: table.to_string(),
            version,
            held,
            ignore_columns,
            notices,
            out,
        })
    }

    /// The next notice; Err(Lagged) passes through, None when closed.
    async fn recv(&mut self, ctx: &Ctx) -> Result<Option<std::result::Result<Notice, ()>>> {
        tokio::select! {
            r = self.notices.recv() => Ok(match r {
                Ok(n) => Some(Ok(n)),
                Err(RecvError::Closed) => None,
                Err(RecvError::Lagged(_)) => Some(Err(())),
            }),
            _ = ctx.cancelled() => Err(Error::Cancelled),
        }
    }

    /// A lagged receiver or a `TooMany` diff re-sends everything (spec 5.64).
    pub async fn run(self, ctx: Arc<Ctx>) -> Result<()> {
        self.run_with_initial(ctx, None).await
    }

    pub async fn run_with_initial(
        mut self,
        ctx: Arc<Ctx>,
        pre_head: Option<(fg_protocol::InputHead, Body)>,
    ) -> Result<()> {
        if let Some((head, body)) = pre_head
            && head.version > self.version
        {
            let new = ctx.tables.open(&self.table, &head, &body).await?;
            match self.changes(&new).await? {
                Changes::TooMany => self.reread(new.clone()).await?,
                Changes::Rows { changed, deleted } => {
                    if let Some(old) = &self.held {
                        let gone: Vec<&str> =
                            deleted.iter().chain(&changed).map(String::as_str).collect();
                        send_ids(&self.out, old, &gone, true).await?;
                    }
                    let ids: Vec<&str> = changed.iter().map(String::as_str).collect();
                    send_fresh_ids(&self.out, &new, &ids).await?;
                }
            }
            self.held = Some(new);
            self.version = head.version;
        }
        self.settled(self.version).await?;
        while let Some(got) = self.recv(&ctx).await? {
            let Ok(n) = got else {
                let (head, body) = ctx.control.head(&self.table, None).await?;
                self.reread(ctx.tables.open(&self.table, &head, &body).await?)
                    .await?;
                self.version = head.version;
                self.settled(head.version).await?;
                continue;
            };
            let c = &n.0;
            if c.table != self.table || c.version <= self.version {
                continue;
            }
            let new = self.open_version(&ctx, &n).await?;
            // A commit carrying this job's `OpFiles` can also coalesce external edits (no job id).
            let own_only = !c.jobs.is_empty() && c.jobs.iter().all(|j| *j == ctx.job);
            let mut emitted_changes = false;
            if !own_only || !self.ignore_columns.is_empty() {
                match self.changes(&new).await? {
                    Changes::TooMany => {
                        self.reread(new.clone()).await?;
                        emitted_changes = true;
                    }
                    Changes::Rows { changed, deleted } => {
                        if !changed.is_empty() || !deleted.is_empty() {
                            emitted_changes = true;
                            if let Some(old) = &self.held {
                                let gone: Vec<&str> =
                                    deleted.iter().chain(&changed).map(String::as_str).collect();
                                send_ids(&self.out, old, &gone, true).await?;
                            }
                            let ids: Vec<&str> = changed.iter().map(String::as_str).collect();
                            send_fresh_ids(&self.out, &new, &ids).await?;
                        }
                    }
                }
            }
            self.held = Some(new);
            self.version = c.version;
            if !own_only || emitted_changes {
                self.settled(c.version).await?;
            }
        }
        Ok(())
    }

    /// Non-follow live editable table: after per-row readers finish the rows sent so far,
    /// drains any external edits committed while the job ran until caught up.
    pub async fn catch_up(
        mut self,
        ctx: Arc<Ctx>,
        mut sent: u64,
        tracked_ops: Vec<String>,
    ) -> Result<()> {
        loop {
            if !tracked_ops.is_empty() && sent > 0 {
                loop {
                    let woken = ctx.totals_notified();
                    tokio::pin!(woken);
                    woken.as_mut().enable();
                    ctx.check_cancelled()?;
                    if tracked_ops.iter().all(|op| ctx.processed(op) >= sent) {
                        break;
                    }
                    tokio::select! {
                        _ = woken => {}
                        _ = ctx.cancelled() => return Err(Error::Cancelled),
                    }
                }
            }
            let mut ext_version: Option<u64> = None;
            let mut lagged = false;
            loop {
                match self.notices.try_recv() {
                    Ok(n) => {
                        let c = &n.0;
                        if c.table == self.table
                            && c.version > self.version
                            && (c.jobs.is_empty() || c.jobs.iter().any(|j| *j != ctx.job))
                        {
                            ext_version = Some(ext_version.map_or(c.version, |v| v.max(c.version)));
                        }
                    }
                    Err(broadcast::error::TryRecvError::Lagged(_)) => {
                        lagged = true;
                        break;
                    }
                    Err(broadcast::error::TryRecvError::Empty)
                    | Err(broadcast::error::TryRecvError::Closed) => break,
                }
            }
            if ext_version.is_none() && !lagged {
                return Ok(());
            }
            let (head, body) = ctx.control.head(&self.table, None).await?;
            if head.version <= self.version {
                return Ok(());
            }
            let new = ctx.tables.open(&self.table, &head, &body).await?;
            let old_ids: HashSet<u64> = self
                .held
                .as_ref()
                .map(|d| d.manifest().fragments.iter().map(|f| f.id).collect())
                .unwrap_or_default();
            let only_new_frags = self.held.as_ref().is_some_and(|old| {
                old.manifest().fragments.iter().all(|of| {
                    new.manifest()
                        .fragments
                        .iter()
                        .find(|nf| nf.id == of.id)
                        .is_some_and(|nf| {
                            nf.deletion_file.as_ref().map(|d| d.id)
                                == of.deletion_file.as_ref().map(|d| d.id)
                                && nf.physical_rows == of.physical_rows
                        })
                })
            });
            let mut added = 0u64;
            if only_new_frags {
                for f in new
                    .manifest()
                    .fragments
                    .iter()
                    .filter(|f| !old_ids.contains(&f.id))
                {
                    let fragment = FragmentRef::Id(f.id);
                    let mut scan = new.scan();
                    scan.with_fragments(vec![f.clone()]);
                    scan.scan_in_order(true);
                    let mut s = scan.try_into_stream().await.map_err(Error::storage)?;
                    let mut frows = 0u64;
                    while let Some(b) = s.try_next().await.map_err(Error::storage)? {
                        frows += send(&self.out, b, false, Some(fragment)).await?;
                    }
                    added += frows;
                    if frows > 0 {
                        self.out
                            .send(
                                Msg::marker(
                                    Kind::FragmentEnd {
                                        fragment,
                                        rows: frows,
                                    },
                                    Some(fragment),
                                ),
                                Some(fragment),
                            )
                            .await?;
                    }
                }
            } else {
                match self.changes(&new).await? {
                    Changes::TooMany => {
                        if let Some(old) = self.held.take() {
                            send_all(&self.out, &old, true).await?;
                        }
                        added += send_all(&self.out, &new, false).await?;
                    }
                    Changes::Rows { changed, deleted } => {
                        if let Some(old) = &self.held {
                            let gone: Vec<&str> =
                                deleted.iter().chain(&changed).map(String::as_str).collect();
                            send_ids(&self.out, old, &gone, true).await?;
                        }
                        let ids: Vec<&str> = changed.iter().map(String::as_str).collect();
                        added += send_fresh_ids(&self.out, &new, &ids).await?;
                    }
                }
            }
            self.held = Some(new);
            self.version = head.version;
            if added == 0 {
                return Ok(());
            }
            sent += added;
        }
    }

    async fn settled(&self, version: u64) -> Result<()> {
        self.out
            .send(Msg::marker(Kind::Settled(version), None), None)
            .await
    }

    async fn open_version(&self, ctx: &Ctx, n: &Notice) -> Result<Dataset> {
        let c = &n.0;
        if let Some(h) = ctx
            .tables
            .held(&self.table)
            .filter(|h| h.version == c.version)
        {
            return Ok(h.dataset);
        }
        if let (Some(old), Some(idx), Some(body)) = (&self.held, c.fragments, n.1.as_ref())
            && old.version().version + 1 == c.version
            && c.schema.is_none()
        {
            let schema = Arc::new(Schema::from(old.schema()));
            let (version, dataset, manifest) =
                (old.version().version, old.clone(), bytes::Bytes::new());
            let head = Head {
                version,
                manifest,
                schema,
                schema_version: 0,
                dataset,
                rows: 0,
            };
            return Ok(ctx
                .tables
                .apply_delta(&head, c.version, body.get(idx)?)
                .await?
                .dataset);
        }
        let (head, body) = ctx
            .control
            .head(&self.table, Some(&VersionRef::Version(c.version)))
            .await?;
        ctx.tables.open(&self.table, &head, &body).await
    }

    // plan gap: `Committed.fragments` is a body row, so `run` opens the version from the notice.
    async fn changes(&self, new: &Dataset) -> Result<Changes> {
        match &self.held {
            Some(old) => changed_ids_excluding(old, new, &self.ignore_columns).await,
            None => Ok(Changes::TooMany),
        }
    }

    async fn reread(&mut self, new: Dataset) -> Result<()> {
        if let Some(old) = self.held.take() {
            send_all(&self.out, &old, true).await?;
        }
        send_all(&self.out, &new, false).await?;
        self.held = Some(new);
        Ok(())
    }

    /// spec 3.38: a live system table: added rows as `Fresh`, then `Settled`; no diff.
    pub async fn run_appended(mut self, ctx: Arc<Ctx>) -> Result<()> {
        let backing = if self.table == "fg.calls" {
            "calls_recent".to_string()
        } else {
            self.table.clone()
        };
        let mut seen_frags: HashSet<u64> = self
            .held
            .as_ref()
            .map(|ds| ds.manifest().fragments.iter().map(|f| f.id).collect())
            .unwrap_or_default();
        self.settled(self.version).await?;
        while let Some(got) = self.recv(&ctx).await? {
            let Ok(n) = got else {
                // Lagged: recover missed appended fragments from the latest head.
                let (head, body) = ctx.control.head(&backing, None).await?;
                if head.version > self.version {
                    let ds = ctx.tables.open(&backing, &head, &body).await?;
                    let new_frags: Vec<_> = ds
                        .manifest()
                        .fragments
                        .iter()
                        .filter(|f| seen_frags.insert(f.id))
                        .cloned()
                        .collect();
                    for f in new_frags {
                        let fragment = FragmentRef::Id(f.id);
                        let mut scan = ds.scan();
                        scan.with_fragments(vec![f]);
                        let batch = scan.try_into_batch().await.map_err(Error::storage)?;
                        let n = send(&self.out, batch, false, Some(fragment)).await?;
                        if n > 0 {
                            self.out
                                .send(
                                    Msg::marker(
                                        Kind::FragmentEnd { fragment, rows: n },
                                        Some(fragment),
                                    ),
                                    Some(fragment),
                                )
                                .await?;
                        }
                    }
                    self.version = head.version;
                    self.settled(head.version).await?;
                }
                continue;
            };
            let c = &n.0;
            if c.table != backing || c.version <= self.version {
                continue;
            }
            self.version = c.version;
            let inline = match &c.added {
                Some(added) => {
                    for &id in &added.fragments {
                        seen_frags.insert(id);
                    }
                    inline_rows(n.1.as_ref(), added.rows)?
                }
                None => None,
            };
            if let Some(rows) = inline {
                let frag = c
                    .added
                    .as_ref()
                    .and_then(|a| a.fragments.last().copied())
                    .map(FragmentRef::Id);
                let n = send(&self.out, rows, false, frag).await?;
                if let Some(fragment) = frag.filter(|_| n > 0) {
                    self.out
                        .send(
                            Msg::marker(Kind::FragmentEnd { fragment, rows: n }, Some(fragment)),
                            Some(fragment),
                        )
                        .await?;
                }
            } else {
                let want_frags: Option<&[u64]> = c.added.as_ref().map(|a| a.fragments.as_slice());
                if want_frags.is_none_or(|f| !f.is_empty()) {
                    let (head, body) = ctx
                        .control
                        .head(&backing, Some(&VersionRef::Version(c.version)))
                        .await?;
                    let ds = ctx.tables.open(&backing, &head, &body).await?;
                    let frags: Vec<_> = ds
                        .manifest()
                        .fragments
                        .iter()
                        .filter(|f| match want_frags {
                            Some(ids) => ids.contains(&f.id),
                            None => seen_frags.insert(f.id),
                        })
                        .cloned()
                        .collect();
                    for f in frags {
                        let fragment = FragmentRef::Id(f.id);
                        let mut scan = ds.scan();
                        scan.with_fragments(vec![f]);
                        let batch = scan.try_into_batch().await.map_err(Error::storage)?;
                        let n = send(&self.out, batch, false, Some(fragment)).await?;
                        if n > 0 {
                            self.out
                                .send(
                                    Msg::marker(
                                        Kind::FragmentEnd { fragment, rows: n },
                                        Some(fragment),
                                    ),
                                    Some(fragment),
                                )
                                .await?;
                        }
                    }
                }
            }
            self.settled(c.version).await?;
        }
        Ok(())
    }
}

/// Like `read::changed_ids`, ignoring user columns in `ignore` (this job's own computed columns).
async fn changed_ids_excluding(
    old: &Dataset,
    new: &Dataset,
    ignore: &HashSet<String>,
) -> Result<Changes> {
    if ignore.is_empty() {
        return read::changed_ids(old, new).await;
    }
    let olds: HashMap<u64, _> = old
        .manifest()
        .fragments
        .iter()
        .map(|f| (f.id, f))
        .collect();
    let news: HashMap<u64, _> = new
        .manifest()
        .fragments
        .iter()
        .map(|f| (f.id, f))
        .collect();
    let old_diff: Vec<_> = olds
        .values()
        .filter(|f| news.get(&f.id) != Some(*f))
        .map(|f| (*f).clone())
        .collect();
    let new_diff: Vec<_> = news
        .values()
        .filter(|f| olds.get(&f.id) != Some(*f))
        .map(|f| (*f).clone())
        .collect();
    if old_diff.is_empty() && new_diff.is_empty() {
        return Ok(Changes::Rows {
            changed: Vec::new(),
            deleted: Vec::new(),
        });
    }
    let old_rows: usize = old_diff
        .iter()
        .map(|f| f.physical_rows.unwrap_or(0))
        .sum();
    let new_rows: usize = new_diff
        .iter()
        .map(|f| f.physical_rows.unwrap_or(0))
        .sum();
    if old_rows > DIFF_ROWS * DIFF_PASSES || new_rows > DIFF_ROWS * DIFF_PASSES {
        return Ok(Changes::TooMany);
    }
    let user: BTreeSet<String> = new
        .schema()
        .fields
        .iter()
        .chain(old.schema().fields.iter())
        .map(|f| f.name.clone())
        .filter(|n| !n.starts_with('_') && !ignore.contains(n))
        .collect();
    let mut cols: Vec<String> = vec!["_id".into(), "_pos".into()];
    cols.extend(user);
    let mut maps = [HashMap::<String, Key>::new(), HashMap::<String, Key>::new()];
    for ((ds, frags), map) in [(old, old_diff), (new, new_diff)].into_iter().zip(&mut maps) {
        if frags.is_empty() {
            continue;
        }
        let present: Vec<String> = cols
            .iter()
            .filter(|c| ds.schema().field(c).is_some())
            .cloned()
            .collect();
        let mut scan = ds.scan();
        scan.project(present.as_slice()).map_err(Error::storage)?;
        scan.with_fragments(frags);
        scan.scan_in_order(true);
        let mut stream = scan.try_into_stream().await.map_err(Error::storage)?;
        while let Some(b) = stream.try_next().await.map_err(Error::storage)? {
            let Some(id) = b
                .column_by_name("_id")
                .and_then(|c| c.as_string_opt::<i32>())
            else {
                continue;
            };
            let hcols: Vec<ArrayRef> = b
                .schema()
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name() == "_pos" || !f.name().starts_with('_'))
                .map(|(i, _)| b.column(i).clone())
                .collect();
            for (i, h) in hash_row_values(&hcols, b.num_rows())
                .into_iter()
                .enumerate()
            {
                if !id.is_null(i) {
                    map.insert(id.value(i).to_string(), h);
                }
            }
        }
    }
    let [before, after] = maps;
    let mut changed: Vec<String> = after
        .iter()
        .filter(|(id, h)| before.get(*id) != Some(*h))
        .map(|(id, _)| id.clone())
        .collect();
    let mut deleted: Vec<String> = before
        .keys()
        .filter(|id| !after.contains_key(*id))
        .cloned()
        .collect();
    changed.sort();
    deleted.sort();
    Ok(Changes::Rows { changed, deleted })
}

/// Settle markers per (stage, generation), voided on re-lease (US090).
pub struct Settles {
    generation: u64,
    inputs: BTreeMap<String, watch::Sender<Option<u64>>>,
}

impl Settles {
    pub fn new(generation: u64, followed: &[String]) -> Self {
        Settles {
            generation,
            inputs: followed
                .iter()
                .map(|t| (t.clone(), watch::channel(None).0))
                .collect(),
        }
    }

    /// Only rises; markers of another generation are ignored.
    pub fn mark(&self, generation: u64, table: &str, version: u64) {
        if let Some(tx) = self
            .inputs
            .get(table)
            .filter(|_| generation == self.generation)
        {
            tx.send_if_modified(|s| {
                let up = s.is_none_or(|v| v < version);
                if up {
                    *s = Some(version);
                }
                up
            });
        }
    }

    pub fn receiver(&self, table: &str) -> Result<watch::Receiver<Option<u64>>> {
        let tx = self
            .inputs
            .get(table)
            .ok_or_else(|| Error::Planning(format!("{table} is not followed")))?;
        Ok(tx.subscribe())
    }
}

/// A column stage on `Settled(v)`: publishes its pending cells now; returns the version holding them.
pub async fn settle_through(ctx: &Ctx, table: &str, version: u64) -> Result<u64> {
    ctx.cells.reader_waits(table);
    let due = ctx
        .cells
        .due(ctx.tables.store(), Instant::now(), false, None)
        .await?;
    if due.is_empty() {
        return Ok(version);
    }
    let mut table_indices = Vec::new();
    for (idx, (part, inline, schema)) in due.into_iter().enumerate() {
        if part.table == table {
            table_indices.push(idx);
        }
        ctx.publisher.add_with(
            part,
            crate::execution::publish::PartBody {
                inline,
                ids: None,
                schema,
                known: Vec::new(),
                yielded: None,
            },
        )?;
    }
    let ack = ctx.publisher.flush().await?;
    let from_ctx = ctx.versions.borrow().get(table).copied();
    let from_ack = table_indices
        .into_iter()
        .filter_map(|i| ack.versions.get(i).and_then(|v| *v))
        .max()
        .or_else(|| ack.versions.iter().flatten().copied().max());
    Ok(from_ctx.or(from_ack).unwrap_or(version).max(version))
}

/// A followed set-based view: computes at each new settled set of input versions.
pub struct FollowedView {
    /// plan gap: the view's name, for the kept error text of `next`.
    view: String,
    settled: Vec<(String, watch::Receiver<Option<u64>>)>,
    last: Option<BTreeMap<String, u64>>,
    previous: Option<Previous>,
}

enum Previous {
    Stored(Dataset),
    /// (`_id`, row hash with `_pos`, C5) of an unstored result, at most `DIFF_ROWS`.
    Hashes(BTreeMap<String, StoredKey>),
    TooMany,
}

impl FollowedView {
    pub fn new(view: &str, settles: &Settles, followed: &[String]) -> Result<Self> {
        let settled = followed
            .iter()
            .map(|t| Ok((t.clone(), settles.receiver(t)?)))
            .collect::<Result<_>>()?;
        Ok(FollowedView {
            view: view.to_string(),
            settled,
            last: None,
            previous: None,
        })
    }

    /// Non-blocking check: returns the next settled input version map if every followed input
    /// has settled and differs from `last`, else `None`.
    pub fn try_next(&mut self) -> Option<BTreeMap<String, u64>> {
        if self.settled.is_empty() {
            return None;
        }
        let versions: BTreeMap<String, u64> = self
            .settled
            .iter_mut()
            .map(|(t, rx)| Some((t.clone(), (*rx.borrow_and_update())?)))
            .collect::<Option<_>>()?;
        if self.last.as_ref() != Some(&versions) {
            self.last = Some(versions.clone());
            Some(versions)
        } else {
            None
        }
    }

    /// All inputs settled and different from `last`; None on cancel.
    pub async fn next(&mut self, ctx: &Ctx) -> Result<Option<BTreeMap<String, u64>>> {
        loop {
            if ctx.check_cancelled().is_err() || self.settled.is_empty() {
                return Ok(None);
            }
            let versions: Option<BTreeMap<String, u64>> = self
                .settled
                .iter_mut()
                .map(|(t, rx)| Some((t.clone(), (*rx.borrow_and_update())?)))
                .collect();
            if let Some(v) = versions.filter(|v| self.last.as_ref() != Some(v)) {
                self.last = Some(v.clone());
                return Ok(Some(v));
            }
            let changed = futures::future::select_all(
                self.settled
                    .iter_mut()
                    .map(|(_, rx)| Box::pin(rx.changed())),
            );
            tokio::select! {
                (r, _, _) = changed => r.map_err(|_| {
                    Error::Planning(format!("an input of view {} stopped settling", self.view))
                })?,
                _ = ctx.cancelled() => return Ok(None),
            }
        }
    }

    /// Old rows of changed `_id`s as `Deleted`, then changed rows; past `DIFF_ROWS` all again.
    pub async fn emit_diff(
        &mut self,
        _ctx: &Ctx,
        out: &Outlets,
        result: &[RecordBatch],
        stored: Option<Dataset>,
    ) -> Result<u64> {
        let mut sent = 0;
        let now = hashes(result);
        let diffed = match (&stored, self.previous.take(), &now) {
            (Some(new), Some(Previous::Stored(old)), _) => {
                match read::changed_ids(&old, new).await? {
                    Changes::Rows { changed, deleted } => {
                        let gone: Vec<&str> =
                            deleted.iter().chain(&changed).map(String::as_str).collect();
                        sent += send_ids(out, &old, &gone, true).await?;
                        let changed: Vec<&str> = changed.iter().map(String::as_str).collect();
                        sent += send_ids(out, new, &changed, false).await?;
                        true
                    }
                    Changes::TooMany => {
                        sent += send_all(out, &old, true).await?;
                        false
                    }
                }
            }
            (None, Some(Previous::Hashes(old)), Some(new)) => {
                // plan gap: an unstored view keeps only (`_id`, hash), so deletes carry `_id`s.
                let gone: Vec<String> = old
                    .iter()
                    .filter(|(id, h)| new.get(*id) != Some(*h))
                    .map(|(id, _)| id.clone())
                    .collect();
                if !gone.is_empty() {
                    sent += gone.len() as u64;
                    out.send(Msg::deleted(gone), None).await?;
                }
                for b in result {
                    sent += send(out, changed_rows(b, &old)?, false, None).await?;
                }
                true
            }
            // plan gap: past `DIFF_ROWS` old `_id`s are not kept: every row goes again as `Fresh`.
            _ => false,
        };
        for b in result.iter().filter(|_| !diffed) {
            sent += send(out, b.clone(), false, None).await?;
        }
        self.previous = Some(match stored {
            Some(ds) => Previous::Stored(ds),
            None => now.map_or(Previous::TooMany, Previous::Hashes),
        });
        Ok(sent)
    }
}

/// (`_id`, `__fg_key`) of a result, None past `DIFF_ROWS` rows.
fn hashes(result: &[RecordBatch]) -> Option<BTreeMap<String, StoredKey>> {
    let mut out = BTreeMap::new();
    for b in result {
        let Some(h) = b.column_by_name(KEY_COLUMN) else {
            continue;
        };
        for (i, id) in strings(b, "_id").into_iter().enumerate() {
            if let (Some(id), Some(k)) = (id, key_at(h.as_ref(), i)) {
                out.insert(id, k);
            }
        }
        if out.len() > DIFF_ROWS {
            return None;
        }
    }
    Some(out)
}

fn changed_rows(b: &RecordBatch, old: &BTreeMap<String, StoredKey>) -> Result<RecordBatch> {
    let h: Option<&ArrayRef> = b.column_by_name(KEY_COLUMN);
    let keep: Vec<bool> = strings(b, "_id")
        .into_iter()
        .enumerate()
        .map(
            |(i, id)| match (id, h.and_then(|h| key_at(h.as_ref(), i))) {
                (Some(id), Some(k)) => old.get(&id) != Some(&k),
                _ => true,
            },
        )
        .collect();
    arrow::compute::filter_record_batch(b, &arrow::array::BooleanArray::from(keep))
        .map_err(Error::storage)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settle_marks_only_rise_and_ignore_other_generations() {
        let s = Settles::new(2, &["t".to_string()]);
        let rx = s.receiver("t").unwrap();
        s.mark(1, "t", 9);
        assert_eq!(*rx.borrow(), None);
        s.mark(2, "t", 5);
        assert_eq!(*rx.borrow(), Some(5));
        s.mark(2, "t", 4);
        assert_eq!(*rx.borrow(), Some(5));
        assert!(s.receiver("u").is_err());
    }

    #[tokio::test]
    async fn a_followed_view_stops_when_its_markers_go() {
        let s = Settles::new(1, &["t".to_string()]);
        let mut v = FollowedView::new("v", &s, &["t".to_string()]).unwrap();
        s.mark(1, "t", 3);
        // `next` needs a Ctx; check the readiness rule directly.
        let (t, rx) = &mut v.settled[0];
        assert_eq!(t, "t");
        assert_eq!(*rx.borrow_and_update(), Some(3));
        drop(s);
        assert!(rx.changed().await.is_err());
    }

    #[test]
    fn unstored_diffs_keep_only_changed_rows() {
        use fg_store::tables::columns::key_array;
        let b = RecordBatch::try_from_iter([
            (
                "_id",
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            ),
            (
                KEY_COLUMN,
                key_array([Some(StoredKey([1; 16])), Some(StoredKey([2; 16]))]),
            ),
        ])
        .unwrap();
        let mut old = BTreeMap::new();
        old.insert("a".to_string(), StoredKey([1; 16]));
        old.insert("b".to_string(), StoredKey([9; 16]));
        let kept = changed_rows(&b, &old).unwrap();
        assert_eq!(strings(&kept, "_id"), vec![Some("b".to_string())]);
        assert_eq!(hashes(&[b]).unwrap().len(), 2);
    }
}
