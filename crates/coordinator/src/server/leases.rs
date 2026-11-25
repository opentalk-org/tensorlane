use super::stores::{lease_roots, roots_of};
use super::*;

/// A lease running this long is handed to an idle node runtime (`FG_HANDOFF_MS`).
pub(super) fn handoff_after() -> std::time::Duration {
    std::time::Duration::from_millis(
        std::env::var("FG_HANDOFF_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30_000),
    )
}

/// The tables the per-row calls of a job iterate.
fn row_tables(plan: &JobPlan) -> Vec<String> {
    let mut out = BTreeSet::new();
    for n in &plan.graph.nodes {
        if let fg_protocol::NodeKind::Call {
            row_table: Some(t), ..
        } = &n.kind
        {
            out.insert(t.clone());
        }
    }
    out.into_iter().collect()
}

/// Whether a job's work splits by partition: only per-row ops over committed tables (no
/// streaming, source or value calls, views, loops, live tables or `limit`). Everything
/// else runs whole on one node runtime.
pub(super) fn partitionable(plan: &JobPlan) -> bool {
    use fg_protocol::{NodeKind, Shape};
    if plan.follow
        || !plan.calls.is_empty()
        || !plan.loops.is_empty()
        || !plan.live_tables.is_empty()
        || plan.limit.is_some()
    {
        return false;
    }
    let Ok(index) = fg_graph::GraphIndex::new(&plan.graph) else {
        return false;
    };
    plan.listed.iter().all(|id| {
        matches!(
            index.node(id).map(|n| &n.kind),
            Ok(NodeKind::Call {
                shape: Shape::Row | Shape::Expand,
                ..
            }) | Ok(NodeKind::Graph { .. })
        )
    })
}

/// The per-row part of a job that splits by partition while its other listed steps (1→N
/// ops among them) run on the home node, reading its rows as they come (design §7): its
/// listed 1→1 columns, over tables no listed step produces or a listed source fills in
/// this job (`Split::tailed`, on its `first` lease only: run again, the source rewrites rows
/// it wrote), and those tables. `None` when there is no such part or nothing else to run,
/// or the job reads live inputs, loops, follows or has a `limit`.
pub(super) fn split_part(plan: &JobPlan, first: bool) -> Option<Split> {
    use fg_protocol::{NodeKind, Shape};
    if plan.follow || !plan.loops.is_empty() || !plan.live_tables.is_empty() || plan.limit.is_some()
    {
        return None;
    }
    let index = fg_graph::GraphIndex::new(&plan.graph).ok()?;
    let table_of = |id: &str| -> Option<String> {
        let n = index.node(id).ok()?;
        match &n.kind {
            NodeKind::Call { row_table, .. } => index
                .column_of(id)
                .map(|(t, _)| t.to_string())
                .or_else(|| row_table.clone()),
            _ => None,
        }
    };
    // A source without `resume=` filling a table with no version yet appends its rows in
    // table order, which the leases read as they commit.
    let tails = |t: &str| {
        first
            && plan.new_tables.contains(t)
            && matches!(index.producers(t).as_slice(), [p] if {
                matches!(
                    p.kind,
                    NodeKind::Call {
                        shape: Shape::Source,
                        ..
                    }
                ) && index.op_of(p).is_none_or(|o| o.options.resume.is_none())
            })
    };
    let mut split = Split::default();
    let mut home_columns = BTreeSet::new();
    for id in &plan.listed {
        match &index.node(id).ok()?.kind {
            NodeKind::Call {
                shape: Shape::Row, ..
            } => {
                let t = table_of(id)?;
                if index
                    .producers(&t)
                    .iter()
                    .any(|p| plan.listed.contains(&p.id))
                {
                    if !tails(&t) {
                        return None;
                    }
                    split.tailed.insert(t.clone());
                }
                split.producers.insert(id.clone());
                split.tables.insert(t);
            }
            NodeKind::Call {
                shape: Shape::RowStream,
                ..
            } => {
                home_columns.insert(table_of(id)?);
            }
            NodeKind::Graph { .. } => return None,
            _ => {}
        }
    }
    let rest = plan.listed.len() - split.producers.len();
    (rest > 0 && !split.producers.is_empty() && split.tables.is_disjoint(&home_columns))
        .then_some(split)
}

/// Rows a partition lease takes at least: a lease costs a few round trips to start and end,
/// so a small job runs in few leases.
const ROWS_PER_LEASE: u64 = 256;

/// How many partition leases a job runs in: `LEASES_PER_NODE` per node (a fast node takes
/// more of them than a slow one), fewer when the tables it reads hold few rows.
fn lease_count(host: &ProjectHost, plan: &JobPlan, nodes: usize) -> u32 {
    let most = LEASES_PER_NODE * nodes as u32;
    let rows: Option<Vec<u64>> = plan
        .heads
        .iter()
        .map(|(t, v)| host.tables.held_rows(t, *v))
        .collect();
    match rows.and_then(|r| r.into_iter().max()) {
        Some(rows) => most.min(rows.div_ceil(ROWS_PER_LEASE).max(1) as u32),
        None => most,
    }
}

impl Server {
    pub(super) async fn lease(&self, job_id: &str) -> Result<()> {
        let (project, mut plan, first, cancelled) = {
            let jobs = self.jobs.lock().unwrap();
            let j = jobs
                .get(job_id)
                .ok_or_else(|| Error::NotFound(format!("job {job_id}")))?;
            (
                j.project.clone(),
                j.plan.clone(),
                j.generation == 0,
                j.cancelled,
            )
        };
        plan.split = None;
        // A job leased again goes on from what its earlier leases committed: the heads
        // taken when it was planned are behind and its new tables may exist, so its nodes
        // list them instead.
        if !first {
            plan.heads.clear();
            plan.manifests.clear();
            plan.new_tables.clear();
        }
        let host = self.project(&project).await?;
        if cancelled {
            host.coordinator.adopt(&plan).await?;
            host.finish(job_id, JobOutcome::Cancelled).await?;
            self.jobs.lock().unwrap().remove(job_id);
            self.save()?;
            self.job_done(job_id).await;
            return Ok(());
        }
        // Its end is recorded, and the coordinator stopped before forgetting it.
        if !matches!(host.status(job_id).await?.0.as_str(), "queued" | "running") {
            self.jobs.lock().unwrap().remove(job_id);
            self.save()?;
            self.job_done(job_id).await;
            return Ok(());
        }
        host.coordinator.adopt(&plan).await?;
        self.ensure_seen(&project, &plan.stores).await;
        let nodes = self.working_nodes(&project);
        let ready = self.ready_nodes(&project);
        if nodes.is_empty() && !ready.is_empty() {
            let behind: Vec<String> = ready
                .iter()
                .map(|n| format!("{} on {}", n.id, n.version.as_deref().unwrap_or("?")))
                .collect();
            tracing::warn!(
                job = %job_id,
                "waits for a node runtime on fieldgraph {}: {} still update",
                self.version.lock().unwrap().as_deref().unwrap_or("?"),
                behind.join(", ")
            );
            return self.save();
        }
        let roots = roots_of(&plan, None);
        let seeing: Vec<Arc<NodeEntry>> =
            nodes.iter().filter(|n| sees(n, &roots)).cloned().collect();
        if seeing.len() > 1 && partitionable(&plan) {
            let mut plan = plan;
            plan.split_rows =
                host.coordinator.fragments(&row_tables(&plan)).await? < 2 * seeing.len();
            return self
                .lease_chunked(job_id, &project, &host, plan, seeing)
                .await;
        }
        if nodes.len() > 1
            && let Some(split) = split_part(&plan, first)
            && self
                .lease_split(job_id, &project, &host, &plan, &nodes, split)
                .await?
        {
            return Ok(());
        }
        let (home, placement) = self.plan_placement(&project, &plan, nodes)?;
        // The plan as decided, before any worker starts: a node's deployment mode is no
        // input to it (C-DEP-004 compares these lines across modes).
        tracing::info!(
            job = %job_id,
            home = %home.host,
            ops = %plan.graph.ops.iter().map(|o| format!("{}={}", o.name, o.op_key.to_hex())).collect::<Vec<_>>().join(","),
            placement = %placement.iter().map(|p| format!("{}@{}x{}", p.worker, p.host, p.count)).collect::<Vec<_>>().join(","),
            "planned"
        );
        let generation = self.generation.fetch_add(1, Ordering::SeqCst);
        if let Some(j) = self.jobs.lock().unwrap().get_mut(job_id) {
            j.redone |= j.generation != 0;
            j.home = Some(home.id.clone());
            j.generation = generation;
        }
        self.save()?;
        self.send_lease(job_id, &project, &host, plan, &home, placement, generation)
            .await?;
        tracing::info!(job = %job_id, home = %home.id, generation, "leased");
        Ok(())
    }

    /// Send a job's lease to its home node and to every node its placement names, workers
    /// first, so the home node's first batches find them.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn send_lease(
        &self,
        job_id: &str,
        project: &str,
        host: &ProjectHost,
        plan: JobPlan,
        home: &NodeEntry,
        placement: Vec<Placement>,
        generation: u64,
    ) -> Result<()> {
        let credentials = host.store.dataset_options().await?;
        if let Some(j) = self.jobs.lock().unwrap().get_mut(job_id) {
            j.placed = placement
                .iter()
                .map(|p| p.node.clone())
                .filter(|n| *n != home.id)
                .collect();
        }
        let lease = Message::Lease {
            project: project.to_string(),
            store: host.store.uri().to_string(),
            catalog: host.catalog_url.clone(),
            home: home.id.clone(),
            placement: placement.clone(),
            plan: Box::new(plan),
            generation,
            credentials,
            chunked: false,
            given: vec![],
        };
        let mut targets: Vec<String> = placement.iter().map(|p| p.node.clone()).collect();
        targets.sort();
        targets.dedup();
        let nodes: Vec<Arc<NodeEntry>> = {
            let n = self.nodes.lock().unwrap();
            targets.iter().filter_map(|t| n.get(t).cloned()).collect()
        };
        for n in nodes.iter().filter(|n| n.id != home.id) {
            n.peer.send_message(for_node(lease.clone(), n)).await?;
        }
        home.peer.send_message(for_node(lease, &home)).await
    }

    /// A machine running workers of a job whose home node is still up was lost: place the
    /// job's workers again over the nodes up now, under the same generation. A `by=`
    /// bucket or DDP group that ran there starts its next attempt on the new placement.
    pub(super) async fn place_again(&self, job_id: &str) -> Result<()> {
        let (project, plan, home, generation) = {
            let jobs = self.jobs.lock().unwrap();
            let Some(j) = jobs.get(job_id) else {
                return Ok(());
            };
            let Some(home) = j.home.clone() else {
                return Ok(());
            };
            (j.project.clone(), j.plan.clone(), home, j.generation)
        };
        let host = self.project(&project).await?;
        let nodes = self.ready_nodes(&project);
        let Some(home) = nodes.iter().find(|n| n.id == home).cloned() else {
            return Ok(());
        };
        let placement = self.place(&plan, &home, &nodes)?;
        tracing::info!(job = %job_id, home = %home.id, "workers placed again");
        self.send_lease(job_id, &project, &host, plan, &home, placement, generation)
            .await
    }

    pub(super) fn lease_time(&self) -> std::time::Duration {
        self.clock.get_or_init(LeaseClock::start).now()
    }

    /// Lease a partitionable job to every ready node runtime: each runs the partition
    /// leases it asks for with `next_chunk`, each with workers of its own placement.
    pub(super) async fn lease_chunked(
        &self,
        job_id: &str,
        project: &str,
        host: &ProjectHost,
        plan: JobPlan,
        nodes: Vec<Arc<NodeEntry>>,
    ) -> Result<()> {
        let count = host.catalog.partitions(None).await?;
        let ranges = PartitionRange::split(count, lease_count(host, &plan, nodes.len()));
        let generation = self.generation.fetch_add(1, Ordering::SeqCst);
        if let Some(j) = self.jobs.lock().unwrap().get_mut(job_id) {
            j.redone |= j.generation != 0;
            j.home = Some(nodes[0].id.clone());
            j.generation = generation;
            j.chunks = Some(Chunks {
                left: ranges.len(),
                queue: ranges.into(),
                ..Default::default()
            });
        }
        self.save()?;
        let credentials = host.store.dataset_options().await?;
        let mut given = self.give_leases(job_id, &nodes).await?;
        for n in &nodes {
            let placement = self.place(&plan, n, &nodes)?;
            let lease = Message::Lease {
                project: project.to_string(),
                credentials: credentials.clone(),
                store: host.store.uri().to_string(),
                catalog: host.catalog_url.clone(),
                home: n.id.clone(),
                placement,
                plan: Box::new(plan.clone()),
                generation,
                chunked: true,
                given: given.remove(&n.id).unwrap_or_default(),
            };
            n.peer.send_message(for_node(lease, n)).await?;
        }
        tracing::info!(job = %job_id, nodes = nodes.len(), generation, "leased by partition");
        Ok(())
    }

    /// Lease a job whose per-row part splits by partition (`split_part`): its leases run on
    /// the nodes that can host that part's workers, which push their rows to the home node
    /// running the other steps. `false`: no node but the home node could run a lease, so
    /// the job runs whole on one node.
    pub(super) async fn lease_split(
        &self,
        job_id: &str,
        project: &str,
        host: &ProjectHost,
        plan: &JobPlan,
        nodes: &[Arc<NodeEntry>],
        split: Split,
    ) -> Result<bool> {
        let Split {
            producers,
            tables,
            tailed,
        } = split;
        let (home, home_placement) = self.plan_placement(project, plan, nodes.to_vec())?;
        // The leases place only the workers of the per-row part.
        let index = fg_graph::GraphIndex::new(&plan.graph)?;
        let ops: BTreeSet<String> = producers
            .iter()
            .filter_map(|id| index.node(id).ok().and_then(|n| index.op_of(n)))
            .map(|o| o.name.clone())
            .collect();
        let mut part = plan.clone();
        part.listed = producers.clone();
        part.graph
            .workers
            .retain(|w| w.ops.iter().any(|o| ops.contains(o)));
        // A node can run leases when one process of each of those workers fits on it.
        let mut one = part.clone();
        for w in &mut one.graph.workers {
            w.count = 1;
        }
        let mut leasing: Vec<Arc<NodeEntry>> = Vec::new();
        for n in nodes {
            match self.place_serving(&one, n, std::slice::from_ref(n), Some(&ops)) {
                Ok(_) => leasing.push(n.clone()),
                Err(e) => tracing::info!(job = %job_id, node = %n.id, "runs no lease: {e}"),
            }
        }
        if leasing.is_empty() || (leasing.len() == 1 && leasing[0].id == home.id) {
            tracing::info!(job = %job_id, "not split: no node but the home node runs its per-row part");
            return Ok(false);
        }
        // The home node runs every other step and merges the leases' rows: it runs no lease.
        leasing.retain(|n| n.id != home.id);
        let Some(home_addr) = home.addr.clone() else {
            return Ok(false);
        };
        let split_rows = host
            .coordinator
            .fragments(&tables.iter().cloned().collect::<Vec<_>>())
            .await?
            < 2 * leasing.len();
        part.split_rows = split_rows;
        let count = host.catalog.partitions(None).await?;
        // One lease per node: the home node merges the leases' rows by `_pos`, and every
        // range holds rows all along the table, so a queued lease would stall the merge.
        let ranges = PartitionRange::split(count, leasing.len() as u32);
        let mut plan = plan.clone();
        plan.split_rows = split_rows;
        plan.split = Some(fg_protocol::SplitPlan {
            home: home.id.clone(),
            home_addr,
            producers,
            tables,
            tailed,
            ranges: ranges.clone(),
        });
        let generation = self.generation.fetch_add(1, Ordering::SeqCst);
        if let Some(j) = self.jobs.lock().unwrap().get_mut(job_id) {
            j.redone |= j.generation != 0;
            j.home = Some(home.id.clone());
            j.generation = generation;
            j.plan = plan.clone();
            j.chunks = Some(Chunks {
                left: ranges.len(),
                queue: ranges.into(),
                home: HomePart::Running,
                ..Default::default()
            });
        }
        self.save()?;
        let credentials = host.store.dataset_options().await?;
        let mut given = self.give_leases(job_id, &leasing).await?;
        let mut lease = |placement: Vec<Placement>, chunked: bool, node: &str| Message::Lease {
            project: project.to_string(),
            credentials: credentials.clone(),
            store: host.store.uri().to_string(),
            catalog: host.catalog_url.clone(),
            home: home.id.clone(),
            placement,
            plan: Box::new(plan.clone()),
            generation,
            chunked,
            given: match chunked {
                true => given.remove(node).unwrap_or_default(),
                false => vec![],
            },
        };
        // A lease node gets its leases' placement (the per-row workers only) plus what the
        // home node's placement puts on it; a node only in the latter hosts workers.
        let serves = |p: &Placement| {
            worker_specs(&part)
                .iter()
                .any(|w| w.name == p.worker && w.ops.iter().any(|o| ops.contains(o)))
        };
        let mut hosting: Vec<String> = home_placement
            .iter()
            .map(|p| p.node.clone())
            .filter(|n| *n != home.id && !leasing.iter().any(|l| l.id == *n))
            .collect();
        hosting.sort();
        hosting.dedup();
        for n in leasing.iter().filter(|n| n.id != home.id) {
            let mut placement = self.lease_placement(&part, n, &leasing, &ops, &serves)?;
            placement.extend(
                home_placement
                    .iter()
                    .filter(|p| p.node == n.id && !serves(p))
                    .cloned(),
            );
            n.peer
                .send_message(for_node(lease(placement, true, &n.id), n))
                .await?;
        }
        for n in nodes.iter().filter(|n| hosting.contains(&n.id)) {
            n.peer
                .send_message(for_node(lease(home_placement.clone(), false, &n.id), n))
                .await?;
        }
        let home_leases = leasing.iter().any(|n| n.id == home.id);
        let mut home_placement = home_placement;
        if home_leases {
            home_placement.retain(|p| !serves(p));
            home_placement.extend(self.lease_placement(&part, &home, &leasing, &ops, &serves)?);
        }
        home.peer
            .send_message(for_node(
                lease(home_placement, home_leases, &home.id),
                &home,
            ))
            .await?;
        tracing::info!(job = %job_id, home = %home.id, leases = leasing.len(), generation, "leased split by partition");
        Ok(true)
    }

    /// The per-row workers a lease node runs its leases on: its share of their processes,
    /// at least one each, all on the node itself, so a lost node takes no other node's
    /// rows with it.
    pub(super) fn lease_placement(
        &self,
        part: &JobPlan,
        n: &NodeEntry,
        leasing: &[Arc<NodeEntry>],
        ops: &BTreeSet<String>,
        serves: &dyn Fn(&Placement) -> bool,
    ) -> Result<Vec<Placement>> {
        let dealt = self.place_serving(part, n, leasing, Some(ops))?;
        let mut mine: Vec<Placement> = dealt
            .iter()
            .filter(|p| p.node == n.id && serves(p))
            .cloned()
            .collect();
        for p in dealt.iter().filter(|p| serves(p)) {
            if !mine.iter().any(|m| m.worker == p.worker) {
                mine.push(Placement {
                    worker: p.worker.clone(),
                    node: n.id.clone(),
                    host: n.host.clone(),
                    addr: n.addr.clone(),
                    count: 1,
                    unplaced: None,
                });
            }
        }
        Ok(mine)
    }

    /// The next partition lease for `node`: from the queue, else the oldest lease running
    /// longer than the hand-off time on another node, under a new generation (its old
    /// holder's commits are refused from then on). `Some(None)`: none now, ask again;
    /// `None`: the job is over for this node.
    pub(super) async fn next_chunk(
        &self,
        job: &str,
        node: &str,
    ) -> Result<Option<Option<(PartitionRange, u64)>>> {
        let (project, issued, moved) = {
            let mut jobs = self.jobs.lock().unwrap();
            let Some(j) = jobs.get_mut(job) else {
                return Ok(None);
            };
            let project = j.project.clone();
            let Some(c) = j.chunks.as_mut() else {
                return Ok(None);
            };
            if c.stopping() {
                return Ok(None);
            }
            // A node that lost a store root of the lease's data takes no more leases.
            let roots = lease_roots(&j.plan);
            if !roots.is_empty()
                && let Some(n) = self.nodes.lock().unwrap().get(node)
                && !sees(n, &roots)
            {
                return Ok(None);
            }
            let mut moved = None;
            let mine = self.held.lock().unwrap().get(&project).and_then(|held| {
                c.queue
                    .iter()
                    .position(|r| held.iter().any(|(h, n)| n == node && h.overlaps(r)))
            });
            let next = match mine {
                Some(i) => c.queue.remove(i),
                None => c.queue.pop_front(),
            };
            let (range, handoffs) = match next {
                Some(r) => (r, 0),
                None => {
                    let after = handoff_after();
                    let now = self.lease_time();
                    // Each hand-off of a range doubles the time before the next one: a lease
                    // longer than the hand-off time would otherwise move between idle
                    // nodes forever, each holder's work refused before it ends.
                    let Some(i) = c
                        .running
                        .iter()
                        .enumerate()
                        .filter(|(_, l)| {
                            l.node != node
                                && now.saturating_sub(l.progressed)
                                    >= after.saturating_mul(1 << l.handoffs.min(16))
                        })
                        .min_by_key(|(_, l)| l.progressed)
                        .map(|(i, _)| i)
                    else {
                        // Leases still run elsewhere: ask again later, one may come back.
                        return Ok(Some(None));
                    };
                    let old = c.running.remove(i);
                    j.redone = true;
                    let r = (old.range, old.handoffs + 1);
                    moved = Some(old);
                    r
                }
            };
            let generation = self.generation.fetch_add(1, Ordering::SeqCst);
            c.running.push(ChunkLease {
                range,
                node: node.to_string(),
                generation,
                progressed: self.lease_time(),
                handoffs,
            });
            (project, (range, generation), moved)
        };
        let host = self.project(&project).await?;
        if let Some(old) = moved {
            tracing::info!(%job, from = %old.node, to = %node, lo = old.range.lo, "partition lease handed off");
            host.catalog
                .record_lease(
                    job,
                    old.generation,
                    old.range.lo,
                    old.range.hi,
                    &old.node,
                    "moved",
                )
                .await?;
        }
        let (r, g) = issued;
        host.catalog
            .record_lease(job, g, r.lo, r.hi, node, "running")
            .await?;
        self.save()?;
        Ok(Some(Some(issued)))
    }

    /// Each node's first partition lease, issued as it would ask for it (`next_chunk`) and
    /// sent with the job: it starts with no ask. It asks for the rest, so a fast node takes
    /// more of them than a slow one.
    async fn give_leases(
        &self,
        job: &str,
        nodes: &[Arc<NodeEntry>],
    ) -> Result<HashMap<String, Vec<Value>>> {
        let mut given: HashMap<String, Vec<Value>> = HashMap::new();
        for n in nodes {
            let next = self.next_chunk(job, &n.id).await?;
            if matches!(next, Some(Some(_))) {
                given.insert(n.id.clone(), vec![super::calls::chunk_reply(next)]);
            }
        }
        Ok(given)
    }

    /// A node runtime finished a partition lease. The job ends when every lease is done,
    /// one failed, or it was cancelled and nothing runs any more.
    pub(super) async fn chunk_done(
        &self,
        job: &str,
        generation: u64,
        status: &str,
        error: Option<String>,
    ) -> Result<()> {
        let (project, lease, outcome, stop_home) = {
            let mut jobs = self.jobs.lock().unwrap();
            let Some(j) = jobs.get_mut(job) else {
                return Ok(());
            };
            let project = j.project.clone();
            let home = j.home.clone();
            let Some(c) = j.chunks.as_mut() else {
                return Ok(());
            };
            let Some(i) = c.running.iter().position(|l| l.generation == generation) else {
                // A lease that moved meanwhile: its holder's result does not count.
                return Ok(());
            };
            let lease = c.running.remove(i);
            match status {
                "succeeded" => {
                    c.left -= 1;
                    let mut held = self.held.lock().unwrap();
                    let held = held.entry(project.clone()).or_default();
                    held.retain(|(r, _)| !r.overlaps(&lease.range));
                    held.push((lease.range, lease.node.clone()));
                }
                "cancelled" => c.cancel(),
                _ => {
                    if !matches!(c.end, LeasesEnd::Failed(_)) {
                        c.end = LeasesEnd::Failed(error.clone().unwrap_or_default());
                    }
                }
            }
            // The home node's steps of a split job wait for rows of every lease: a lease
            // that will not end stops them.
            let stop_home = matches!(c.home, HomePart::Running) && c.stopping();
            let outcome = c.outcome();
            if outcome.is_some() {
                jobs.remove(job);
            }
            (project, lease, outcome, home.filter(|_| stop_home))
        };
        self.leases_changed.notify_waiters();
        if let Some(home) = stop_home {
            self.cancel_on(&[home], job).await;
        }
        let host = self.project(&project).await?;
        let state = if status == "succeeded" {
            "done"
        } else {
            status
        };
        host.catalog
            .record_lease(
                job,
                generation,
                lease.range.lo,
                lease.range.hi,
                &lease.node,
                state,
            )
            .await?;
        if let Some(outcome) = outcome {
            self.save()?;
            host.finish(job, outcome).await?;
            self.job_done(job).await;
        }
        Ok(())
    }

    /// Send `Cancel` of a job to these node runtimes.
    pub(super) async fn cancel_on(&self, nodes: &[String], job: &str) {
        let peers: Vec<Arc<NodeEntry>> = {
            let n = self.nodes.lock().unwrap();
            nodes.iter().filter_map(|id| n.get(id).cloned()).collect()
        };
        for n in peers {
            let _ = n
                .peer
                .send_message(Message::Cancel {
                    job: job.to_string(),
                })
                .await;
        }
    }

    /// Tell every node runtime a job ended.
    pub(super) async fn job_done(&self, job: &str) {
        self.leases_changed.notify_waiters();
        let done = Message::Request {
            seq: 0,
            method: "job_done".into(),
            args: json!({"job": job}),
        };
        let nodes: Vec<Arc<NodeEntry>> = self.nodes.lock().unwrap().values().cloned().collect();
        for n in nodes {
            let _ = n.peer.send_message(done.clone()).await;
        }
    }

    /// A commit log of `job`'s partition lease `generation` arrived: the lease is making
    /// progress.
    pub(super) fn progressed(&self, job: &str, generation: u64) {
        let now = self.lease_time();
        if let Some(l) = self
            .jobs
            .lock()
            .unwrap()
            .get_mut(job)
            .and_then(|j| j.chunks.as_mut())
            .and_then(|c| c.running.iter_mut().find(|l| l.generation == generation))
        {
            l.progressed = now;
        }
    }

    pub(super) fn check_generation(&self, project: &str, job: &str, generation: u64) -> Result<()> {
        match self.jobs.lock().unwrap().get(job) {
            Some(j) if j.project != project => Err(Error::PermissionDenied(format!(
                "job {job} is not in project {project:?}"
            ))),
            Some(j)
                if j.generation != generation
                    && !j
                        .chunks
                        .as_ref()
                        .is_some_and(|c| c.running.iter().any(|l| l.generation == generation)) =>
            {
                Err(Error::PermissionDenied(format!(
                    "stale lease generation {generation} for {job} (current {})",
                    j.generation
                )))
            }
            _ => Ok(()),
        }
    }
}

/// A lease for node `n`: its plan carries only the blobs no earlier lease brought it.
fn for_node(mut lease: Message, n: &NodeEntry) -> Message {
    if let Message::Lease { plan, .. } = &mut lease
        && !plan.blobs.is_empty()
    {
        let mut sent = n.sent_blobs.lock().unwrap();
        plan.blobs.retain(|h, _| sent.insert(h.clone()));
    }
    lease
}
