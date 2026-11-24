use super::placement::record_failure;
use super::*;

/// Why `n` may not touch the store root `uri` whose store_id is `id`, if it may not.
pub(super) fn unseen(n: &NodeEntry, uri: &str, id: &str) -> Option<String> {
    match n.stores.lock().unwrap().get(uri) {
        Some(Seen::Id(x)) if x == id => None,
        Some(Seen::Id(x)) => Some(format!("different store_id ({x})")),
        Some(Seen::Unseen(why)) => Some(why.clone()),
        None => Some("did not report it".into()),
    }
}

/// The store roots `plan`'s steps of `ops` touch (`None`: every step, the home node's
/// part): those holding a table one of their nodes reads or writes, or their op caches.
pub(super) fn roots_of<'a>(
    plan: &'a JobPlan,
    ops: Option<&[String]>,
) -> Vec<(&'a str, &'a fg_protocol::StoreUse)> {
    if plan.stores.is_empty() {
        return Vec::new();
    }
    let Some(ops) = ops else {
        return plan.stores.iter().map(|(u, s)| (u.as_str(), s)).collect();
    };
    let mut touched: BTreeSet<String> = ops.iter().map(|o| format!("cache:{o}")).collect();
    let calls: BTreeSet<&str> = plan
        .graph
        .nodes
        .iter()
        .filter(|n| matches!(&n.kind, fg_protocol::NodeKind::Call { op, .. } if ops.contains(op)))
        .map(|n| n.id.as_str())
        .collect();
    for n in plan
        .graph
        .nodes
        .iter()
        .filter(|n| calls.contains(n.id.as_str()))
    {
        if let fg_protocol::NodeKind::Call {
            args, row_table, ..
        } = &n.kind
        {
            touched.extend(row_table.iter().cloned());
            for a in args {
                if let Some(t) = a.value.table() {
                    touched.insert(t.to_string());
                }
            }
        }
    }
    for t in &plan.graph.tables {
        let writes = t.source.nodes().iter().any(|n| calls.contains(n))
            || t.columns.iter().any(|c| calls.contains(c.node.as_str()));
        if writes {
            touched.insert(t.name.clone());
        }
    }
    plan.stores
        .iter()
        .filter(|(_, s)| s.datasets.iter().any(|d| touched.contains(d)))
        .map(|(u, s)| (u.as_str(), s))
        .collect()
}

/// A probe reply saying `why` for each of `roots`.
pub(super) fn all_unseen(roots: &[String], why: &str) -> Value {
    Value::Object(
        roots
            .iter()
            .map(|r| (r.clone(), json!({"unseen": why})))
            .collect(),
    )
}

/// The store roots a partition lease of `plan` touches: those of its per-row part when the
/// job is split, else every one.
pub(super) fn lease_roots(plan: &JobPlan) -> Vec<(&str, &fg_protocol::StoreUse)> {
    match &plan.split {
        Some(split) => {
            let ops: Vec<String> = plan
                .graph
                .nodes
                .iter()
                .filter(|n| split.producers.contains(&n.id))
                .filter_map(|n| match &n.kind {
                    fg_protocol::NodeKind::Call { op, .. } => Some(op.clone()),
                    _ => None,
                })
                .collect();
            roots_of(plan, Some(&ops))
        }
        None => roots_of(plan, None),
    }
}

/// Whether `n` sees every one of `roots`.
pub(super) fn sees(n: &NodeEntry, roots: &[(&str, &fg_protocol::StoreUse)]) -> bool {
    roots.iter().all(|(u, s)| unseen(n, u, &s.id).is_none())
}

/// The planning error for steps (`who`) that may run on `candidates` by their other
/// constraints, none of which sees one of `roots` (design §7): it names the store, the
/// nodes that see it, and each candidate's reason.
pub(super) fn store_error(
    who: &str,
    roots: &[(&str, &fg_protocol::StoreUse)],
    candidates: &[&Arc<NodeEntry>],
    all: &[Arc<NodeEntry>],
) -> Error {
    let (uri, root) = roots
        .iter()
        .find(|(u, s)| candidates.iter().all(|n| unseen(n, u, &s.id).is_some()))
        .or(roots.first())
        .copied()
        .expect("a store error names a store");
    let table = root
        .datasets
        .iter()
        .find(|d| !d.starts_with("cache:"))
        .or(root.datasets.first())
        .map_or(String::new(), |d| match d.strip_prefix("cache:") {
            Some(op) => format!("the cache of op {op:?}"),
            None => format!("table {d:?}"),
        });
    let seen: Vec<&str> = all
        .iter()
        .filter(|n| unseen(n, uri, &root.id).is_none())
        .map(|n| n.host.as_str())
        .collect();
    let reasons: Vec<String> = candidates
        .iter()
        .filter_map(|n| unseen(n, uri, &root.id).map(|r| format!("{}: {r}", n.host)))
        .collect();
    Error::Planning(format!(
        "{table} is in store {uri} (store_id {}); {who} may run on {}; {}; {}",
        root.id,
        if candidates.is_empty() {
            "no node".to_string()
        } else {
            candidates
                .iter()
                .map(|n| n.host.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        },
        if seen.is_empty() {
            "no node sees it".to_string()
        } else {
            format!("it is seen only by {}", seen.join(", "))
        },
        reasons.join("; ")
    ))
}

impl Server {
    /// Ask nodes what they see at store roots (URI, store_id): each probes them (reads
    /// the root's `_fieldgraph.json`, writes a probe file), keeps probing them from then
    /// on, and reports changes (`stores`).
    pub(super) async fn probe_stores(&self, nodes: &[Arc<NodeEntry>], roots: &[String]) {
        if roots.is_empty() {
            return;
        }
        let probes = nodes.iter().map(|n| async move {
            let asked = n.peer.call("probe_stores", json!({"uris": roots}));
            let seen = match tokio::time::timeout(PROBE_TIMEOUT, asked).await {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => all_unseen(roots, &format!("probe failed: {e}")),
                Err(_) => all_unseen(roots, "did not answer the probe"),
            };
            let mut stores = n.stores.lock().unwrap();
            for uri in roots {
                stores.insert(uri.clone(), Seen::from_wire(&seen[uri]));
            }
        });
        futures::future::join_all(probes).await;
    }

    /// Make sure every ready node of `project` reported what it sees at `stores`, probing
    /// the ones that did not.
    pub(super) async fn ensure_seen(
        &self,
        project: &str,
        stores: &BTreeMap<String, fg_protocol::StoreUse>,
    ) {
        let roots: Vec<String> = stores.keys().cloned().collect();
        if roots.is_empty() {
            return;
        }
        let nodes: Vec<Arc<NodeEntry>> = self
            .ready_nodes(project)
            .into_iter()
            .filter(|n| {
                let stores = n.stores.lock().unwrap();
                roots.iter().any(|r| !stores.contains_key(r))
            })
            .collect();
        self.probe_stores(&nodes, &roots).await;
    }

    /// A node's report that what it sees at store roots changed. A job whose home node
    /// lost a root it uses fails with the reason; partition leases on that node go back to
    /// the queue, for nodes that see the root.
    pub(super) async fn stores_changed(&self, node: &str, seen: &Value) {
        let Some(n) = self.nodes.lock().unwrap().get(node).cloned() else {
            return;
        };
        if let Some(m) = seen.as_object() {
            let mut stores = n.stores.lock().unwrap();
            for (uri, v) in m {
                stores.insert(uri.clone(), Seen::from_wire(v));
            }
        }
        let mut failed = Vec::new();
        let mut leases_lost = Vec::new();
        {
            let mut jobs = self.jobs.lock().unwrap();
            for (id, j) in jobs.iter_mut() {
                let lost = |roots: Vec<(&str, &fg_protocol::StoreUse)>| {
                    roots
                        .into_iter()
                        .find_map(|(u, s)| unseen(&n, u, &s.id).map(|why| (u.to_string(), why)))
                };
                if let Some(c) = j.chunks.as_mut()
                    && c.running.iter().any(|l| l.node == node)
                    && lost(lease_roots(&j.plan)).is_some()
                {
                    let (gone, kept): (Vec<_>, Vec<_>) =
                        c.running.drain(..).partition(|l| l.node == node);
                    c.running = kept;
                    j.redone = true;
                    for l in gone.into_iter().rev() {
                        c.queue.push_front(l.range);
                    }
                    self.leases_changed.notify_waiters();
                    leases_lost.push(id.clone());
                }
                let runs_home = j.home.as_deref() == Some(node)
                    && j.chunks
                        .as_ref()
                        .is_none_or(|c| matches!(c.home, HomePart::Running));
                if runs_home && let Some((uri, why)) = lost(roots_of(&j.plan, None)) {
                    failed.push((
                        id.clone(),
                        j.project.clone(),
                        format!("node runtime {} lost store {uri}: {why}", n.host),
                    ));
                }
            }
            for (id, _, _) in &failed {
                jobs.remove(id);
            }
        }
        for id in leases_lost {
            tracing::warn!(job = %id, %node, "its partition leases there go to other nodes");
            self.cancel_on(&[node.to_string()], &id).await;
        }
        for (id, project, why) in failed {
            tracing::warn!(job = %id, "{why}");
            let _ = self.save();
            self.cancel_on(&[node.to_string()], &id).await;
            if let Ok(host) = self.project(&project).await {
                record_failure(&host, &id, "Storage", &why).await;
                let _ = host.finish(&id, JobOutcome::Failed(why)).await;
            }
            self.job_done(&id).await;
        }
    }
}
