//! What `fg.projects`, `fg.nodes` and the live counters of `fg.edges` read on a cluster: the
//! projects this coordinator opened (`<state dir>/projects.json`), the node runtimes that
//! joined, and the leases and counters of running jobs. A node runtime asks for them
//! (`fleet`) when a query names those tables.

use std::collections::BTreeMap;

use fg_core::{Error, Result};
use fg_store::auth::{Access, Grant, org_of, project_name};
use fg_store::catalog::now_micros;
use fg_store::system::{LeaseRow, NodeRow, ProjectRow, Scope};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{NodeEntry, Server, arg_str, parse};
use crate::ProjectHost;
use std::sync::Arc;

/// A project as `projects.json` keeps it. `store` is unset until the coordinator opens the
/// project (a client connects before its first call opens it).
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Known {
    pub(super) store: Option<String>,
    pub(super) created: i64,
    pub(super) opened: Option<i64>,
}

/// The node runtimes that left, kept for `fg.nodes` until one joins on the same host.
pub(super) type Departed = BTreeMap<String, (NodeRow, Access)>;

/// Every project the coordinator of `state_dir` opened, with its store.
pub fn known_stores(state_dir: &std::path::Path) -> Result<BTreeMap<String, String>> {
    Ok(load_known(&state_dir.join("projects.json"))?
        .into_iter()
        .filter_map(|(name, k)| Some((name, k.store?)))
        .collect())
}

pub(super) fn load_known(path: &std::path::Path) -> Result<BTreeMap<String, Known>> {
    match std::fs::read(path) {
        Ok(b) => serde_json::from_slice(&b).map_err(Error::protocol),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(e) => Err(e.into()),
    }
}

fn node_row(n: &NodeEntry) -> NodeRow {
    NodeRow {
        id: n.id.clone(),
        host: n.host.clone(),
        labels: n.labels.clone(),
        cpu: n.resources.cpu,
        gpu: n.resources.gpu,
        memory: n.memory,
        budget: n.resources.memory_bytes,
        started: n.started,
        alive: true,
        leases: vec![],
        version: n.version.clone(),
    }
}

/// Whether a node runtime serves every organization (an operator node, or a cluster
/// without tokens): only such a node gets every organization's fleet rows.
pub(super) fn serves_every_org(node: &Access) -> bool {
    matches!(
        node,
        Access::Local
            | Access::Token {
                grant: Grant::Node { org: None, .. },
                ..
            }
    )
}

/// Whose rows a node runtime may ask for: every organization's only for a client that sees
/// the cluster, through a node that serves every organization.
fn scope_for(node: &Access, asked: Scope) -> Scope {
    match (asked, serves_every_org(node)) {
        (Scope::Cluster, true) => Scope::Cluster,
        _ => Scope::Org,
    }
}

impl Server {
    /// Project `project` (`org.project`), for SQL of organization `reader` to read its
    /// `table`: one a client opened before (SQL never creates a project), and in another
    /// organization, one that shares `table` with `reader` or with every one.
    pub(super) async fn readable(
        &self,
        project: &str,
        table: &str,
        reader: &str,
    ) -> Result<Arc<ProjectHost>> {
        let opened = self
            .known
            .lock()
            .unwrap()
            .get(project)
            .is_some_and(|k| k.store.is_some());
        let own = org_of(project) == reader;
        if !opened {
            return Err(match own {
                true => Error::NotFound(format!(
                    "no project {:?} in organization {reader:?}",
                    project_name(project)
                )),
                false => not_shared(project, table, reader),
            });
        }
        let host = self.project(project).await?;
        if !own {
            let shares = host.catalog.shares().await?;
            let to = shares.get(table).map(Vec::as_slice).unwrap_or_default();
            if !to.iter().any(|o| o == reader || o == "public") {
                return Err(not_shared(project, table, reader));
            }
        }
        Ok(host)
    }

    /// Change the record of `project` and write `projects.json` (atomic rename).
    pub(super) fn record_project(&self, project: &str, change: impl FnOnce(&mut Known)) {
        let mut known = self.known.lock().unwrap();
        change(known.entry(project.to_string()).or_insert_with(|| Known {
            created: now_micros(),
            ..Known::default()
        }));
        self.write_known(&known);
    }

    pub(super) fn forget_project_record(&self, project: &str) {
        let mut known = self.known.lock().unwrap();
        known.remove(project);
        self.write_known(&known);
    }

    fn write_known(&self, known: &BTreeMap<String, Known>) {
        let path = self.opts.state_dir.join("projects.json");
        let tmp = path.with_extension("json.tmp");
        let written = serde_json::to_vec(known)
            .map_err(Error::protocol)
            .and_then(|b| Ok(std::fs::write(&tmp, b)?))
            .and_then(|()| Ok(std::fs::rename(&tmp, &path)?));
        if let Err(e) = written {
            tracing::warn!("writing {}: {e}", path.display());
        }
    }

    /// Keep a node runtime that left in `fg.nodes`, with `alive` false.
    pub(super) fn depart(&self, n: &NodeEntry) {
        self.departed.lock().unwrap().insert(
            n.id.clone(),
            (
                NodeRow {
                    alive: false,
                    ..node_row(n)
                },
                n.access.clone(),
            ),
        );
    }

    /// A node runtime joined on `host`: earlier ones there are not listed any more.
    pub(super) fn rejoined(&self, host: &str) {
        self.departed
            .lock()
            .unwrap()
            .retain(|_, (n, _)| n.host != host);
    }

    fn projects_of(&self, project: &str, scope: Scope) -> Vec<ProjectRow> {
        self.known
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| scope == Scope::Cluster || org_of(name) == org_of(project))
            .filter_map(|(name, k)| {
                Some(ProjectRow {
                    org: org_of(name).to_string(),
                    name: project_name(name).to_string(),
                    store: k.store.clone()?,
                    created: k.created,
                    opened: k.opened,
                })
            })
            .collect()
    }

    /// The node runtimes serving `project` (all of them for `Scope::Cluster`), each with the
    /// leases it holds of the projects in scope.
    fn nodes_of(&self, project: &str, scope: Scope) -> Vec<NodeRow> {
        let visible = |p: &str| scope == Scope::Cluster || org_of(p) == org_of(project);
        let mut rows: Vec<NodeRow> = self
            .nodes
            .lock()
            .unwrap()
            .values()
            .filter(|n| scope == Scope::Cluster || n.access.allows(project))
            .map(|n| node_row(n))
            .collect();
        rows.extend(
            self.departed
                .lock()
                .unwrap()
                .values()
                .filter(|(_, a)| scope == Scope::Cluster || a.allows(project))
                .map(|(n, _)| n.clone()),
        );
        let jobs = self.jobs.lock().unwrap();
        let mut ids: Vec<&String> = jobs.keys().collect();
        ids.sort();
        for id in ids {
            let j = &jobs[id];
            if !visible(&j.project) {
                continue;
            }
            let lease = |generation, lo, hi| LeaseRow {
                org: org_of(&j.project).to_string(),
                project: project_name(&j.project).to_string(),
                job: id.clone(),
                generation: Some(generation),
                lo,
                hi,
            };
            for n in &mut rows {
                if j.home.as_deref() == Some(n.id.as_str()) {
                    n.leases.push(lease(j.generation, None, None));
                }
                for l in j.chunks.iter().flat_map(|c| &c.running) {
                    if l.node == n.id {
                        n.leases
                            .push(lease(l.generation, Some(l.range.lo), Some(l.range.hi)));
                    }
                }
            }
        }
        rows
    }

    /// `fleet`: a node runtime asks for a fleet table's rows for a client query of
    /// `project`; `running` is the live counters of that project's jobs.
    pub(super) async fn fleet(&self, access: &Access, args: &Value) -> Result<Value> {
        let project = arg_str(args, "project")?;
        access.check(project)?;
        let scope = scope_for(access, parse(&args["scope"])?);
        Ok(match arg_str(args, "table")? {
            "projects" => json!(self.projects_of(project, scope)),
            "nodes" => json!(self.nodes_of(project, scope)),
            "running" => json!(self.project(project).await?.coordinator.running()),
            other => return Err(Error::Protocol(format!("no fleet table {other:?}"))),
        })
    }
}

/// The same answer whether or not the project or table exists.
fn not_shared(project: &str, table: &str, reader: &str) -> Error {
    Error::PermissionDenied(format!(
        "{project}.{table} is not shared with organization {reader:?} (fg share)"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_operator_node_asks_for_every_organization() {
        let node = |org: Option<&str>| Access::Token {
            id: "t".into(),
            grant: Grant::Node {
                org: org.map(str::to_string),
                hosts: vec![],
                policy: None,
            },
        };
        assert_eq!(scope_for(&node(None), Scope::Cluster), Scope::Cluster);
        assert_eq!(scope_for(&node(Some("p")), Scope::Cluster), Scope::Org);
        assert_eq!(scope_for(&node(None), Scope::Org), Scope::Org);
        assert_eq!(scope_for(&Access::Local, Scope::Cluster), Scope::Cluster);
    }
}
