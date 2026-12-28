//! An actor continues from its call before this one. Where that call belongs
//! to an upstream project, its state comes from there.
use super::{Required, stored};
use std::ops::ControlFlow;
use tl_catalog::ResolvedNode;
use tl_core::{Error, Map, Result, Set};
use tl_graph::{ActorId, InputSpec, NodeId, OpKind, SourceMap, is_actor_slot};
use tl_plan::PlanRequest;
use tl_run::Origin;
use tl_store::{CallState, CopiedStates, PlanningBase, Store, states_hash};
use tl_stream::Checkpoint;

fn mount_of<'a>(required: &'a Required, path: &str) -> Option<&'a String> {
    // A nested mount has the longer name.
    required.keys().filter(|mount| path.starts_with(mount.as_str())).max_by_key(|mount| mount.len())
}

/// Read a mount also for the calls that this project continues from. Another
/// run of such a call would start over: over an empty table where the upstream
/// project has its own rows, or with an actor that is not deterministic.
pub(in crate::project::preview) fn select(
    required: &Required,
    names: &SourceMap,
    plan: &mut PlanRequest,
) -> Result<()> {
    if plan.graph.actors.is_empty() || required.is_empty() {
        return Ok(());
    }
    // Tables that come as copies, and inputs that no copy is made of.
    let (mut copied, mut absent, mut named) = (Set::new(), Set::new(), Set::new());
    let mut unstored = Map::new();
    for (path, table) in &names.tables {
        let Some(mount) = mount_of(required, path) else { continue };
        let id = &table.row.node;
        if !table.ephemeral {
            named.insert(id);
            named.extend(stored(table).map(|(_, r)| &r.node));
        } else {
            unstored.insert(id, path);
        }
        if plan.origins.contains(mount) {
            copied.insert(id);
        } else if let Some(node) = plan.graph.nodes.get(id)
            && matches!(node.kind, OpKind::Input(InputSpec::Editable))
        {
            absent.insert(id);
        }
    }
    let created = names.sources.iter().filter_map(|(file, ids)| Some((mount_of(required, file)?, ids)));
    let created: Vec<_> = created.collect();
    let reads_absent = |start| {
        let (mut seen, mut pending) = (Set::new(), vec![start]);
        while let Some(id) = pending.pop() {
            if absent.contains(id) {
                return true;
            }
            if seen.insert(id)
                && let Some(node) = plan.graph.nodes.get(id)
            {
                pending.extend(node.inputs.values().map(|input| &input.node));
            }
        }
        false
    };
    let repeats = |actor: &ActorId| plan.graph.actors.get(actor).is_some_and(|spec| spec.deterministic);
    let mut pending: Vec<_> = plan.targets.iter().map(|target| &target.node).collect();
    let (mut seen, mut mounts, mut calls) = (Set::new(), Set::new(), Vec::new());
    while let Some(id) = pending.pop() {
        // A table that is read from an upstream project brings no calls along.
        if copied.contains(id) || !seen.insert(id) {
            continue;
        }
        let Some(node) = plan.graph.nodes.get(id) else { continue };
        for (slot, input) in &node.inputs {
            if let Some(actor) = node.actor_input(slot).filter(|_| is_actor_slot(slot))
                && let Some((mount, _)) = created.iter().find(|(_, ids)| ids.contains(&input.node))
            {
                calls.push((*mount, &input.node));
                if reads_absent(&input.node) || !repeats(actor) && named.contains(&input.node) {
                    mounts.insert((*mount).clone());
                }
            }
            pending.push(&input.node);
        }
    }
    for (mount, id) in calls {
        if let Some(path) = unstored.get(id).filter(|_| !named.contains(id))
            && (mounts.contains(mount) || plan.origins.contains(mount))
        {
            return Err(Error::Definition(format!(
                "a call here continues from {path}, which is temp there: store it to keep the state of its actor"
            )));
        }
    }
    plan.origins.extend(mounts);
    Ok(())
}

/// The calls of upstream projects that work of this project continues from.
fn continued<'a>(plan: &'a PlanRequest, base: &PlanningBase) -> Map<&'a NodeId, Set<&'a ActorId>> {
    let mut calls = Map::<_, Set<_>>::new();
    let mut pending: Vec<_> = plan.targets.iter().map(|target| &target.node).collect();
    let mut seen = Set::new();
    while let Some(id) = pending.pop() {
        if base.imports.contains_key(id) || !seen.insert(id) {
            continue;
        }
        let Some(node) = plan.graph.nodes.get(id) else { continue };
        for (slot, input) in &node.inputs {
            if let Some(actor) = node.actor_input(slot).filter(|_| is_actor_slot(slot))
                && base.imports.contains_key(&input.node)
            {
                calls.entry(&input.node).or_default().insert(actor);
            }
            pending.push(&input.node);
        }
    }
    calls
}

type States = Map<ActorId, Option<Checkpoint>>;

/// The states of the calls that this project continues from.
pub(super) struct Continued(Vec<(NodeId, States)>);

/// Find those states in the copies. Returns a mount that has to be pulled
/// first. All such mounts are then in the downloads of `base`.
pub(super) fn resolve<S>(
    store: &Store<S>,
    required: &Required,
    names: &SourceMap,
    plan: &PlanRequest,
    base: &mut PlanningBase,
    imported: &Map<NodeId, bool>,
) -> Result<ControlFlow<String, Continued>> {
    let (mut found, mut waiting) = (Vec::new(), None);
    let mut commits = Map::new();
    for (id, actors) in continued(plan, base) {
        let label = |actor: &ActorId| {
            let all = names.actors.iter().filter(|(_, id)| *id == actor).map(|(name, _)| name.as_str());
            all.min_by_key(|name| name.len()).unwrap_or(actor).to_owned()
        };
        let refuse = |actor: &ActorId, why: &str| {
            Error::VersionGone(format!("cannot continue {} from its last call upstream: {why}", label(actor)))
        };
        let first = *actors.first().ok_or(Error::PlanStale)?;
        let origin = base.imports[id].origin.clone().ok_or(Error::PlanStale)?;
        let places = places(required, names, id);
        let mount = places.first().ok_or(Error::PlanStale)?.0;
        if imported.get(id) == Some(&false) {
            waiting = Some(mount);
            continue;
        }
        let key = (origin.store.clone(), origin.commit.clone());
        if !commits.contains_key(&key) {
            let states = match store.history().copied_states(&key.0, &key.1)? {
                CopiedStates::Copied(states) => states,
                CopiedStates::Unsupported => {
                    return Err(refuse(first, "copies between hosted projects have no actor states"));
                }
                CopiedStates::Absent(commit) => {
                    let remote = required[mount].1.as_deref();
                    request(store, &commit, remote, base)?
                        .ok_or_else(|| refuse(first, "its branch has a newer run, fetch that one"))?;
                    waiting = Some(mount);
                    continue;
                }
            };
            commits.insert(key.clone(), states);
        }
        let states = places
            .iter()
            .find_map(|(_, place)| commits[&key].get(place))
            .ok_or_else(|| refuse(first, "its state is not stored there"))?;
        let mut bound = States::new();
        for actor in actors {
            let own = names.actors.iter().filter(|(_, id)| *id == actor);
            let state = own.filter_map(|(name, _)| states.get(name.strip_prefix(mount.as_str())?)).next();
            let state = match state {
                Some(CallState::Saved(log)) => Some(log.clone()),
                Some(CallState::Empty) => None,
                Some(CallState::Secret) => return Err(refuse(actor, "it uses secrets of that project")),
                Some(CallState::Missing) | None => {
                    return Err(refuse(actor, "its state is not stored there"));
                }
            };
            bound.insert(actor.clone(), state);
        }
        let node: &mut ResolvedNode = base.imports.get_mut(id).ok_or(Error::PlanStale)?;
        node.actors = Some(states_hash(states));
        found.push((id.clone(), bound));
    }
    Ok(match waiting {
        Some(mount) => ControlFlow::Break(mount.trim_end_matches('/').to_owned()),
        None => ControlFlow::Continue(Continued(found)),
    })
}

/// Ask for the pull of an upstream commit.
fn request<S>(
    store: &Store<S>,
    commit: &Origin,
    remote: Option<&str>,
    base: &mut PlanningBase,
) -> Result<Option<()>> {
    let name = store.history().pull_name(commit, remote)?;
    Ok(name.map(|name| {
        base.downloads.insert(name, commit.clone());
    }))
}

/// Where the upstream commit has the result of a call, by mount and name.
fn places<'a>(required: &'a Required, names: &SourceMap, id: &NodeId) -> Vec<(&'a String, String)> {
    let mut found = Vec::new();
    for (path, table) in names.tables.iter().filter(|(_, table)| !table.ephemeral) {
        let Some(mount) = mount_of(required, path) else { continue };
        let name = &path[mount.len()..];
        if table.row.node == *id {
            found.push((mount, name.to_owned()));
        } else {
            let columns = stored(table).filter(|(_, r)| r.node == *id);
            found.extend(columns.map(|(column, _)| (mount, format!("{name}/{column}"))));
        }
    }
    found
}

impl Continued {
    /// The executions of the imported nodes are known now.
    pub(super) fn bind<S>(self, store: &Store<S>, base: &PlanningBase) -> Result<()> {
        for (id, states) in self.0 {
            let execution = base.imports[&id].execution.as_ref().ok_or(Error::PlanStale)?;
            store.history().bind_states(&id, execution, states)?;
        }
        Ok(())
    }
}
