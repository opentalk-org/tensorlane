//! The state of an actor travels with the table that its call made. A project
//! that calls the actor again continues from there.
use super::{Arc, Caller, Error, Map, Project, Result, Store, invalid, runtime};
use tl_graph::{ActorId, Compilation, NodeId, OpKind, OpNode};
use tl_pack::ArtifactReader;
use tl_store::{CallState, CallStates, CopiedState, Editable, GrantedState};

/// Asks for the states behind the table that is being exported.
pub type StateRequest<'a> = dyn FnMut() -> std::pin::Pin<Box<dyn Future<Output = Result<CallStates<GrantedState>>> + Send + 'a>>
    + Send
    + 'a;

/// The actors whose state an operation leaves behind.
fn actors(node: &OpNode) -> Vec<&ActorId> {
    match &node.kind {
        OpKind::Loop { body, .. } => body.actors.keys().collect(),
        _ => node.actors.iter().collect(),
    }
}

fn secret(node: &OpNode) -> bool {
    let body = match &node.kind {
        OpKind::Loop { body, .. } => body.nodes.values().any(secret),
        _ => false,
    };
    body || !node.secret_names().is_empty()
}

/// The operations behind a stored table: its own under the name of the table
/// and that of each computed column under `table/column`.
fn operations(compiled: &Compilation, table: &str) -> Map<String, NodeId> {
    let Some(port) = compiled.names.tables.get(table).filter(|t| !t.ephemeral) else { return Map::new() };
    let columns =
        port.columns.iter().filter(|(name, r)| !port.temp.contains(*name) && r.node != port.row.node);
    let columns = columns.map(|(name, r)| (format!("{table}/{name}"), r.node.clone()));
    let called = |id: &NodeId| compiled.graph.nodes.get(id).is_some_and(|node| !actors(node).is_empty());
    let all = columns.chain([(table.to_owned(), port.row.node.clone())]);
    all.filter(|(_, id)| called(id)).collect()
}

pub(super) fn stateful(compiled: &Compilation, table: &str) -> bool {
    !operations(compiled, table).is_empty()
}

impl<S> Project<S>
where
    Store<S>: Editable + ArtifactReader + Clone + Send + 'static,
{
    /// Only a holder of the table's own export asks for this.
    pub async fn pull_states(
        &self,
        caller: &Caller,
        branch: &str,
        commit: &str,
        table: &str,
    ) -> Result<CallStates<GrantedState>> {
        self.authorize(caller)?;
        let (store, archives) = (self.store.clone(), self.archives());
        let (branch, commit) = (branch.to_owned(), commit.to_owned());
        let table = table.to_owned();
        tokio::task::spawn_blocking(move || {
            let snapshot = Arc::new(store.history().read_at(&branch, Some(&commit), false)?);
            let compiled =
                super::super::inputs::resolved(&archives, super::super::inputs::authorize(snapshot.base())?)?;
            let mut states = CallStates::new();
            for (place, id) in operations(&compiled, &table) {
                let node = &compiled.graph.nodes[&id];
                // Every import adds a longer name for the same declaration.
                let named = |actor: &ActorId| {
                    let all =
                        compiled.names.actors.iter().filter(|(_, id)| *id == actor).map(|(name, _)| name);
                    let declared =
                        all.min_by_key(|name| name.rsplit(':').next().map(|n| n.matches('.').count()));
                    declared.cloned().ok_or(Error::PlanStale)
                };
                let actors = actors(node);
                let names = actors.iter().map(|actor| named(actor)).collect::<Result<Vec<_>>>()?;
                let found: Vec<GrantedState> = if secret(node) {
                    names.iter().map(|_| CallState::Secret).collect()
                } else {
                    let calls: Vec<_> = actors.into_iter().map(|actor| (id.clone(), actor.clone())).collect();
                    store.call_states(&commit, &calls)?
                };
                states.insert(place, names.into_iter().zip(found).collect());
            }
            Ok(states)
        })
        .await
        .map_err(runtime)?
    }

    /// Store the granted states here, before the tables become visible.
    pub(super) async fn receive_states(
        &self,
        granted: CallStates<GrantedState>,
        binding: Option<(&std::path::Path, &tl_run::StoreId)>,
    ) -> Result<CallStates<CopiedState>> {
        let mut states = CallStates::new();
        for (place, granted) in granted {
            let mut copied = Map::new();
            for (actor, mut state) in granted {
                if let CallState::Saved((_, grant)) = &mut state
                    && let Some((directory, store)) = binding
                {
                    grant.bind_override(directory, store)?;
                }
                copied.insert(actor, self.store.receive_state(state).await?);
            }
            if states.insert(place, copied).is_some() {
                return Err(invalid("repeated actor state"));
            }
        }
        Ok(states)
    }
}
