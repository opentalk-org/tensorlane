//! Every admitted operation runs here, whichever transport it came from.
use super::*;
use std::sync::Arc;

/// Follows changes until its reader or the owner stops.
pub(super) fn endless(operation: &Operation) -> bool {
    matches!(
        operation,
        Operation::Ui { .. }
            | Operation::App(_)
            | Operation::OpenActor(_)
            | Operation::Subscribe(_)
            | Operation::Watch(_)
            | Operation::Health { watch: true }
            | Operation::Observe { mode: Observe::Watch | Observe::Wait { .. }, .. }
    )
}

/// Run one admitted operation, until its token stops working.
pub(super) async fn execute<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    index: usize,
    owner: &Project<S>,
    caller: Caller,
    operation: Operation,
    keys: &Arc<Keys>,
    hosted: Option<Hosted<'_>>,
) -> Result<()> {
    let principal = caller.principal.clone();
    // Admission has just checked the token, so what answers at once needs
    // no second look at it.
    let run = async {
        if let (Port::Http(exchange), Some(once)) = (port, caller.once.clone()) {
            return repeat::execute(exchange, index, owner, caller, &once, operation, keys, hosted).await;
        }
        perform(port, index, owner, caller, operation, keys, hosted).await
    };
    tokio::select! {
        biased;
        result = run => result,
        reason = keys.revoked(&principal) => Err(reason),
    }
}

/// Follow each operation until it ends. One that fails leaves the others.
async fn watch<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    index: usize,
    owner: &Project<S>,
    caller: Caller,
    watched: Vec<Operation>,
    keys: &Arc<Keys>,
    hosted: Option<Hosted<'_>>,
) -> Result<()> {
    let Port::Http(exchange) = port else { return Err(invalid("expected an HTTP request")) };
    let following = watched.into_iter().zip(0..).map(|(operation, of)| {
        let (port, caller) = (Port::Event(exchange, of), caller.clone());
        async move {
            let about = tl_api::About::request(&operation);
            match Box::pin(perform(port, index, owner, caller, operation, keys, hosted)).await {
                Ok(()) => port.send(Reply::Done).await,
                Err(error) => exchange.ended(of, &tl_api::Fault::new(&error, about)).await,
            }
        }
    });
    futures::future::try_join_all(following).await.map(drop)
}

pub(super) async fn perform<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    index: usize,
    owner: &Project<S>,
    caller: Caller,
    operation: Operation,
    keys: &Arc<Keys>,
    hosted: Option<Hosted<'_>>,
) -> Result<()> {
    let nodes = hosted.map(|(nodes, _)| nodes);
    match source::version(owner, &caller, operation)? {
        Operation::Doctor { branch } if index != 0 => {
            let authority = hosted.map(|(_, authority)| authority.clone());
            tokio::task::spawn_blocking(move || match authority {
                Some(authority) => authority.check(),
                None => crate::secret::check(),
            })
            .await
            .map_err(runtime)??;
            let mut state = owner.doctor(&caller, &branch).await?;
            if let Some(nodes) = nodes {
                nodes.diagnose(&mut state).await?;
            }
            port.send(Reply::Resources(Box::new(state))).await
        }
        Operation::Resources => {
            let state = owner.resources(&caller)?;
            port.send(Reply::Resources(Box::new(state))).await
        }
        Operation::Permissions => {
            let granted = tl_api::Permission::ALL.into_iter().filter(|one| caller.scope.granted(one.name()));
            port.send(Reply::Permissions(granted.collect())).await
        }
        Operation::Health { watch } if !watch || index != 0 => {
            let mut updates = owner.health(&caller)?;
            loop {
                let state = updates.borrow_and_update().clone();
                port.send(Reply::Health(state)).await?;
                if !watch {
                    return Ok(());
                }
                updates.changed().await.map_err(runtime)?;
            }
        }
        Operation::Delegate { branch, target, action } if index != 0 && hosted.is_some() => {
            transfer::delegate(port.lane()?, owner, &caller, hosted.unwrap(), branch, target, action).await
        }
        Operation::Receive { remote, ticket } if index != 0 && hosted.is_some() => {
            transfer::accept(port.lane()?, owner, &caller, hosted.unwrap(), remote, ticket).await
        }
        Operation::Offer(branch) if index != 0 => {
            transfer::offer(port.lane()?, owner, &caller, branch, nodes.is_some()).await
        }
        Operation::Import(dst, pack) if index != 0 => {
            let nodes = nodes.ok_or_else(|| invalid("expected hosted destination"))?;
            transfer::import(port.lane()?, owner, &caller, nodes, dst, *pack).await
        }
        Operation::Promote(request) if nodes.is_some() && index != 0 => {
            let id = owner.promote(&caller, *request).await?;
            port.send(Reply::Moved(Some(id))).await
        }
        Operation::Tracked(name) if index != 0 => {
            let (name, origin, offline) = owner.tracked(&caller, name).await?;
            port.send(Reply::Tracking(name, Box::new(origin), offline)).await
        }
        Operation::Federated(branch, query, tables) if nodes.is_none() && index != 0 => {
            transfer::federated(port.lane()?, owner, (&caller, keys), (branch, query), tables).await
        }
        Operation::Pull(request) if index != 0 => {
            transfer::pull(port.lane()?, owner, &caller, *request, nodes.is_some()).await
        }
        Operation::ExportSource(branch) if index != 0 => {
            transfer::export(port.lane()?, owner, &caller, branch).await
        }
        Operation::Track { remote, origin } if nodes.is_none() && index != 0 => {
            transfer::track(port.lane()?, owner, &caller, remote, *origin).await
        }
        Operation::StageSource(named) if nodes.is_some() && index != 0 => {
            transfer::stage(port.lane()?, owner, &caller, named).await
        }
        Operation::PlanInputs(request) if nodes.is_none() && index != 0 => {
            let plan = source::plan(owner, &caller, *request, false).await?;
            port.send(Reply::Sources(owner.plan_inputs(&caller, plan).await?)).await
        }
        Operation::Plan(request) if index != 0 => {
            let plan = source::plan(owner, &caller, *request, nodes.is_some()).await?;
            port.plan(owner.plan(&caller, plan).await?).await
        }
        Operation::Retry(request) if index != 0 => {
            let info = owner.retry(&caller, request).await?;
            port.send(Reply::Run(Box::new(info))).await
        }
        Operation::OpenActor(request) if index != 0 => {
            let mut request = *request;
            let named = std::mem::take(&mut request.source);
            let branch = request.branch.as_deref();
            let (git, _) = owner.freeze(&caller, named, &[branch]).await?;
            let request = request.with(|_| git);
            if let Port::Http(exchange) = port {
                return actor::open(exchange, owner, &caller, request, hosted).await;
            }
            let notify = |peer| port.send(Reply::Actor(peer));
            if let Some((nodes, authority)) = hosted {
                nodes.actor(owner, &caller, authority, request, Client::Lane(port.lane()?), notify).await
            } else {
                owner.start_actor(&caller, request, notify).await
            }
        }
        Operation::Run(request) if index != 0 => {
            let run = source::run(owner, &caller, *request, nodes.is_some()).await?;
            match owner.run_or_download(&caller, run).await? {
                tl_coord::Admission::Started(info) => port.send(Reply::Run(info)).await,
                tl_coord::Admission::Downloads(origins, hash) if nodes.is_none() => {
                    port.send(Reply::Downloads(origins, hash)).await
                }
                tl_coord::Admission::Downloads(..) => Err(invalid("hosted dependency is unavailable")),
            }
        }
        Operation::Observe { branch, run, mode } if index != 0 || matches!(mode, Observe::Once) => {
            observation::observe(port, owner.observe(&caller, &branch, run)?, mode, || {
                owner.resources(&caller)
            })
            .await
        }
        Operation::CancelRun(id) => port.send(Reply::Cancelled(owner.cancel(&caller, &id)?)).await,
        Operation::SnapshotTables { branch, commit, after } if index != 0 => {
            let tables = owner.snapshot_tables(&caller, branch, commit, after).await?;
            port.send(Reply::SnapshotTables(Box::new(tables))).await
        }
        Operation::Tags { after } if index != 0 => {
            port.send(Reply::Tags(Box::new(owner.tags(&caller, after)?))).await
        }
        Operation::Failures { branch, prefix, after } if index != 0 => {
            let page = owner.failures(&caller, branch, prefix, after).await?;
            port.send(Reply::Failures(Box::new(page))).await
        }
        Operation::ChangeTag { name, commit, change } if index != 0 => {
            owner.change_tag(&caller, &name, &commit, change)
        }
        Operation::Branches if index != 0 => {
            let mut cursor = owner.refs(&caller)?;
            while let Some(page) = cursor.page()? {
                for branch in page {
                    port.send(Reply::Branch(branch)).await?;
                }
                tokio::task::yield_now().await;
            }
            Ok(())
        }
        Operation::ChangeBranch { branch, change } if index != 0 => {
            let moved = owner.change_branch(&caller, &branch, change).await?;
            port.send(Reply::Moved(moved)).await
        }
        Operation::Ui { branch, .. }
            if index != 0
                && let Some(nodes) = nodes =>
        {
            use std::fmt::Write;
            let mut url = nodes.url() + "&branch=";
            for byte in branch.bytes() {
                write!(url, "%{byte:02X}").unwrap();
            }
            port.send(Reply::Ui(url)).await
        }
        Operation::Maintenance(request) if index != 0 => {
            let mut changes = owner.maintenance(&caller, request).await?;
            while let Some(change) = changes.recv().await {
                port.send(Reply::Change(Box::new(change?))).await?;
            }
            Ok(())
        }
        Operation::Log { branch, start, limit } if index != 0 => {
            let mut history = owner.log(&caller, branch, start, limit)?;
            loop {
                let page = history.page()?;
                if page.is_empty() {
                    return Ok(());
                }
                for entry in page {
                    port.send(Reply::History(Box::new(entry))).await?;
                }
            }
        }
        Operation::Edit(request) if index != 0 => {
            let mut request = *request;
            let named = std::mem::take(&mut request.source);
            let branch = request.branch.as_deref();
            let (git, _) = owner.freeze(&caller, named, &[branch]).await?;
            edit::apply(port, owner, &caller, request.with(|_| git), keys, nodes).await
        }
        Operation::Inspect { branch, query, read } if index != 0 => {
            if let Some(nodes) = nodes {
                let (snapshot, mut assignment) =
                    owner.assign_query(&caller, branch, query, Some(read), None).await?;
                port.send(Reply::Snapshot(Box::new(snapshot))).await?;
                nodes.enable_media(&mut assignment.batches().request.2);
                let budget = Budget::of(&caller, keys, &assignment);
                return nodes.query(port, assignment.batches(), budget).await;
            }
            let (snapshot, result) = owner.inspect(&caller, branch, query, Some(read)).await?;
            port.send(Reply::Snapshot(Box::new(snapshot))).await?;
            let budget = Budget::of(&caller, keys, &result);
            port.rows(result, budget).await
        }
        Operation::Sql { branch, query, pin } if index != 0 => {
            if let Some(nodes) = nodes {
                let (_, mut assignment) = owner.assign_query(&caller, branch, query, None, pin).await?;
                nodes.enable_media(&mut assignment.batches().request.2);
                let budget = Budget::of(&caller, keys, &assignment);
                return nodes.query(port, assignment.batches(), budget).await;
            }
            let result = match pin {
                None => owner.sql(&caller, branch, query).await?,
                Some((None, commit)) => {
                    let read = tl_api::Inspection {
                        commit,
                        live: false,
                        block: None,
                        position: None,
                        trace: false,
                        trace_column: None,
                    };
                    owner.inspect(&caller, branch, query, Some(read)).await?.1
                }
                Some(_) => return Err(invalid("expected a hosted origin")),
            };
            let budget = Budget::of(&caller, keys, &result);
            port.rows(result, budget).await
        }
        op @ (Operation::Schema { .. }
        | Operation::Subscribe(_)
        | Operation::BlobPut(_)
        | Operation::BlobSign(_)
        | Operation::RunContinuous(_)
        | Operation::Telemetry
        | Operation::OnlineServices)
            if index != 0 =>
        {
            boundary::dispatch(port, owner, &caller, op, keys, hosted).await
        }
        op @ (Operation::PlanFingerprint { .. }
        | Operation::PlanFiles { .. }
        | Operation::Editor { .. }
        | Operation::Changes(_)
        | Operation::BranchHeads { .. }
        | Operation::Storage(_)
        | Operation::Service { .. })
            if index != 0 =>
        {
            project::dispatch(port, owner, &caller, op).await
        }
        Operation::Watch(watched) if index != 0 => {
            watch(port, index, owner, caller, watched, keys, hosted).await
        }
        Operation::Tokens(request) if index != 0 => port.send(keys.tokens(&caller.principal, request)?).await,
        Operation::Secrets(request) if index != 0 => match keys.secrets(request)? {
            Reply::Done => Ok(()),
            answer => port.send(answer).await,
        },
        // Both outlive the owner that would do them, so its window or server does.
        Operation::Program(_) | Operation::Remove(_) if index != 0 => Err(invalid(
            "only `tl ui --scan` runs apps, and only it or a server removes projects; here use `tl app run` or `tl store rm`",
        )),
        _ => Err(invalid("reserved control stream")),
    }
}
