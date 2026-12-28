//! Wiring of `tl app run` (`tl-app`) and the open-protocol gateways
//! (`tl-gateway`), keeping `crates/tl`'s dependency set strictly
//! `{tl-server, tl-cli, tl-node, tl-app, tl-gateway}`.

/// The owner's half: any process that owns a store can start gateways on it.
pub(crate) const GATEWAYS: tl_server::StartGateways = |config, project, caller, token, branch| {
    Box::pin(async move {
        let started = tl_gateway::start(config, project, caller, &token, &branch).await?;
        Ok(Box::new(started) as Box<dyn std::any::Any + Send>)
    })
};

pub(crate) fn run_app(
    store: Option<String>,
    branch: Option<String>,
    run: tl_cli::AppCommand,
    json: bool,
) -> tl_cli::BlockResult<u8> {
    let tl_cli::AppCommand::Run { name, host, port, until_stdin_closes } = run else {
        unreachable!("`tl app list` launches nothing")
    };
    let resolved = tl_cli::resolve_app_launch(store, branch, &name)?;
    let (store, checkout) = (resolved.store, resolved.root.clone());
    let launch = tl_app::LocalAppLaunch {
        name: resolved.name,
        root: resolved.root,
        branch: resolved.branch,
        entry: resolved.entry,
        access: resolved.access,
        host,
        port,
        until_stdin_closes,
        gateways: tl_gateway::config_from_env(),
        json,
    };
    tl_cli::block_on(tl_app::run_local_app(launch, |request| tl_cli::attach_app(&store, &checkout, request)))
}
