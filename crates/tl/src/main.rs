//! Assemble the local host and the client without linking a second command parser.
#![forbid(unsafe_code)]
// Hosted dispatch nests deeply inlined async state machines.
#![recursion_limit = "256"]
mod boundary;
use tl_cli::{Command, Invocation};

// Runtimes poll their root future on the calling thread, and the joined node
// runs entirely there. Give it the same stack as the owner runtime workers.
fn main() -> std::process::ExitCode {
    std::thread::Builder::new()
        .name("tl-main".into())
        .stack_size(64 << 20)
        .spawn(run)
        .expect("spawn the main command thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

fn run() -> std::process::ExitCode {
    let invocation = Invocation::parse();
    let json = invocation.json;
    // One embedded node per owned store, for the private host and the
    // multi-project Workbench alike.
    let embedded = tl_server::Embedded {
        launch: |names| {
            let values = tl_server::lookup_secrets(names)?;
            Ok(std::sync::Arc::new(move |job, source, access, stop, events| {
                Box::pin(tl_node::with_secrets(
                    values.clone(),
                    tl_node::launch(job, source, access, stop, events),
                ))
            }))
        },
        build: tl_node::build,
        actor: |activation, source, ticket, ready| {
            Box::pin(async move {
                let values = tl_server::actor_secrets(&activation)?;
                let (job, log) = tl_server::leased_actor(activation)?;
                let stop = log.cancellation();
                tl_node::with_secrets(values, tl_node::start_actor(job, log, stop, source, ticket, ready))
                    .await
            })
        },
        node: |root| {
            let resources = tl_node::local_capacity(root)?;
            let width = resources.threads().min(2);
            Ok((
                (resources, tl_node::usage, tl_node::external_version),
                std::sync::Arc::new(tl_node::query_worker(256 << 20, width)?),
                tl_node::upload,
            ))
        },
        gateways: boundary::GATEWAYS,
    };
    let serve = |root: &std::path::Path, scratch| {
        tl_server::serve_local(root, embedded, tl_cli::payload_profile()?, scratch).map(|()| 0)
    };
    let result = match invocation.command {
        Command::Secret(action) => action.run(invocation.store, json, tl_server::local_secret),
        Command::Server { config, listen } => tl_cli::payload_profile()
            .and_then(|profile| tl_server::start(&config, listen, profile.is_some()))
            .map(|()| 0),
        Command::Node { join_token_file, server, scale, drain } => tl_cli::block_on(async {
            if drain || scale.is_some() {
                return tl_node::control(scale.as_deref()).await.map(|()| 0);
            }
            let login = tl_cli::NodeJoin::read(&join_token_file, server.as_deref())?;
            tl_node::serve(|| login.connect()).await.map(|()| 0)
        }),
        Command::Host { root } => serve(&root, None),
        Command::Ui { host, port, scan: Some(dir), visitors, .. } => {
            tl_cli::discover(&dir, invocation.store, invocation.branch).and_then(|(found, truncated)| {
                if truncated {
                    eprintln!(
                        "Scan stopped at its depth, directory or project limit; scan a narrower directory."
                    );
                }
                let projects = found
                    .into_iter()
                    .map(|p| tl_server::LocalProject {
                        name: p.name,
                        root: p.root,
                        store: p.store,
                        branch: p.branch,
                    })
                    .collect();
                let profile = tl_cli::payload_profile()?;
                // A store another `tl` process owns is reached through the
                // same client `tl` commands use; see `attach_workbench`.
                let attach: tl_server::Attach = |store, checkout, branch, visitors| {
                    Box::pin(
                        async move { tl_cli::attach_workbench(&store, &checkout, branch, visitors).await },
                    )
                };
                let release: tl_server::Release = |store, checkout| {
                    Box::pin(async move { tl_cli::Session::release_owner(&store, &checkout).await })
                };
                let listen = (host, port).into();
                let announce = |url: &str| tl_cli::announce(url, Some(&dir));
                tl_server::serve_workbench(
                    projects,
                    listen,
                    embedded,
                    attach,
                    release,
                    profile,
                    visitors.into(),
                    json,
                    announce,
                )
                .map(|()| 0)
            })
        }
        Command::Store(command) => {
            let removal = tl_cli::Removal {
                // Consumers are looked for among the projects beside this one.
                preview: |store, checkout, name| {
                    let scan = checkout.parent().map(tl_cli::neighbours).transpose()?;
                    tl_server::preview_checkout_removal(store, checkout, name, scan.unwrap_or_default())
                },
                remove: tl_server::remove_store,
            };
            tl_cli::run_store_command(command, invocation.store, invocation.branch, json, removal)
        }
        Command::App(tl_cli::AppArgs { action: run @ tl_cli::AppCommand::Run { .. } }) => {
            boundary::run_app(invocation.store, invocation.branch, run, json)
        }
        Command::Scratch { .. } => invocation
            .scratch()
            .and_then(|copy| serve(&copy.checkout.path().join(".tensorlane"), Some(copy.inputs))),
        _ => invocation.execute(tl_node::upload_edit, tl_node::copy_pack),
    };
    tl_cli::exit(result, json)
}
