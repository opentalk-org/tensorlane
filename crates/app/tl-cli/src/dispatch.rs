//! From a parsed command line to the code that carries it out, and to an exit code.
use std::{io::Write, process::ExitCode, sync::Arc, time::Duration};

use serde_json::json;
use tl_api::{BranchChange, Gc, TagChange};
use tl_core::{Error, Result, runtime};

use crate::{
    LocalHost,
    args::{AppCommand, Command, Hidden, Invocation},
    auth::{self, Action, Auth},
    commands::{self, Store},
    output::Format,
    place::{self, Again},
    screen,
    settings::selected,
    tools,
};

/// How long work on other threads may take to end after a command.
const LAST: Duration = Duration::from_secs(5);

impl Invocation {
    /// Carry out the command. `host` opens local stores and runs services, for commands that need them.
    pub fn execute(self, host: Arc<dyn LocalHost>) -> Result<u8> {
        let mut runtime_of = tokio::runtime::Builder::new_multi_thread();
        let runtime = runtime_of.enable_all().build().map_err(runtime)?;
        let done = runtime.block_on(self.dispatch(host));
        // Nobody needs what other threads still do, such as building an environment for a unit that was stopped.
        runtime.shutdown_timeout(LAST);
        done
    }

    /// Commands without a project, or with one of this machine.
    async fn dispatch(self, host: Arc<dyn LocalHost>) -> Result<u8> {
        let Self { command, json, locked, store, branch } = self;
        match command {
            Command::Init { .. } | Command::Check { .. } | Command::Fmt { .. } | Command::Lsp => {
                crate::source::blocking(move || tools::run(command, json, locked)).await
            }
            Command::Auth(Auth { name, action: Action::Login(args) }) => {
                auth::login(name.as_deref(), args, json).await
            }
            Command::Auth(Auth { name, action: Action::Logout }) => auth::logout(name.as_deref(), json),
            Command::Auth(Auth { name, action: Action::Token(token) }) => {
                let store = match (store, name) {
                    (None, Some(alias)) => Some(auth::project_of(&alias)?),
                    (store, _) => store,
                };
                let command = Command::Token(token);
                Box::pin(Self { command, json, locked, store, branch }.on_project(host)).await
            }
            Command::Ui { action: Some(action), .. } => screen::run(action, branch.as_deref(), json).await,
            Command::Ui { action: None, host: address, port, scan, view, visitors } => {
                let listen = (address, port).into();
                let view = view.as_deref();
                commands::workbench(&host, (store, branch), listen, scan, view, visitors.into(), json).await
            }
            Command::Server { config, listen } => commands::server(&host, config, listen, json).await,
            Command::Node { join_token_file, server, scale: None, drain: false } => {
                commands::join(&host, &join_token_file, server.as_deref(), json).await
            }
            Command::Node { scale, drain, .. } => commands::tune(&host, scale, drain, json).await,
            Command::Doctor { write_test } => {
                commands::doctor(&host, (store, branch), write_test, json).await
            }
            Command::Api => commands::api(&selected(store, branch)?, &host).await,
            Command::App(AppCommand::List) => commands::app::list(&selected(store, branch)?, json),
            Command::App(AppCommand::Run { name, host: address, port, until_stdin_closes, gateways }) => {
                let gateways = commands::app::gateways(gateways)?;
                let listen = commands::app::Listen { host: address, port, until_stdin_closes, gateways };
                commands::app::run(&selected(store, branch)?, &host, name, listen, json).await
            }
            Command::Store(Store::Rm { yes, force }) => {
                commands::remove(&host, &selected(store, branch)?, yes, force, json).await
            }
            Command::Hidden(Hidden::Scratch { target, from }) => {
                commands::scratch(&host, &selected(store, branch)?, target, from).await
            }
            Command::Hidden(Hidden::Actor { name }) => {
                commands::actor(&host, &selected(store, branch)?, name, locked).await
            }
            Command::Run { flags, .. } if commands::hands_over(&selected(store.clone(), None)?, &flags) => {
                commands::hand_over(json).await
            }
            // The store of the source is all that this needs, wherever it runs.
            Command::Push { source: Some(source), to, slice } if source.contains(':') => {
                commands::push_from(&host, &source, branch, &to, slice.as_deref(), json).await
            }
            command => Self { command, json, locked, store, branch }.on_project(host).await,
        }
    }

    /// Commands that mean the same for a local project and one on a server.
    async fn on_project(self, host: Arc<dyn LocalHost>) -> Result<u8> {
        let Self { command, json, locked, store, branch: named } = self;
        let selected = selected(store, named.clone())?;
        let place = place::open(&selected, &host).await?;
        let (place, branch) = (place.as_ref(), selected.branch());
        match command {
            Command::Plan(args) => commands::plan(place, &selected, args, locked, json).await,
            Command::Run { selection, flags } => {
                commands::run(place, &selected, selection, flags, locked, json).await
            }
            Command::Retry { run_id: run, only_errors, workers, filter } => {
                commands::retry(place, Again { run, only_errors, filter, workers }, json).await
            }
            Command::Status { run_id, watch, detail } => {
                commands::status(place, run_id.as_deref(), watch, detail, json).await
            }
            Command::Wait { run_id, timeout } => {
                commands::wait(place, run_id.as_deref(), timeout, json).await
            }
            Command::Cancel { run_id } => commands::cancel(place, &run_id, json).await,
            // Clap pairs NAME with --fast-forward and keeps both apart from -d.
            Command::Branch { delete, name, fast_forward } => {
                let change = fast_forward.map_or(BranchChange::Delete, BranchChange::FastForward);
                commands::branch(place, delete.or(name).map(|name| (name, change)), json).await
            }
            Command::Reset { reference } => commands::reset(place, branch, reference, json).await,
            Command::Diff { range } => commands::diff(place, &range, json).await,
            Command::Tag { name, run, delete } => {
                commands::tag(place, name, run.as_deref(), delete, json).await
            }
            Command::Fetch(from) => commands::fetch(place, &from, json).await,
            Command::Pull { from, slice } => commands::pull(place, &from, slice.as_deref(), json).await,
            Command::Push { source, to, slice } => {
                let source = source.unwrap_or(branch);
                let (named, slice) = (named.as_deref(), slice.as_deref());
                commands::push(place, &selected.location, &source, named, &to, slice, json).await
            }
            Command::Share(args) => commands::share(place, args, branch, json).await,
            Command::RevokeShare { id } => commands::revoke(place, &id, json).await,
            Command::Gc { dry_run, drop, mode, config } => {
                let gc = Gc { dry_run, drop, mode, branch, ..Gc::default() };
                commands::gc(place, gc, &config, json).await
            }
            Command::MigrateRefs(args) | Command::Store(Store::MigrateRefs(args)) => {
                commands::migrate(place, &args.to, json).await
            }
            Command::Pin { target, id, reference } => {
                commands::pin(place, &target, id.as_deref(), reference.as_deref(), json).await
            }
            Command::Unpin { id } => commands::unpin(place, &id, json).await,
            Command::Token(token) => token.run(place, &selected, json).await,
            Command::Secret(secret) => commands::secret(place, secret.request()?, json).await,
            Command::Log { limit } => commands::log(place, limit, json).await,
            Command::Sql { statement, params, format } => {
                let format = if json { Format::Json } else { format };
                commands::sql(place, statement, params.as_deref(), format).await
            }
            Command::Edit { table, action } => commands::edit(place, &table, action, json).await,
            Command::Schema(args) => commands::schema(place, args.commit, json).await,
            Command::Watch(args) => commands::watch(place, args, json).await,
            Command::Hidden(Hidden::Editor) => commands::editor(place, &selected).await,
            Command::Hidden(Hidden::Tag { name, commit, run }) => {
                commands::change_tag(place, &name, &commit, TagChange::Create { run }, json).await
            }
            Command::Hidden(Hidden::Untag { name, commit, version }) => {
                commands::change_tag(place, &name, &commit, TagChange::Remove { version }, json).await
            }
            _ => Err(runtime("the command needs no project")),
        }
    }
}

pub(crate) fn diagnostic(error: &Error) -> serde_json::Value {
    json!({ "error": error.to_string(), "code": error.code() })
}

/// Report an error, on standard output for a program that asked for JSON, and turn a result into an exit code.
pub fn exit(result: Result<u8>, json: bool) -> ExitCode {
    match result {
        Ok(code) => code.into(),
        Err(error) => {
            // Nobody is left to tell when this fails too.
            let _ = match json {
                true => writeln!(std::io::stdout().lock(), "{}", diagnostic(&error)),
                false => writeln!(std::io::stderr().lock(), "error: {error}"),
            };
            ExitCode::FAILURE
        }
    }
}
