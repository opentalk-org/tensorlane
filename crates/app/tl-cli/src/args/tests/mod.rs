use std::{num::NonZeroU64, path::Path, time::Duration};

use clap::{CommandFactory, Parser};
use tl_api::Visitors;

use super::*;

fn parse(line: &str) -> Result<Invocation, clap::Error> {
    Invocation::try_parse_from(line.split(' '))
}

fn command(line: &str) -> Command {
    parse(line).unwrap_or_else(|error| panic!("{line}: {error}")).command
}

#[test]
fn the_definition_has_no_conflicts() {
    Invocation::command().debug_assert();
}

#[test]
fn every_documented_command_parses() {
    for line in [
        "tl init dir",
        "tl init --template minimal",
        "tl check --codegen --update-lock --deny-warnings --allow a,b",
        "tl fmt --check a.tlane",
        "tl lsp",
        "tl plan quick",
        "tl plan pipeline.tlane a b",
        "tl --json --locked run example.tlane:answer",
        "tl run a.tlane:t --plan h --from exp --cache KEEP -m why --detach",
        "tl status -w --workers",
        "tl observe r-1 --errors --group-by op --json",
        "tl wait --timeout 20s",
        "tl cancel r-1",
        "tl retry --only-errors --workers 2 --filter x",
        "tl log -n 5",
        "tl diff main..experiment",
        "tl code",
        "tl code main q.tlane --json",
        "tl code exp/v1 --store bucket:company --out recovered",
        "tl code --branch exp/v1 --out recovered",
        "tl reset c --branch dev",
        "tl branch",
        "tl branch main --fast-forward dev",
        "tl branch -d dev",
        "tl tag",
        "tl tag v1 --run r-1",
        "tl tag -d v1",
        "tl fetch default:demo exp/hosted",
        "tl pull default:demo exp/hosted --slice SELECT",
        "tl push default:demo/exp/hosted --to default:demo --branch staging",
        "tl push exp/v1 --to bucket:company --slice SELECT",
        "tl push bucket:personal/exp/v1 --to bucket:company",
        "tl push exp/v1 --to bucket:company train.tlane:metrics train.tlane:evals",
        "tl push --to bucket:company train.tlane",
        "tl share a.tlane:t --ref main --where x --columns a,b",
        "tl share revoke s-1",
        "tl revoke-share s-1",
        "tl pin a.tlane:t --ref main",
        "tl pin ls --json",
        "tl pin rm p-1",
        "tl unpin p-1",
        "tl gc --dry-run",
        "tl gc --dry-run --mode compact",
        "tl gc --config get",
        "tl gc --config set {}",
        "tl store rm --yes demo --force",
        "tl store migrate-refs --to postgres",
        "tl migrate-refs --to object",
        "tl server --config server.toml --listen 127.0.0.1:0",
        "tl server --root dir",
        "tl project ls",
        "tl --json project ls c",
        "tl project create c:audio --bucket alpha",
        "tl node --join-token-file - --server https://host",
        "tl worker --scale ops=2",
        "tl node --drain",
        "tl auth --name cluster login http://127.0.0.1:7750 --token-file t --ca c",
        "tl auth logout",
        "tl auth --name cluster token create --role node",
        "tl token create ci --allow read=file.tlane:table",
        "tl token ls",
        "tl token revoke ci",
        "tl secret set NAME",
        "tl secret ls",
        "tl secret rm NAME",
        "tl doctor --store cluster:audio",
        "tl doctor --write-test --json",
        "tl ui --port 0",
        "tl ui --scan work --port 0",
        "tl ui tabs",
        "tl ui state --full",
        "tl ui show pipeline.tlane:samples --where x --sort score --desc",
        "tl ui link anna",
        "tl app list",
        "tl app run rater --sql 127.0.0.1:0 --metrics [::1]:0 --otlp http://127.0.0.1:4318",
        "tl api",
        "tl edit a.tlane:t upsert",
        "tl sql SELECT --params [1] --format csv",
    ] {
        command(line);
    }
}

#[test]
fn contradictions_are_refused() {
    for line in [
        "tl",
        "tl run a.tlane:t --try 5 --from exp",
        "tl run a.tlane:t --try 5 --plan h",
        "tl run a.tlane:t --try 0",
        "tl run a.tlane:t --continuous --detach",
        "tl run a.tlane:t --continuous --from main",
        "tl branch dev",
        "tl branch -d dev --fast-forward main",
        "tl tag v1 -d v1",
        "tl tag --run r-1",
        "tl gc --dry-run --config get",
        "tl gc --mode auto --config get",
        "tl gc --mode auto --drop a.tlane:t",
        "tl gc --mode some",
        "tl init --template other",
        "tl migrate-refs --to sqlite",
        "tl node --scale 2 --drain",
        "tl sql SELECT --format xml",
        "tl edit a.tlane:t replace",
        "tl wait --timeout 20",
        "tl app run rater --sql 5432",
        "tl push",
        "tl code main q.tlane --out recovered",
    ] {
        assert!(parse(line).is_err(), "{line}");
    }
    let Command::Run { flags, .. } = command("tl run a.tlane:t --try 5") else { panic!("expected Run") };
    assert_eq!(flags.try_rows, NonZeroU64::new(5));
}

#[test]
fn a_collection_is_manual_unless_told_otherwise() {
    for (line, expected) in [
        ("tl gc", CollectionMode::Manual),
        ("tl gc --mode manual", CollectionMode::Manual),
        ("tl gc --mode auto", CollectionMode::Auto),
        ("tl gc --mode compact", CollectionMode::Compact),
        ("tl gc --mode full", CollectionMode::Full),
    ] {
        let Command::Gc { mode, .. } = command(line) else { panic!("{line}") };
        assert_eq!(mode, expected, "{line}");
    }
}

#[test]
fn a_push_may_take_a_slice() {
    let Command::Push { slice, .. } = command("tl push --to bucket:a --slice SELECT") else { panic!() };
    assert_eq!(slice.as_deref(), Some("SELECT"));
    let Command::Push { slice, .. } = command("tl push --to bucket:a") else { panic!() };
    assert_eq!(slice, None);
}

#[test]
fn a_push_may_name_tables() {
    let Command::Push { source, targets, .. } = command("tl push exp/v1 --to bucket:a q.tlane:a q.tlane")
    else {
        panic!()
    };
    assert_eq!(source.as_deref(), Some("exp/v1"));
    assert_eq!(targets, ["q.tlane:a", "q.tlane"]);
    assert!(parse("tl push exp/v1 --to bucket:a q.tlane:a --slice SELECT").is_err());
}

#[test]
fn parses_schema_command() {
    let inv = Invocation::try_parse_from(["tl", "schema", "--branch", "exp", "--commit", "c123", "--json"])
        .unwrap();
    assert_eq!(inv.branch.as_deref(), Some("exp"));
    assert!(inv.json);
    let Command::Schema(args) = inv.command else { panic!("expected Schema") };
    assert_eq!(args.commit.as_deref(), Some("c123"));

    let default_inv = Invocation::try_parse_from(["tl", "schema"]).unwrap();
    let Command::Schema(args) = default_inv.command else { panic!("expected Schema") };
    assert_eq!(args.commit, None);
}

#[test]
fn parses_watch_command() {
    let inv = Invocation::try_parse_from([
        "tl",
        "watch",
        "triage.tlane:alerts",
        "--since",
        "commit_0",
        "--format",
        "arrow",
    ])
    .unwrap();
    let Command::Watch(args) = inv.command else { panic!("expected Watch") };
    assert_eq!(args.target, "triage.tlane:alerts");
    assert_eq!(args.since.as_deref(), Some("commit_0"));
    assert_eq!(args.format, WatchFormat::Arrow);

    let default_inv = Invocation::try_parse_from(["tl", "watch", "a.tlane:t"]).unwrap();
    let Command::Watch(args) = default_inv.command else { panic!("expected Watch") };
    assert_eq!(args.format, WatchFormat::Ndjson);
    assert_eq!(args.since, None);

    assert!(Invocation::try_parse_from(["tl", "watch", "a.tlane:t", "--format", "csv"]).is_err());
}

#[test]
fn parses_run_continuous_and_debounce() {
    let inv =
        Invocation::try_parse_from(["tl", "run", "flow.tlane:out", "--continuous", "--debounce", "500"])
            .unwrap();
    let Command::Run { selection, flags } = inv.command else { panic!("expected Run") };
    assert_eq!(selection.target, "flow.tlane:out");
    assert!(flags.continuous);
    assert_eq!(flags.debounce, Duration::from_millis(500));

    let inv_dur =
        Invocation::try_parse_from(["tl", "run", "flow.tlane", "--continuous", "--debounce", "2s"]).unwrap();
    let Command::Run { flags, .. } = inv_dur.command else { panic!("expected Run") };
    assert!(flags.continuous);
    assert_eq!(flags.debounce, Duration::from_secs(2));

    // --debounce requires --continuous, and --continuous conflicts with --try / --detach
    assert!(Invocation::try_parse_from(["tl", "run", "flow.tlane", "--debounce", "500"]).is_err());
    assert!(Invocation::try_parse_from(["tl", "run", "flow.tlane", "--continuous", "--try", "10"]).is_err());
    assert!(
        Invocation::try_parse_from(["tl", "run", "flow.tlane", "--continuous", "--debounce", "0"]).is_err()
    );
}

#[test]
fn parses_app_list_and_run() {
    let list = Invocation::try_parse_from(["tl", "app", "list", "--json"]).unwrap();
    assert!(list.json);
    assert!(matches!(list.command, Command::App(AppCommand::List)));

    let run = Invocation::try_parse_from(["tl", "app", "run", "mos_rater", "--port", "8080"]).unwrap();
    let Command::App(AppCommand::Run { name, host, port, .. }) = run.command else {
        panic!("expected App::Run")
    };
    assert_eq!(name, "mos_rater");
    assert_eq!(port, Some(8080));
    assert!(host.is_loopback(), "other machines are admitted only when asked");

    let open = Invocation::try_parse_from(["tl", "app", "run", "mos_rater", "--host", "0.0.0.0"]).unwrap();
    let Command::App(AppCommand::Run { host, .. }) = open.command else { panic!("expected App::Run") };
    assert!(host.is_unspecified());
}

#[test]
fn programs_find_their_commands_and_people_do_not() {
    use clap::CommandFactory;
    let hidden = |args: &[&str]| {
        let parsed = Invocation::try_parse_from(["tl"].iter().chain(args));
        match parsed.unwrap_or_else(|error| panic!("{error}")).command {
            Command::Hidden(hidden) => hidden,
            _ => panic!("expected a hidden command"),
        }
    };
    assert!(matches!(hidden(&["--store", "s", "--branch", "b", "__editor"]), Hidden::Editor));
    assert!(matches!(hidden(&["--json", "__tag", "--", "-v", "c", "r"]), Hidden::Tag { name, commit, run }
        if (name.as_str(), commit.as_str(), run.as_str()) == ("-v", "c", "r")));
    assert!(matches!(hidden(&["--json", "__untag", "--", "v", "c", "7"]), Hidden::Untag { version, .. }
        if version == "7"));
    let scratch = ["--store", "s", "__scratch", "--branch", "b", "--from", "c", "--", "a.tlane:b"];
    assert!(matches!(hidden(&scratch), Hidden::Scratch { target, from: Some(from) }
        if target == "a.tlane:b" && from == "c"));
    assert!(matches!(hidden(&["__actor", "a.tlane:echo", "--json"]), Hidden::Actor { name }
        if name == "a.tlane:echo"));
    assert!(!Invocation::command().render_long_help().to_string().contains("__"));
}

#[test]
fn parses_ui_view_flag() {
    let inv =
        Invocation::try_parse_from(["tl", "ui", "--view", "views/eval.html", "--port", "7750"]).unwrap();
    let Command::Ui { port, scan, view, visitors, .. } = inv.command else { panic!("expected Ui") };
    assert_eq!(port, 7750);
    assert!(Visitors::from(visitors).access().unwrap() == tl_api::Access::everything());
    assert_eq!(scan, None);
    assert_eq!(view.as_deref(), Some(Path::new("views/eval.html")));

    assert!(Invocation::try_parse_from(["tl", "ui", "--view", "views/eval.html", "--scan", "."]).is_err());
}
