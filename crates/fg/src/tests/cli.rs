use super::*;
use crate::commands;
use clap::{Arg, ArgMatches, Command, FromArgMatches};
use fg_model::record::JobState;
use fg_model::rpc::{Reply, TABLE};

fn parse(args: &[&str]) -> std::result::Result<ArgMatches, clap::Error> {
    commands(Command::new("fg")).try_get_matches_from([&["fg"], args].concat())
}

fn cmd(args: &[&str]) -> Cmd {
    Cmd::from_arg_matches(&parse(args).unwrap_or_else(|e| panic!("{args:?}: {e}"))).unwrap()
}

/// Every leaf command, as its words, with a value for each required positional.
fn leaves(c: &Command, path: Vec<String>, out: &mut Vec<Vec<String>>) {
    if c.get_subcommands().next().is_none() {
        let values = c.get_positionals().filter(|a| a.is_required_set());
        let value = |a: &Arg| if a.get_id() == "count" { "2" } else { "job-1" }.to_owned();
        out.push(path.into_iter().chain(values.map(value)).collect());
        return;
    }
    for sub in c.get_subcommands() {
        leaves(sub, [path.clone(), vec![sub.get_name().to_owned()]].concat(), out);
    }
}

/// Help with `[env: FG_X=value]` shown as `[env: FG_X=]`, whatever the environment.
fn no_env_values(help: &str) -> String {
    let mut parts = help.split("[env: ");
    let first = parts.next().unwrap_or_default().to_owned();
    parts.fold(first, |out, part| match part.split_once('=') {
        Some((name, rest)) => format!("{out}[env: {name}={}", &rest[rest.find(']').unwrap_or(0)..]),
        None => format!("{out}[env: {part}"),
    })
}

#[test]
fn every_command_parses_to_one_rpc_and_stubs_follow_the_table() {
    let pyi = include_str!("../../../../python/fieldgraph/_native.pyi");
    for info in TABLE {
        if let Some(py) = info.py.filter(|p| *p != "open") {
            assert!(pyi.contains(&format!("def {py}(")), "_native stub for {py}");
        }
    }
    let mut all = vec![];
    leaves(&commands(Command::new("fg")), vec![], &mut all);
    all.retain(|argv| argv.as_slice() != ["table"]);
    assert_eq!(all.len(), 20, "{all:?}");
    for argv in all {
        let argv: Vec<&str> = argv.iter().map(String::as_str).collect();
        let rpc = cmd(&argv).rpc().unwrap_or_else(|e| panic!("{argv:?}: {e}"));
        let name = format!("{rpc:?}");
        let variant = name.split([' ', '(', '{']).next().unwrap();
        assert!(TABLE.iter().any(|i| i.variant == variant), "{argv:?} sends {variant}, not in TABLE");
    }
}

#[test]
fn cli_help_and_errors_are_golden() {
    assert!(parse(&["nope"]).is_err(), "unknown commands are refused");
    for rpc_only in ["logs", "progress"] {
        assert!(parse(&[rpc_only, "job-1"]).is_err(), "{rpc_only} is a client call, not in cli.md");
    }
    assert!(
        parse(&["job", "wait", "job-1", "--store", "s", "--cluster", "c"]).is_err(),
        "--store and --cluster conflict"
    );
    assert!(parse(&["worker", "scale", "w", "x"]).is_err(), "COUNT is a number");
    assert!(parse(&["token"]).is_err(), "a bare group is an error, not its help");
    // Each screen of `cli_help.txt`, made by the builder CLI before `Cmd`, byte for byte.
    for screen in include_str!("cli_help.txt").split("== fg ").skip(1) {
        let (path, want) = screen.split_once('\n').unwrap();
        let argv = ["fg"].into_iter().chain(path.split_whitespace()).chain(["--help"]);
        let got = crate::root().try_get_matches_from(argv).unwrap_err().render().to_string();
        assert_eq!(no_env_values(&got), want, "fg {path} --help");
    }
    let help = commands(Command::new("fg")).render_long_help().to_string();
    for top in ["sql", "status", "table", "job", "cluster", "worker", "store", "secret", "token", "project"] {
        assert!(help.contains(top), "{top} in help");
    }
    let mut fg = commands(Command::new("fg"));
    let wait =
        fg.find_subcommand_mut("job").unwrap().find_subcommand_mut("wait").unwrap().render_help().to_string();
    assert!(wait.contains("<job>") && wait.contains("--timeout <timeout>"), "{wait}");
    let rpc = cmd(&["job", "wait", "job-3", "--timeout", "1.5"]).rpc().unwrap();
    assert_eq!(rpc, Rpc::Wait { job: "job-3".parse().unwrap(), timeout_ms: Some(1500) });
    let (out, code) = print(&rpc, &Reply::State(JobState::Partial));
    assert_eq!((out.as_str(), code), (r#"{"job":"job-3","status":"partial","error":null}"#, 3));
    let (out, _) = print(
        &Rpc::Status { job: "job-3".parse().unwrap() },
        &Reply::Status { state: JobState::Failed, error: Some("a \"b\"\n".into()) },
    );
    assert_eq!(out, r#"{"status":"failed","error":"a \"b\"\n"}"#);
}

#[test]
fn sql_rows_print_as_table_csv_or_json() {
    use arrow_array::{ArrayRef, Int64Array, StringArray};
    let x: ArrayRef = std::sync::Arc::new(Int64Array::from(vec![Some(1), None]));
    let s: ArrayRef = std::sync::Arc::new(StringArray::from(vec![Some("a,\"b\""), Some("c")]));
    let batch = fg_embed::RecordBatch::try_from_iter([("x", x), ("name", s)]).unwrap();
    let out = |f: Option<&str>| rows(Format::from_env(f).unwrap(), std::slice::from_ref(&batch)).unwrap();
    assert_eq!(out(None), "x     name\n1     a,\"b\"\nNULL  c");
    assert_eq!(out(Some("csv")), "x,name\n1,\"a,\"\"b\"\"\"\n,c");
    assert_eq!(out(Some("json")), "{\"x\":1,\"name\":\"a,\\\"b\\\"\"}\n{\"x\":null,\"name\":\"c\"}");
    assert_eq!(rows(Format::Table, &[]).unwrap(), "", "no batches, no output");
    let bad = Format::from_env(Some("xml")).unwrap_err().to_string();
    assert!(bad.contains("FG_SQL_FORMAT") && bad.contains("table, csv or json"), "{bad}");
}

#[test]
fn parses_store_gc_ve_flags() {
    let parsed =
        cmd(&["store", "gc", "--older-than", "7d", "--dry-run", "--budget", "30s", "--max-bytes", "1GB"]);
    assert_eq!(
        parsed,
        Cmd::Store(Store::Gc {
            target: None,
            cache: false,
            older_than: Some("7d".into()),
            dry_run: true,
            budget: Some("30s".into()),
            max_bytes: Some("1GB".into()),
        })
    );

    let count_budget = cmd(&["store", "gc", "--budget", "500", "--max-bytes", "512MB"]);
    assert_eq!(
        count_budget,
        Cmd::Store(Store::Gc {
            target: None,
            cache: false,
            older_than: None,
            dry_run: false,
            budget: Some("500".into()),
            max_bytes: Some("512MB".into()),
        })
    );
}
