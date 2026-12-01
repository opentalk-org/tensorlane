use super::*;

fn parse(args: &[&str]) -> std::result::Result<ArgMatches, clap::Error> {
    commands(Command::new("fg")).try_get_matches_from([&["fg"], args].concat())
}

#[test]
fn rpc_table_generates_commands_and_stubs() {
    let pyi = include_str!("../../../../python/fieldgraph/_native.pyi");
    for info in TABLE {
        if let Some(py) = info.py.filter(|p| *p != "open") {
            assert!(pyi.contains(&format!("def {py}(")), "_native stub for {py}");
        }
        let Some(cli) = info.cli else { continue };
        let args = ARGS.iter().find(|a| a.0 == info.variant).expect(info.variant).1;
        let mut argv: Vec<&str> = cli.split(' ').collect();
        for a in args {
            match a {
                A::Pos("job") => argv.push("job-1"),
                A::Pos("count") => argv.push("2"),
                A::Pos(_) => argv.push("x"),
                _ => {}
            }
        }
        let m = parse(&argv).unwrap_or_else(|e| panic!("{cli}: {e}"));
        let (variant, leaf) = variant(&m).expect(cli);
        assert_eq!(variant, info.variant);
        rpc(variant, leaf).unwrap_or_else(|e| panic!("{cli}: {e}"));
    }
}

#[test]
fn cli_help_and_errors_are_golden() {
    assert!(parse(&["nope"]).is_err(), "unknown commands are refused");
    for rpc_only in ["logs", "pin", "progress"] {
        assert!(parse(&[rpc_only, "job-1"]).is_err(), "{rpc_only} is a client call, not in cli.md");
    }
    assert!(
        parse(&["wait", "job-1", "--store", "s", "--cluster", "c"]).is_err(),
        "--store and --cluster conflict"
    );
    let m = parse(&["worker", "scale", "w", "x"]).unwrap();
    assert!(rpc("WorkerScale", variant(&m).unwrap().1).is_err(), "COUNT is a number");
    let help = commands(Command::new("fg")).render_long_help().to_string();
    for top in ["wait", "sql", "cancel", "retry", "doctor", "cache", "worker", "cluster", "token", "store"] {
        assert!(help.contains(top), "{top} in help");
    }
    let m = parse(&["wait", "job-3", "--timeout", "1.5"]).unwrap();
    let rpc = rpc("Wait", variant(&m).unwrap().1).unwrap();
    assert_eq!(rpc, Rpc::Wait { job: "job-3".parse().unwrap(), timeout_ms: Some(1500) });
    let (out, code) = print(&rpc, &Reply::State(JobState::Partial));
    assert_eq!((out.as_str(), code), (r#"{"job":"job-3","status":"partial","error":null}"#, 3));
}
