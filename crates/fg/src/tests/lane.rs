use super::*;
use crate::root;

fn parse(args: &[&str]) -> std::result::Result<ArgMatches, clap::Error> {
    root().try_get_matches_from([&["fg"], args].concat())
}

#[test]
fn parses_check_plan_and_run_commands() {
    let m = parse(&["check", "pipe.lane", "--strict", "--json"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "check");
    assert_eq!(sub.get_one::<String>("file").unwrap(), "pipe.lane");
    assert!(sub.get_flag("strict"));
    assert!(sub.get_flag("json"));

    let m = parse(&["plan", "pipe.lane::nightly", "--project", "p", "--store", "/tmp/s"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "plan");
    assert_eq!(sub.get_one::<String>("spec").unwrap(), "pipe.lane::nightly");
    assert_eq!(sub.get_one::<String>("project").unwrap(), "p");
    assert_eq!(sub.get_one::<String>("store").unwrap(), "/tmp/s");

    let m = parse(&[
        "run",
        "pipe.lane::chunks",
        "--limit",
        "50",
        "--follow",
        "--keep",
        "op_a",
        "--keep",
        "op_b",
        "--refresh",
        "op_c",
        "--tag",
        "v1",
        "--scratch",
        "--replace",
        "raw",
        "--project",
        "p",
    ])
    .unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "run");
    let (path, target) = lane::split_target_spec(sub.get_one::<String>("spec").unwrap());
    assert_eq!(path, Path::new("pipe.lane"));
    let opts = parse_run_opts(sub, target);
    assert_eq!(opts.target.as_deref(), Some("chunks"));
    assert_eq!(opts.limit, Some(50));
    assert!(opts.follow);
    assert_eq!(opts.keep, vec!["op_a", "op_b"]);
    assert_eq!(opts.refresh, vec!["op_c"]);
    assert_eq!(opts.tag.as_deref(), Some("v1"));
    assert!(opts.scratch);
    assert_eq!(opts.replace, vec!["raw"]);
}

#[test]
fn parses_preview_trace_tag_and_mutation_commands() {
    let m = parse(&[
        "preview",
        "pipe.lane::chunks",
        "--limit",
        "5",
        "--id",
        "r1",
        "--id",
        "r2",
        "--cluster",
        "http://c",
    ])
    .unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "preview");
    assert_eq!(*sub.get_one::<usize>("limit").unwrap(), 5);
    assert_eq!(collect_strings(sub, "id"), vec!["r1", "r2"]);

    let m = parse(&["trace", "chunks", "--id", "r1", "--project", "p"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "trace");
    assert_eq!(sub.get_one::<String>("table").unwrap(), "chunks");
    assert_eq!(sub.get_one::<String>("id").unwrap(), "r1");

    let m = parse(&["tag", "job-1", "baseline", "--project", "p"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "tag");
    assert_eq!(sub.get_one::<String>("job").unwrap(), "job-1");
    assert_eq!(sub.get_one::<String>("name").unwrap(), "baseline");

    let m = parse(&["append", "items", r#"{"id":"1"}"#, "--project", "p"]).unwrap();
    assert_eq!(m.subcommand_name(), Some("append"));

    let m = parse(&["upsert", "items", "rows.json", "--project", "p"]).unwrap();
    assert_eq!(m.subcommand_name(), Some("upsert"));

    let m =
        parse(&["delete", "items", "--id", "a", "--id", "b", "--where", "x > 5", "--project", "p"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "delete");
    assert_eq!(collect_strings(sub, "id"), vec!["a", "b"]);
    assert_eq!(sub.get_one::<String>("where").unwrap(), "x > 5");
}

#[test]
fn rejects_invalid_lane_cli_combinations() {
    assert!(parse(&["plan", "pipe.lane", "--store", "s", "--cluster", "c"]).is_err());
    assert!(parse(&["trace", "chunks"]).is_err(), "--id is required for trace");
    assert!(parse(&["check"]).is_err(), "file is required for check");
    assert!(parse(&["tag", "job-1"]).is_err(), "tag name is required");
}

#[test]
fn parses_var_file_on_check_plan_and_run() {
    let m = parse(&["check", "pipe.tlane", "--var-file", "base.tvar", "--var-file", "dev.tvar"]).unwrap();
    let (_, sub) = m.subcommand().unwrap();
    assert_eq!(collect_paths(sub, "var_file"), vec![PathBuf::from("base.tvar"), PathBuf::from("dev.tvar")]);

    let m = parse(&["plan", "pipe.trun", "--var-file", "prod.tvar", "--project", "p"]).unwrap();
    let (_, sub) = m.subcommand().unwrap();
    assert_eq!(collect_paths(sub, "var_file"), vec![PathBuf::from("prod.tvar")]);

    let m = parse(&["run", "pipe.trun", "--var-file", "a.tvar", "--var-file", "b.tvar", "--project", "p"])
        .unwrap();
    let (_, sub) = m.subcommand().unwrap();
    let opts = parse_run_opts(sub, None);
    assert_eq!(opts.var_files, vec![PathBuf::from("a.tvar"), PathBuf::from("b.tvar")]);
}
