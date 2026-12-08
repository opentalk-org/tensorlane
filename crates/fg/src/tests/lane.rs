use super::*;
use crate::root;
use fg_embed::engine::Engine;
use fg_lane::tvar::{TableSeed, TvarBindings};
use fg_store::sql::query_ve_sql;

fn parse(args: &[&str]) -> std::result::Result<ArgMatches, clap::Error> {
    root().try_get_matches_from([&["fg"], args].concat())
}

#[test]
fn parses_check_plan_and_run_commands() {
    let m = parse(&["check", "pipe.lane", "--no-strict", "--fix", "--json"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "check");
    assert_eq!(sub.get_one::<String>("file").unwrap(), "pipe.lane");
    assert!(sub.get_flag("no_strict"));
    assert!(sub.get_flag("fix"));
    assert!(sub.get_flag("json"));
    assert!(parse(&["check", "pipe.lane", "--strict"]).is_err());

    let m = parse(&["fmt", "lane/", "a.tlane", "--check"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "fmt");
    assert!(sub.get_flag("check"));
    let paths: Vec<&str> = sub.get_many::<String>("paths").unwrap().map(String::as_str).collect();
    assert_eq!(paths, vec!["lane/", "a.tlane"]);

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
fn parses_trace_tag_and_mutation_commands() {
    let m = parse(&["table", "trace", "chunks", "--id", "r1", "--project", "p"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "table");
    let (sname, sub) = sub.subcommand().unwrap();
    assert_eq!(sname, "trace");
    assert_eq!(sub.get_one::<String>("table").unwrap(), "chunks");
    assert_eq!(sub.get_one::<String>("id").unwrap(), "r1");

    let m = parse(&["job", "tag", "job-1", "baseline", "--project", "p"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "job");
    let (sname, sub) = sub.subcommand().unwrap();
    assert_eq!(sname, "tag");
    assert_eq!(sub.get_one::<String>("job").unwrap(), "job-1");
    assert_eq!(sub.get_one::<String>("name").unwrap(), "baseline");

    let m = parse(&["table", "append", "items", r#"{"id":"1"}"#, "--project", "p"]).unwrap();
    assert_eq!(m.subcommand_matches("table").unwrap().subcommand_name(), Some("append"));

    let m = parse(&["table", "upsert", "items", "rows.json", "--project", "p"]).unwrap();
    assert_eq!(m.subcommand_matches("table").unwrap().subcommand_name(), Some("upsert"));

    let m =
        parse(&["table", "delete", "items", "--id", "a", "--id", "b", "--where", "x > 5", "--project", "p"])
            .unwrap();
    let sub = m.subcommand_matches("table").unwrap().subcommand_matches("delete").unwrap();
    assert_eq!(collect_strings(sub, "id"), vec!["a", "b"]);
    assert_eq!(sub.get_one::<String>("where").unwrap(), "x > 5");
}

#[test]
fn rejects_invalid_lane_cli_combinations() {
    assert!(parse(&["plan", "pipe.lane", "--store", "s", "--cluster", "c"]).is_err());
    assert!(parse(&["table", "trace", "chunks"]).is_err(), "--id is required for trace");
    assert!(parse(&["check"]).is_err(), "file is required for check");
    assert!(parse(&["job", "tag", "job-1"]).is_err(), "tag name is required");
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

#[test]
fn parses_check_no_invalidate_and_codegen_all() {
    let m =
        parse(&["check", "pipe.tlane", "--no-invalidate", "--project", "p", "--store", "/tmp/s", "--json"])
            .unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "check");
    assert!(sub.get_flag("no_invalidate"));
    assert_eq!(sub.get_one::<String>("project").unwrap(), "p");
    assert_eq!(sub.get_one::<String>("store").unwrap(), "/tmp/s");
    assert!(sub.get_flag("json"));

    let m = parse(&["codegen", "--all"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "codegen");
    assert!(sub.get_flag("all"));
    assert!(sub.get_one::<String>("file").is_none());
    assert!(sub.get_one::<String>("out").is_none());

    assert!(parse(&["codegen"]).is_err(), "file and --out required unless --all");
    assert!(parse(&["codegen", "schema.tlane"]).is_err(), "--out required unless --all");

    let tmp = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(tmp.path().join(".git")).unwrap();
    std::fs::write(
        tmp.path().join("fg.toml"),
        r#"
        [project]
        name = "demo"

        [profiles.prod]
        store = "s3://bucket/fg"
        project = "demo_prod"

        [[codegen]]
        file = "a.tlane"
        out = "gen/a.py"
        style = "dataclass"

        [[codegen]]
        file = "b.tlane"
        out = "gen/b.py"
        style = "typeddict" # comment
        "#,
    )
    .unwrap();
    let manifest = fg_lane::FgManifest::load(tmp.path());
    assert_eq!(manifest.codegen.len(), 2);
    assert_eq!(manifest.codegen[0].file, "a.tlane");
    assert_eq!(manifest.codegen[0].out, "gen/a.py");
    assert_eq!(manifest.codegen[0].style, "dataclass");
    assert_eq!(manifest.codegen[1].file, "b.tlane");
    assert_eq!(manifest.codegen[1].out, "gen/b.py");
    assert_eq!(manifest.codegen[1].style, "typeddict");

    let pm = parse(&["check", "--profile", "prod", "a.tlane"]).unwrap();
    let (_, psub) = pm.subcommand().unwrap();
    assert_eq!(psub.get_one::<String>("profile").map(String::as_str), Some("prod"));
    let prof = resolve_profile(psub, &tmp.path().join("a.tlane")).unwrap().unwrap();
    assert_eq!(prof.store.as_deref(), Some("s3://bucket/fg"));
    assert_eq!(prof.project.as_deref(), Some("demo_prod"));
}

#[test]
fn parses_and_runs_export_and_prod_lockout() {
    let m = parse(&["export", "main.trun", "--out", "/tmp/bundle", "--allow-local"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "export");
    assert_eq!(sub.get_one::<String>("file").unwrap(), "main.trun");
    assert_eq!(sub.get_one::<String>("out").unwrap(), "/tmp/bundle");
    assert!(sub.get_flag("allow_local"));
    assert!(parse(&["export", "main.trun"]).is_err(), "--out is required for export");

    let tmp = tempfile::tempdir().unwrap();
    let proj = tmp.path().join("proj");
    std::fs::create_dir_all(proj.join("sub")).unwrap();
    std::fs::write(
        proj.join("fg.toml"),
        "[sources]\nused_ml = \"github:acme/ml@deadbeef\"\nunused_repo = \"github:acme/unused@cafebabe\"\n",
    )
    .unwrap();
    std::fs::write(proj.join("sub/helper.tlane"), "from python(\"used_ml:ops.py\") import score\n").unwrap();
    let entry = proj.join("main.trun");
    std::fs::write(&entry, "import ./sub/helper\nlet raw $= { id: str }\n").unwrap();

    // Activate fg.local.toml overrides: export without --allow-local and tagged prod runs must both fail.
    let local_toml = proj.join("fg.local.toml");
    std::fs::write(&local_toml, "[sources]\nused_ml = \"/tmp/local-ml\"\n").unwrap();

    let out_blocked = tmp.path().join("out_blocked");
    let err = crate::export::export_project(&entry, &out_blocked, false).unwrap_err();
    assert!(err.to_string().contains("fg.local.toml"), "{err}");

    let prod_opts = LaneRunOpts { tag: Some("v1".into()), scratch: false, ..Default::default() };
    let prod_err = check_prod_lockout(&entry, &prod_opts).unwrap_err();
    assert!(prod_err.to_string().contains("fg.local.toml"), "{prod_err}");

    let scratch_opts = LaneRunOpts { tag: Some("v1".into()), scratch: true, ..Default::default() };
    check_prod_lockout(&entry, &scratch_opts).unwrap();

    let untagged_opts = LaneRunOpts::default();
    check_prod_lockout(&entry, &untagged_opts).unwrap();

    // With --allow-local, export succeeds even when fg.local.toml is present.
    let out_local = tmp.path().join("out_local");
    let (n_files, n_sources) = crate::export::export_project(&entry, &out_local, true).unwrap();
    assert_eq!((n_files, n_sources), (2, 1));

    // Without fg.local.toml, export copies project files and prunes unused [sources], preserving pinned SHAs.
    std::fs::remove_file(&local_toml).unwrap();
    let out_clean = tmp.path().join("out_clean");
    let m = parse(&["export", entry.to_str().unwrap(), "--out", out_clean.to_str().unwrap()]).unwrap();
    let (_, sub) = m.subcommand().unwrap();
    assert_eq!(crate::export::cmd_export(sub).unwrap(), 0);
    assert!(out_clean.join("main.trun").is_file());
    assert!(out_clean.join("sub/helper.tlane").is_file());
    let exported_toml = std::fs::read_to_string(out_clean.join("fg.toml")).unwrap();
    assert!(exported_toml.contains("used_ml = \"github:acme/ml@deadbeef\""), "{exported_toml}");
    assert!(!exported_toml.contains("unused_repo"), "{exported_toml}");

    // Export also copies reached local .py files, preserves [profiles]/[[codegen]], and vendors relative local [sources].
    let tmp2 = tempfile::tempdir().unwrap();
    let shared = tmp2.path().join("shared_lib");
    let app = tmp2.path().join("app");
    std::fs::create_dir_all(&shared).unwrap();
    std::fs::create_dir_all(app.join(".git")).unwrap();
    std::fs::write(shared.join("mod.tlane"), "let shared_tbl $= { id: str }\n").unwrap();
    std::fs::write(app.join("helper.py"), "def clean(s: str) -> str:\n    return s.strip()\n").unwrap();
    std::fs::write(
        app.join("ops.py"),
        "from helper import clean\ndef run_op(x: str) -> str:\n    return clean(x)\n",
    )
    .unwrap();
    std::fs::write(
        app.join("fg.toml"),
        "[sources]\nshared = \"../shared_lib\"\n\n[profiles.dev]\nstore = \"./dev\"\nproject = \"app_dev\"\n\n[[codegen]]\nfile = \"main.tlane\"\nout = \"gen\"\n",
    )
    .unwrap();
    let app_entry = app.join("main.tlane");
    std::fs::write(
        &app_entry,
        "import \"shared:mod.tlane\" as sh\nfrom python(\"./ops.py\") import run_op\nlet out $= {\n  from sh.shared_tbl\n  y $= run_op(out.id)\n}\n",
    )
    .unwrap();
    let out_full = tmp2.path().join("exported");
    let (_, n_src) = crate::export::export_project(&app_entry, &out_full, false).unwrap();
    assert_eq!(n_src, 1);
    assert!(out_full.join("ops.py").is_file(), "ops.py must be copied");
    assert!(out_full.join("helper.py").is_file(), "reached helper.py must be copied");
    assert!(out_full.join("_vendor/shared/mod.tlane").is_file(), "relative local source must be vendored");
    let full_toml = std::fs::read_to_string(out_full.join("fg.toml")).unwrap();
    assert!(full_toml.contains("shared = \"_vendor/shared\""), "{full_toml}");
    assert!(full_toml.contains("[profiles.dev]"), "{full_toml}");
    assert!(full_toml.contains("[[codegen]]"), "{full_toml}");
}

#[test]
fn parses_pin_unpin_and_ve_store_gc() {
    let m = parse(&["pin", "run-42", "--store", "/tmp/ve", "--json"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "pin");
    assert_eq!(sub.get_one::<String>("run_id").unwrap(), "run-42");
    assert_eq!(sub.get_one::<String>("store").unwrap(), "/tmp/ve");
    assert!(sub.get_flag("json"));
    assert!(parse(&["pin"]).is_err(), "run_id is required for pin");

    let m = parse(&["unpin", "run-42", "--project", "p"]).unwrap();
    let (name, sub) = m.subcommand().unwrap();
    assert_eq!(name, "unpin");
    assert_eq!(sub.get_one::<String>("run_id").unwrap(), "run-42");
    assert_eq!(sub.get_one::<String>("project").unwrap(), "p");
    assert!(parse(&["unpin"]).is_err(), "run_id is required for unpin");

    let m =
        parse(&["store", "gc", "--older-than", "7d", "--dry-run", "--budget", "30s", "--max-bytes", "1GB"])
            .unwrap();
    let sub = m.subcommand_matches("store").unwrap().subcommand_matches("gc").unwrap();
    assert_eq!(sub.get_one::<String>("older_than").map(String::as_str), Some("7d"));
    assert!(sub.get_flag("dry_run"));
    assert_eq!(sub.get_one::<String>("budget").map(String::as_str), Some("30s"));
    assert_eq!(sub.get_one::<String>("max_bytes").map(String::as_str), Some("1GB"));
}

#[test]
fn parses_duration_ms_size_bytes_and_gc_budget() {
    assert_eq!(parse_duration_ms("0s").unwrap(), 0);
    assert_eq!(parse_duration_ms("250ms").unwrap(), 250);
    assert_eq!(parse_duration_ms("30s").unwrap(), 30_000);
    assert_eq!(parse_duration_ms("5m").unwrap(), 300_000);
    assert_eq!(parse_duration_ms("24h").unwrap(), 86_400_000);
    assert_eq!(parse_duration_ms("7d").unwrap(), 7 * 86_400_000);
    assert!(parse_duration_ms("-5s").is_err());
    assert!(parse_duration_ms("10w").is_err());
    assert!(parse_duration_ms("abc").is_err());

    assert_eq!(parse_size_bytes("1048576").unwrap(), 1_048_576);
    assert_eq!(parse_size_bytes("64B").unwrap(), 64);
    assert_eq!(parse_size_bytes("64KB").unwrap(), 64 * 1024);
    assert_eq!(parse_size_bytes("512MB").unwrap(), 512 * 1024 * 1024);
    assert_eq!(parse_size_bytes("1GB").unwrap(), 1024 * 1024 * 1024);
    assert_eq!(parse_size_bytes("2gib").unwrap(), 2 * 1024 * 1024 * 1024);
    assert_eq!(parse_size_bytes("1TB").unwrap(), 1024u64.pow(4));
    assert!(parse_size_bytes("").is_err());
    assert!(parse_size_bytes("1PB").is_err());

    let dur_budget = parse_gc_budget(Some("30s"), Some("1GB")).unwrap();
    assert_eq!(
        dur_budget,
        fg_model::edge::GcBudget {
            max_containers: None,
            max_bytes: Some(1024 * 1024 * 1024),
            max_duration_ms: Some(30_000),
        }
    );
    let cnt_budget = parse_gc_budget(Some("250"), Some("512MB")).unwrap();
    assert_eq!(
        cnt_budget,
        fg_model::edge::GcBudget {
            max_containers: Some(250),
            max_bytes: Some(512 * 1024 * 1024),
            max_duration_ms: None,
        }
    );
}

#[test]
fn extracts_version_as_of_and_guards_from_store_targets() {
    assert_eq!(
        extract_version_as_of("SELECT text, mos FROM clips FOR VERSION AS OF 'run-1' WHERE mos > 4"),
        Some("run-1".into())
    );
    assert_eq!(
        extract_version_as_of("select * from clips for  version as of \"run-2\";"),
        Some("run-2".into())
    );
    assert_eq!(extract_version_as_of("SELECT * FROM clips FOR VERSION AS OF run_3"), Some("run_3".into()));
    assert_eq!(extract_version_as_of("SELECT 'FOR VERSION AS OF fake' FROM clips"), None);
    assert_eq!(extract_version_as_of("SELECT * FROM clips WHERE x > 1"), None);

    assert_eq!(resolve_mutable_table_target("items", "append").unwrap(), ("items".into(), None));

    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(
        tmp.path().join("vars.tvar"),
        "mutable_cases = from_store(\"cases\")\nro_cases = from_jsonl(\"./dev.jsonl\")\n",
    )
    .unwrap();
    std::fs::write(
        tmp.path().join("pipe.tlane"),
        "let mutable_cases $= { _id: str, text: str }\nlet ro_cases $= { _id: str, text: str }\nlet derived $= {\n  from mutable_cases\n}\n",
    )
    .unwrap();
    let trun = tmp.path().join("pipe.trun");
    std::fs::write(&trun, "import ./pipe.tlane\nvars ./vars.tvar\n").unwrap();

    let (ok, ptr) =
        resolve_mutable_table_target(&format!("{}::mutable_cases", trun.display()), "append").unwrap();
    assert!(ok.ends_with("mutable_cases"), "{ok}");
    assert_eq!(ptr.as_deref(), Some("cases"));

    let ro_err = resolve_mutable_table_target(&format!("{}::ro_cases", trun.display()), "upsert")
        .unwrap_err()
        .to_string();
    assert!(ro_err.contains("read-only"), "{ro_err}");

    let der_err = resolve_mutable_table_target(&format!("{}::derived", trun.display()), "delete")
        .unwrap_err()
        .to_string();
    assert!(der_err.contains("derived") || der_err.contains("from_store"), "{der_err}");
}

#[test]
fn resolve_mutable_table_target_returns_from_store_pointer_name() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("vars.tvar"), "raw_docs = from_store(\"docs_v1\")\n").unwrap();
    std::fs::write(tmp.path().join("pipe.tlane"), "let raw_docs $= { _id: str, body: str }\n").unwrap();
    let trun = tmp.path().join("pipe.trun");
    std::fs::write(&trun, "import ./pipe.tlane\nvars ./vars.tvar\n").unwrap();

    let spec = format!("{}::raw_docs", trun.display());
    for op in ["append", "upsert", "delete"] {
        let (qualified, ptr) = resolve_mutable_table_target(&spec, op).unwrap();
        assert!(qualified.ends_with("raw_docs"), "{qualified}");
        assert_eq!(ptr.as_deref(), Some("docs_v1"));
    }
    assert_eq!(resolve_mutable_table_target("plain_tbl", "upsert").unwrap(), ("plain_tbl".into(), None));
}

#[test]
fn rewrites_scoped_sql_tables_case_insensitively_and_safely() {
    let tables = std::collections::BTreeMap::from([
        ("clips".to_owned(), "proj.clips".to_owned()),
        ("scores".to_owned(), "proj.scores".to_owned()),
        ("fg".to_owned(), "proj.fg".to_owned()),
    ]);

    assert_eq!(
        rewrite_scoped_tables("select * from   clips  left join\tscores on clips.id = scores.id", &tables),
        "select * from   \"proj.clips\"  left join\t\"proj.scores\" on clips.id = scores.id"
    );
    assert_eq!(
        rewrite_scoped_tables("SELECT 'from clips', \"join scores\" FROM\n  CLIPS", &tables),
        "SELECT 'from clips', \"join scores\" FROM\n  \"proj.clips\""
    );
    assert_eq!(
        rewrite_scoped_tables("SELECT * FROM clips_v2 JOIN my_scores ON clips_v2.id = my_scores.id", &tables),
        "SELECT * FROM clips_v2 JOIN my_scores ON clips_v2.id = my_scores.id"
    );
    assert_eq!(
        rewrite_scoped_tables("SELECT t.from FROM (SELECT * FROM clips) c JOIN fg.tables t ON 1=1", &tables),
        "SELECT t.from FROM (SELECT * FROM \"proj.clips\") c JOIN fg.tables t ON 1=1"
    );
    assert_eq!(
        rewrite_scoped_tables("SELECT * -- from clips\nFROM /* join scores */ clips", &tables),
        "SELECT * -- from clips\nFROM /* join scores */ \"proj.clips\""
    );
}

#[test]
fn store_gc_defaults_to_ve_gc_unless_cluster_or_cache() {
    let gc_sub = |args: &[&str]| {
        let m = parse(args).unwrap();
        let sub = m.subcommand_matches("store").unwrap().subcommand_matches("gc").unwrap();
        (
            is_ve_gc(sub),
            sub.get_one::<String>("older_than").cloned(),
            sub.get_flag("dry_run"),
            sub.get_one::<String>("budget").cloned(),
            sub.get_one::<String>("max_bytes").cloned(),
        )
    };

    assert_eq!(gc_sub(&["store", "gc"]), (true, None, false, None, None));
    assert_eq!(gc_sub(&["store", "gc", "--store", "/tmp/ve"]), (true, None, false, None, None));
    assert_eq!(
        gc_sub(&["store", "gc", "--cluster", "http://127.0.0.1:7700"]),
        (false, None, false, None, None)
    );
    assert_eq!(gc_sub(&["store", "gc", "--cache"]), (false, None, false, None, None));
}

#[tokio::test]
async fn live_scoped_sql_uses_ve_engine_with_fast_count_and_fallback() {
    use arrow_array::Array;
    let tmp = tempfile::tempdir().unwrap();
    let store_dir = tmp.path().join("store");
    std::fs::write(tmp.path().join("vars.tvar"), "clips = from_store(\"cases\")\n").unwrap();
    std::fs::write(tmp.path().join("pipe.tlane"), "let clips $= { _id: str, text: str, score: float }\n")
        .unwrap();
    let trun = tmp.path().join("pipe.trun");
    std::fs::write(&trun, "import ./pipe.tlane\nvars ./vars.tvar\n").unwrap();

    let (_, low) = lane::lower_file_with_vars(&trun, false, &[]).unwrap();
    let ve = Engine::open(store_dir.to_str().unwrap()).await.unwrap();
    assert!(try_ve_tables(&ve, &low).await.is_none(), "empty VE store must fall back");

    let batch = lane::json_to_batch(
        r#"[{"_id":"r1","text":"hi","score":2.0},{"_id":"r2","text":"great","score":4.8}]"#,
    )
    .unwrap();
    let tv = TvarBindings {
        tables: [("cases".into(), TableSeed::Store("cases".into()))].into(),
        ..Default::default()
    };
    ve.append_from_tvar(&tv, "cases", &batch, 100).await.unwrap();

    let vt = try_ve_tables(&ve, &low).await.expect("live VE tables should resolve");
    assert_eq!(vt["clips"].fast_count(), Some(2), "supergroup stats must enable fast_count");

    let cnt_bs = query_ve_sql(&ve.store, &vt, "SELECT COUNT(*) FROM clips").await.unwrap();
    let cnt_arr = cnt_bs[0].column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(cnt_arr.value(0), 2);

    let filt = query_ve_sql(&ve.store, &vt, "SELECT text FROM clips WHERE score > 4.0").await.unwrap();
    let txt = filt[0].column(0).as_any().downcast_ref::<arrow_array::StringArray>().unwrap();
    assert_eq!(txt.len(), 1);
    assert_eq!(txt.value(0), "great");

    // Unregistered table errors cleanly so cmd_scoped_sql falls back to Rpc::Sql.
    assert!(query_ve_sql(&ve.store, &vt, "SELECT * FROM missing_tbl").await.is_err());

    // End-to-end cmd_scoped_sql succeeds directly on the live VE store (no Lance/SQLite catalog needed).
    let m = parse(&[
        "sql",
        trun.to_str().unwrap(),
        "SELECT COUNT(*) FROM clips",
        "--store",
        store_dir.to_str().unwrap(),
    ])
    .unwrap();
    let (_, sub) = m.subcommand().unwrap();
    assert_eq!(cmd_scoped_sql(sub).await.unwrap(), 0);
}
