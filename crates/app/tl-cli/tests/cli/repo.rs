//! Repository tools, settings and services, which need no engine.
use crate::tl::{Desk, exists};

#[test]
fn a_project_is_made_checked_and_formatted_without_a_store() {
    let desk = Desk::empty();
    let made = desk.tl("--json init demo").json();
    assert!(made["project"].as_str().unwrap().ends_with("work/demo"));
    assert!(exists(&desk.root().join("demo/tl.toml")));

    let desk = Desk::new();
    assert_eq!(desk.tl("--json --locked check").json()["ok"], true);
    assert_eq!(desk.tl("check").ok(), "Check passed\n");
    assert!(desk.tl("--locked check --update-lock").failed().contains("conflicts"));
    assert!(desk.tl("check --allow nonsense").failed().contains("unknown warning"));

    desk.write("b.tlane", "let   raw=[1,2]\n");
    let drift = desk.tl("fmt --check");
    assert_eq!((drift.code, drift.out.as_str()), (1, "b.tlane\n"));
    assert_eq!(desk.tl("--json fmt").json()["changed"][0], "b.tlane");
    assert_eq!(desk.tl("fmt --check").code, 0);

    desk.write("c.tlane", "let x = nothing.value\n");
    let broken = desk.tl("--json check");
    assert_eq!(broken.code, 1);
    let report: serde_json::Value = serde_json::from_str(&broken.out).unwrap();
    assert_eq!((&report["ok"], &report["diagnostics"][0]["file"]), (&false.into(), &"c.tlane".into()));
    assert!(!exists(&desk.root().join(".tensorlane")), "no tool may create a store");
}

#[test]
fn init_says_what_to_do_next() {
    let desk = Desk::empty();
    let next = "  tl run pipeline.tlane\n  tl ui\n";
    let root = desk.root();
    let said = desk.tl("init demo").ok();
    let made = format!("Initialized Tensorlane project in {}\n\n", root.join("demo").display());
    assert_eq!(said, format!("{made}  cd demo\n{next}"));
    assert_eq!(desk.args(&["init", "it's new"]).ok().lines().nth(2), Some("  cd 'it'\\''s new'"));
    assert_eq!(desk.args(&["init", "--", "-example"]).ok().lines().nth(2), Some("  cd ./-example"));
    assert!(desk.tl("init --template other").failed().contains("minimal"));
    assert!(exists(&root.join("demo/ops.py")));
    let mut check = desk.command(&["check"]);
    check.current_dir(root.join("demo"));
    assert_eq!(Desk::finish(check, "").ok(), "Check passed\n");

    let desk = Desk::empty();
    let said = desk.tl("init --template minimal").ok();
    let made = format!("Initialized Tensorlane project in {}\n\n", desk.root().display());
    assert_eq!(said, format!("{made}{next}"), "it is the working directory");
    assert!(!exists(&desk.root().join("ops.py")));
    assert_eq!(desk.tl("check").ok(), "Check passed\n");
}

#[test]
fn doctor_looks_only_at_the_machine_outside_a_project() {
    let desk = Desk::empty();
    let names = |health: &serde_json::Value| -> Vec<String> {
        let checks = health["checks"].as_array().unwrap();
        checks.iter().map(|check| check["name"].as_str().unwrap().to_owned()).collect()
    };
    let health = desk.tl("--json doctor --write-test").json();
    let system = ["cli", "ui", "python_worker", "uv", "git", "pixi", "rust_worker"];
    assert_eq!(names(&health), [&system[..], &["project", "write_access"]].concat());
    assert_eq!((&health["store"], &health["write_tested"]), (&serde_json::Value::Null, &false.into()));
    assert_eq!(health["checks"][8]["status"], "untested", "{health}");
    assert!(desk.tl("doctor").ok().contains("tl init"));
    assert_eq!(std::fs::read_dir(desk.root()).unwrap().count(), 0, "it creates no store");
    assert!(!exists(&desk.home().join(".cache")) && !exists(&desk.home().join(".rustup/toolchains")));

    // A project, or a store that somebody names, is opened as well.
    desk.tl("init --template minimal").ok();
    let health = desk.tl("--json doctor").json();
    let found = names(&health);
    assert!(
        found.starts_with(&system.map(String::from)) && found.contains(&"payload_access".into()),
        "{health}"
    );
    assert!(exists(&desk.root().join(".tensorlane")));
    let desk = Desk::empty();
    assert!(names(&desk.tl("--store own --json doctor").json()).contains(&"disk_headroom".into()));
}

#[test]
fn doctor_says_how_to_repair_the_machine() {
    let desk = Desk::empty();
    let report = |variable: &str, value: &std::path::Path| {
        let mut command = desk.command(&["--json", "doctor"]);
        command.env(variable, value);
        let said = Desk::finish(command, "");
        let health: serde_json::Value = serde_json::from_str(&said.out).unwrap();
        (said.code, health)
    };
    let nowhere = desk.root().join("nowhere");
    for (variable, name) in
        [("TL_UI", "ui"), ("TL_WORKER_PYTHON", "python_worker"), ("TL_RS_WORKER_RLIB", "rust_worker")]
    {
        let (code, health) = report(variable, &nowhere);
        let check = health["checks"].as_array().unwrap().iter().find(|check| check["name"] == name).unwrap();
        assert_eq!((code, &check["status"], &health["ok"]), (1, &"fail".into(), &false.into()), "{health}");
        assert!(check["detail"].as_str().unwrap().contains(variable), "{health}");
    }
    // Without any tool, only Git is missed by every project.
    let (code, health) = report("PATH", &nowhere);
    let status = |name: &str| {
        let checks = health["checks"].as_array().unwrap();
        checks.iter().find(|check| check["name"] == name).unwrap()["status"].clone()
    };
    assert_eq!((code, status("git"), status("uv")), (1, "fail".into(), "warn".into()));
    assert_eq!((status("rust_worker"), status("pixi")), ("ok".into(), "ok".into()));
    for (name, body) in
        [("pixi.toml", ""), ("pixi.lock", ""), ("tl.toml", "[system]\nlockfile = 'custom.lock'\n")]
    {
        let file = desk.root().join(name);
        std::fs::write(&file, body).unwrap();
        let (_, health) = report("PATH", &nowhere);
        let checks = health["checks"].as_array().unwrap();
        let pixi = checks.iter().find(|check| check["name"] == "pixi").unwrap();
        assert_eq!(pixi["status"], "warn", "{name}: {health}");
        assert!(pixi["detail"].as_str().unwrap().contains("https://pixi.sh"), "{health}");
        std::fs::remove_file(file).unwrap();
    }
}

#[test]
fn doctor_runs_no_python_of_the_project() {
    use std::os::unix::fs::PermissionsExt;
    let desk = Desk::empty();
    let python = desk.root().join(".venv/bin/python");
    let seen = desk.root().join("seen");
    let bring = || {
        std::fs::create_dir_all(python.parent().unwrap()).unwrap();
        std::fs::write(&python, format!("#!/bin/sh\nexport -p > '{}'\n", seen.display())).unwrap();
        std::fs::set_permissions(&python, std::fs::Permissions::from_mode(0o755)).unwrap();
    };
    let report = |variables: &[(&str, &std::ffi::OsStr)]| {
        let mut command = desk.command(&["--json", "doctor"]);
        command.env_remove("TL_WORKER_PYTHON").env_remove("VIRTUAL_ENV").env("SECRET", "hunter2");
        command.envs(variables.iter().copied());
        let health: serde_json::Value = serde_json::from_str(&Desk::finish(command, "").out).unwrap();
        health["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|check| check["name"] == "python_worker")
            .unwrap()
            .clone()
    };
    bring();
    let check = report(&[]);
    assert!(check["detail"].as_str().unwrap().contains(".venv/bin/python is not trusted"), "{check}");
    std::fs::remove_dir_all(desk.root().join(".venv")).unwrap();
    desk.tl("init --template minimal").ok();
    bring();
    assert_eq!(report(&[])["detail"], check["detail"]);
    assert!(!exists(&seen), "also not in a project");

    // Somebody who names it trusts it, but it learns no secrets. A bare name comes from the PATH.
    assert_eq!(report(&[("TL_WORKER_PYTHON", ".venv/bin/python".as_ref())])["status"], "ok");
    assert!(!std::fs::read_to_string(&seen).unwrap().contains("hunter2"));
    std::fs::remove_file(&seen).unwrap();
    let inherited = std::env::var_os("PATH").unwrap();
    let dirs = std::iter::once(python.parent().unwrap().to_owned()).chain(std::env::split_paths(&inherited));
    let path = std::env::join_paths(dirs).unwrap();
    assert_eq!(report(&[("TL_WORKER_PYTHON", "python".as_ref()), ("PATH", &path)])["status"], "ok");
    assert!(exists(&seen));
}

#[test]
fn doctor_leaves_nothing_of_its_write_test() {
    let desk = Desk::empty();
    desk.tl("init --template minimal").ok();
    let tested = |line: &str| {
        let health = desk.tl(line).json();
        let checks = health["checks"].as_array().unwrap();
        let wrote = checks.iter().find(|check| check["name"] == "write_access");
        (health["write_tested"].clone(), wrote.map(|check| check["status"].clone()))
    };
    assert_eq!(tested("--json doctor"), (false.into(), None));
    assert_eq!(tested("--json doctor --write-test"), (true.into(), Some("ok".into())));
    let left = std::fs::read_dir(desk.root().join(".tensorlane")).unwrap();
    for entry in left {
        let name = entry.unwrap().file_name();
        assert!(!name.to_string_lossy().contains("doctor"), "{name:?}");
    }
}

#[test]
fn errors_are_text_for_people_and_json_for_programs() {
    let desk = Desk::empty();
    let said = desk.tl("check");
    assert!(said.code == 1 && said.out.is_empty() && said.err.starts_with("error: "), "{}", said.err);
    let said = desk.tl("--json --store a:b:c log");
    let error: serde_json::Value = serde_json::from_str(&said.out).unwrap();
    assert!(said.code == 1 && said.err.is_empty() && error["code"].is_string());
    assert_eq!(desk.tl("run a.tlane --try 0").code, 2, "a wrong command line is no failed run");
}

#[test]
fn apps_come_from_the_manifest() {
    let desk = Desk::new();
    let apps = desk.tl("--json app list").json();
    assert_eq!((&apps[0]["name"], &apps[0]["read"][0]), (&"rater".into(), &"a.tlane:b".into()));
    assert!(desk.tl("app list").ok().starts_with("rater  entry=rater.sh  read=1  write=1"));
    assert!(desk.tl("app run other").failed().contains("not declared"));

    use std::os::unix::fs::PermissionsExt;
    let script = desk.root().join("rater.sh");
    std::fs::set_permissions(script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let ran = desk.tl("--branch dev app run rater --port 41000");
    assert_eq!((ran.code, ran.out.as_str()), (7, "work dev for-rater 41001\n"));

    // Gateways come from flags before variables, and their token only from a variable.
    let asked = |flags: &[&str], variables: &[(&str, &str)]| -> serde_json::Value {
        let mut command = desk.command(&[&["app", "run", "rater"], flags].concat());
        command.envs(variables.iter().copied());
        assert_eq!(Desk::finish(command, "").code, 7);
        let text = std::fs::read(desk.root().join(".tensorlane/gateways.json")).unwrap();
        serde_json::from_slice(&text).unwrap()
    };
    let token = ("TL_GATEWAY_TOKEN", "a-long-token");
    let unasked = asked(&[], &[token]);
    assert!(unasked["token"].is_null() && unasked["sql"].is_null(), "{unasked}");
    let variables = [token, ("TL_SQL_WIRE_LISTEN", "127.0.0.1:1"), ("TL_METRICS_LISTEN", "127.0.0.1:2")];
    let gateways = asked(&["--sql", "127.0.0.1:3", "--otlp", "http://127.0.0.1:4"], &variables);
    let expected = [("sql", "127.0.0.1:3"), ("metrics", "127.0.0.1:2"), ("otlp", "http://127.0.0.1:4")];
    for (name, value) in expected.into_iter().chain([("token", "a-long-token")]) {
        assert_eq!(gateways[name], value, "{name}");
    }
    // An empty address is none, so the variable counts.
    let variable = [token, ("TL_OTLP_ENDPOINT", "http://127.0.0.1:5")];
    assert_eq!(asked(&["--otlp", ""], &variable)["otlp"], "http://127.0.0.1:5");
    let none = asked(&["--otlp", ""], &[token]);
    assert!(none["otlp"].is_null() && none["token"].is_null(), "{none}");
}

#[test]
fn services_get_what_the_command_line_selected() {
    let desk = Desk::new();
    assert_eq!(desk.tl("ui --port 0").ok(), "workbench [\"work\"] scan=false 127.0.0.1:0 view=None\n");
    desk.write("views/eval.html", "<p>");
    assert!(desk.tl("ui --view views/eval.html").ok().ends_with("view=Some(\"views/eval.html\")\n"));
    assert!(desk.tl("ui --view views/none.html").failed().contains("not found"));
    assert!(desk.tl("ui --open nobody").failed().contains("nobody"));

    let scan = Desk::empty();
    scan.write("one/tl.toml", "");
    scan.write("two/tl.toml", "");
    assert!(scan.tl("ui --scan . --port 1").ok().starts_with("workbench [\"one\", \"two\"] scan=true"));
    assert!(scan.tl("ui --scan . --store x").failed().contains("--store"));

    assert_eq!(desk.tl("server --config s.toml").ok(), "server s.toml None\n");
    assert_eq!(desk.tl("node --drain").ok(), "tune None true\n");
    assert_eq!(desk.tl("worker --scale ops=2").ok(), "tune Some(\"ops=2\") false\n");
    let join = "node --join-token-file - --server https://tl.example.com";
    let joined = desk.feed(join, "a-secret-token\n").ok();
    assert_eq!(joined, "node Endpoint(https://tl.example.com/) true\n");
    assert!(desk.feed("node --server http://tl.example.com", "t").failed().contains("https"));
    assert!(desk.feed("node", "t").failed().contains("--server"));
}
