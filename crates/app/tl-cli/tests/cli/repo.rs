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
