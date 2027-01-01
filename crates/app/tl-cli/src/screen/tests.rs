use super::{people::*, *};
use crate::args::{Command, Invocation};
use clap::Parser;

fn show(args: &[&str]) -> std::result::Result<Show, clap::Error> {
    let command = Invocation::try_parse_from(["tl", "ui", "show"].iter().chain(args))?.command;
    let Command::Ui { action: Some(ScreenCommand::Show(show)), .. } = command else {
        panic!("expected ui show")
    };
    Ok(*show)
}

/// The flags ask the tab for exactly `expected`.
fn asks(args: &[&str], mut expected: Value) {
    expected["kind"] = json!("show");
    assert_eq!(Value::Object(show(args).unwrap().request(None).unwrap()), expected, "{args:?}");
}

/// The flags parse but do not fit together, and the error says `why`.
fn refused(args: &[&str], why: &str) {
    let error = show(args).unwrap().request(None).unwrap_err().to_string();
    assert!(error.contains(why), "{args:?}: {error}");
}

fn tab(id: &str, person: &str, idle: u64) -> Tab {
    Tab::new(0, &json!({"tab": id, "person": person, "focused_s": idle})).unwrap()
}

fn picked(tabs: &[Tab], pick: &Pick) -> std::result::Result<Vec<String>, String> {
    choose(tabs.to_vec(), pick).map(|t| t.into_iter().map(|t| t.id).collect()).map_err(|e| e.to_string())
}

#[test]
fn show_names_one_page_and_passes_its_options() {
    let ask = show(&["data.tlane:clips", "--where", "cer > 0.3", "--sort", "cer", "--desc"]).unwrap();
    let ask = Value::Object(ask.request(Some("exp")).unwrap());
    assert_eq!(
        ask,
        json!({"kind": "show", "target": "data.tlane:clips", "where": "cer > 0.3", "sort": "cer", "desc": true, "branch": "exp"})
    );
    let compare = show(&["--changes", "main", "local", "ops/a.py"]).unwrap().request(None).unwrap();
    assert_eq!((&compare["page"], &compare["changes"]), (&json!("changes"), &json!(["main", "local"])));
    assert_eq!(compare["target"], "ops/a.py");
    assert_eq!(show(&["vad", "--graph"]).unwrap().request(None).unwrap()["page"], "graph");

    for args in [
        &["--where", "x > 1"][..],
        &["a.tlane:t", "--row", "1", "--sort", "x"],
        &["a.tlane:t", "--sql", "SELECT 1"],
        &["--as", "anna", "--all", "--errors"],
        &["--tab", "t1", "--all", "--errors"],
        &["--changes", "a", "--run", "b"],
        &["--graph", "--plan"],
        &["--app", "rater", "--run", "abc123"],
        &["a.tlane:t", "--view", "report.html"],
        &["a.tlane:t", "--trace"],
    ] {
        assert!(show(args).is_err(), "{args:?}");
    }
    refused(&[], "name something to show");
    for page in ["--apps", "--views", "--history", "--fleet", "--projects"] {
        refused(&["a.tlane:t", page], "takes no target");
    }
    refused(&["a.tlane:t", "--graph", "--where", "x"], "has no rows");
    refused(&["a.tlane:t", "--storage", "--row", "0", "--trace"], "has no rows");
    for rows in [&["--where", "x > 1"][..], &["--sort", "x", "--desc"], &["--row", "1", "--trace"]] {
        refused(&[&["report.html"], rows].concat(), "an HTML page has no rows");
    }
    refused(&["--projects", "--run", "abc"], "omit --run and --branch");
    let projects = show(&["--projects"]).unwrap().request(Some("exp")).unwrap_err().to_string();
    assert!(projects.contains("omit --run and --branch"), "{projects}");
}

#[test]
fn only_an_html_target_is_read() {
    let html = |args: &[&str]| show(args).unwrap().html();
    assert_eq!(html(&["--view", "report.html"]).unwrap(), None);
    assert_eq!(html(&["views/report.html", "--changes"]).unwrap(), None);
    assert_eq!(html(&["a.tlane:t"]).unwrap(), None);
    let dir = std::env::temp_dir().join(format!("tl-screen-html-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("report.html");
    std::fs::write(&file, "<p>ok</p>").unwrap();
    let read = html(&[file.to_str().unwrap(), "--logs"]);
    std::fs::remove_dir_all(&dir).unwrap();
    assert_eq!(read.unwrap(), Some(("report.html".into(), "<p>ok</p>".into())));
    let gone = html(&[file.to_str().unwrap()]).unwrap_err().to_string();
    assert!(gone.contains("cannot read"), "{gone}");
}

#[test]
fn show_opens_every_page() {
    asks(&["pipeline.tlane", "--graph"], json!({"page": "graph", "target": "pipeline.tlane"}));
    asks(&["--app", "rater"], json!({"page": "app", "app": "rater"}));
    for page in ["apps", "views", "history", "fleet", "storage", "projects"] {
        asks(&[&format!("--{page}")], json!({"page": page}));
    }
    asks(&["--view", "report.html"], json!({"page": "view", "view": "report.html"}));
    asks(&["--storage", "audio_clips"], json!({"page": "storage", "target": "audio_clips"}));
    asks(&["--history", "--filter", "failed"], json!({"page": "history", "filter": "failed"}));
    asks(&["a.tlane:t", "--row", "0", "--trace"], json!({"target": "a.tlane:t", "row": "0", "trace": true}));
    let query = show(&["--sql", "SELECT 1", "--run", "abc123"]).unwrap().request(Some("exp")).unwrap();
    assert_eq!(
        Value::Object(query),
        json!({"kind": "show", "page": "sql", "sql": "SELECT 1", "run": "abc123", "branch": "exp"})
    );
    let branch = show(&[]).unwrap().request(Some("exp")).unwrap();
    assert_eq!(Value::Object(branch), json!({"kind": "show", "branch": "exp"}));
    let global = Invocation::try_parse_from(["tl", "ui", "show", "--branch", "exp"]).unwrap();
    assert_eq!(global.branch.as_deref(), Some("exp"));
}

#[test]
fn changes_and_plan_take_their_own_options() {
    asks(&["--changes"], json!({"page": "changes", "changes": []}));
    asks(&["--changes", "one"], json!({"page": "changes", "changes": ["one"]}));
    asks(&["nums", "--changes", "one"], json!({"page": "changes", "changes": ["one"], "target": "nums"}));
    asks(&["--changes", "one", "two"], json!({"page": "changes", "changes": ["one", "two"]}));
    asks(&["--changes", "--all-files"], json!({"page": "changes", "changes": [], "all_files": true}));
    asks(&["--plan", "--all-files"], json!({"page": "plan", "all_files": true}));
    for layout in ["list", "graph"] {
        asks(&["--changes", "--layout", layout], json!({"page": "changes", "changes": [], "layout": layout}));
    }
    asks(&["--plan"], json!({"page": "plan"}));
    asks(
        &["--plan", "pipeline.tlane", "--try"],
        json!({"page": "plan", "target": "pipeline.tlane", "plan_mode": "try"}),
    );
    asks(&["--plan", "--watch"], json!({"page": "plan", "plan_mode": "watch"}));

    assert!(show(&["--plan", "--try", "--watch"]).is_err());
    assert!(show(&["--changes", "--layout", "tree"]).is_err());
    refused(&["nums", "--changes", "--all-files"], "omit the target");
    asks(
        &["pipeline.tlane", "--plan", "--all-files"],
        json!({"page": "plan", "target": "pipeline.tlane", "all_files": true}),
    );
    asks(&["--plan", "--run", "abc"], json!({"page": "plan", "run": "abc"}));
    let changes = show(&["--changes"]).unwrap().request(Some("exp")).unwrap();
    assert_eq!(
        Value::Object(changes),
        json!({"kind": "show", "page": "changes", "changes": [], "branch": "exp"})
    );
    refused(&["--graph", "--all-files"], "--all-files needs");
    refused(&["--graph", "--layout", "list"], "--layout needs");
    for mode in ["--try", "--watch"] {
        refused(&[mode], "need --plan");
        refused(&["--changes", mode], "need --plan");
    }
}

#[test]
fn a_drawer_opens_below_the_pipeline_only() {
    for drawer in ["info", "logs", "errors", "calls"] {
        let flag = format!("--{drawer}");
        asks(&[&flag], json!({"drawer": drawer}));
        asks(&["report.html", &flag], json!({"target": "report.html", "drawer": drawer}));
        for page in ["--graph", "--apps", "--views"] {
            asks(&[page, &flag], json!({"page": &page[2..], "drawer": drawer}));
        }
        asks(&["--sql", "SELECT 1", &flag], json!({"page": "sql", "sql": "SELECT 1", "drawer": drawer}));
        asks(&["--app", "rater", &flag], json!({"page": "app", "app": "rater", "drawer": drawer}));
        asks(&["--view", "a.html", &flag], json!({"page": "view", "view": "a.html", "drawer": drawer}));
        for page in ["--changes", "--plan", "--history", "--fleet", "--storage", "--projects"] {
            refused(&[page, &flag], "opens below the pipeline");
        }
        for other in ["--info", "--logs", "--errors", "--calls"].into_iter().filter(|other| *other != flag) {
            assert!(show(&[&flag, other]).is_err(), "{flag} {other}");
        }
    }
    asks(
        &["train_sft", "--logs", "--op", "train_sft", "--stream", "stderr", "--filter", "OOM"],
        json!({"target": "train_sft", "drawer": "logs", "op": "train_sft", "stream": "stderr", "filter": "OOM"}),
    );
    asks(&["--logs", "--stream", "stdout"], json!({"drawer": "logs", "stream": "stdout"}));
    asks(&["--logs", "--stream", "all"], json!({"drawer": "logs", "stream": "stdout+stderr"}));
    asks(&["--calls", "--op", "f", "--filter", "x"], json!({"drawer": "calls", "op": "f", "filter": "x"}));

    assert!(show(&["--logs", "--stream", "stdin"]).is_err());
    refused(&["--info", "--filter", "x"], "--filter needs");
    refused(&["--graph", "--filter", "x"], "--filter needs");
    refused(&["--info", "--op", "f"], "--op needs");
    refused(&["--history", "--op", "f"], "--op needs");
    refused(&["--errors", "--stream", "all"], "--stream needs");
}

#[test]
fn a_file_may_be_named_from_any_directory() {
    let dir = std::env::temp_dir().join(format!("tl-screen-place-{}", std::process::id()));
    let project = dir.join("orchard");
    std::fs::create_dir_all(project.join("ops")).unwrap();
    assert!(std::process::Command::new("git").arg("init").arg("-q").arg(&dir).status().unwrap().success());
    std::fs::write(project.join("tl.toml"), "").unwrap();
    std::fs::write(project.join("ops/a.py"), "").unwrap();
    let project = project.canonicalize().unwrap();
    let place = |at: &std::path::Path, target: &str| show(&[target]).unwrap().place(at);
    let expected = (Some(project.clone()), Some("ops/a.py:3-4".to_owned()));
    assert_eq!(place(&project.join("ops"), "a.py:3-4"), expected);
    assert_eq!(place(&dir, &format!("{}:3-4", project.join("ops/a.py").display())), expected);
    assert_eq!(place(&project.join("ops"), "clips.cer"), (Some(project), Some("clips.cer".into())));
    assert_eq!(place(&dir, "clips"), (None, Some("clips".into())));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_window_and_its_commands_do_not_mix() {
    assert!(Invocation::try_parse_from(["tl", "ui", "--port", "0", "tabs"]).is_err());
    let window = Invocation::try_parse_from(["tl", "ui", "--port", "0"]).unwrap();
    assert!(matches!(window.command, Command::Ui { action: None, port: 0, .. }));
    assert!(Invocation::try_parse_from(["tl", "ui", "state", "--json", "--all"]).unwrap().json);
}

#[test]
fn a_command_uses_the_right_persons_last_tab() {
    let tabs = [tab("a1", "Anna", 90), tab("a2", "Anna", 3), tab("b1", "Chrome on Linux (3f2a)", 1)];
    let named = |name: &str| Pick::As(name.into());
    assert_eq!(picked(&tabs, &named("anna")).unwrap(), ["a2"]);
    assert_eq!(picked(&tabs, &Pick::All).unwrap(), ["a2", "b1"]);
    assert_eq!(picked(&tabs, &Pick::Tab("a1".into())).unwrap(), ["a1"]);
    assert_eq!(picked(&tabs[..2], &Pick::Only).unwrap(), ["a2"]);

    // Unclear or absent: name the people and touch nobody's screen.
    let unclear = picked(&tabs, &Pick::Only).unwrap_err();
    assert!(unclear.contains("Anna, Chrome on Linux (3f2a)"), "{unclear}");
    let absent = picked(&tabs[2..], &named("anna")).unwrap_err();
    assert!(absent.contains("anna has no open Workbench tab"), "{absent}");
    assert!(picked(&tabs, &Pick::Tab("zz".into())).is_err());

    assert_eq!(listed(tabs.to_vec(), &named("ANNA")).len(), 2);
    assert_eq!(listed(tabs.to_vec(), &Pick::Only).len(), 3);
}

#[test]
fn a_link_picks_a_person_or_everyone() {
    let link = |person: Option<&str>, all| Link { person: person.map(str::to_owned), all, url: None };
    assert_eq!(link(Some("anna"), false).pick(), Pick::As("anna".into()));
    assert_eq!(link(None, true).pick(), Pick::All);
    assert_eq!(link(None, true).describe(), "Linked to everyone");
}

#[test]
fn an_answer_prints_its_facts_first_and_rows_as_lines() {
    let answer = json!({"page": "table", "person": "anna", "table": "a.tlane:t", "hidden": ["x", "y"], "sort": null,
        "errors": [], "what": "Table t", "text": "one\ntwo", "rows": [{"id": 1}, {"id": 2}], "focused_s": 3});
    assert_eq!(
        print::describe(&answer),
        "person: anna\npage: table\ntable: a.tlane:t\ntext:\n  one\n  two\nrows:\n  {\"id\":1}\n  {\"id\":2}\nhidden: x, y\n"
    );
}

#[test]
fn an_answer_keeps_every_field_of_its_drawer_and_trace() {
    let answer = json!({"page": "table", "what": "Table t",
        "drawer": {"tab": "logs", "what": "stderr", "rows": [{"line": "OOM"}]},
        "trace": {"row": 0, "missing": "b.tlane:u", "parents": [{"table": "a.tlane:t", "_pos": 3}]}});
    assert_eq!(
        print::describe(&answer),
        "page: table\ndrawer:\n  tab: logs\n  rows:\n    {\"line\":\"OOM\"}\n  what: stderr\n\
         trace:\n  missing: b.tlane:u\n  parents:\n    {\"_pos\":3,\"table\":\"a.tlane:t\"}\n  row: 0\n"
    );
}

#[test]
fn an_answer_omits_parts_that_say_nothing() {
    let answer = json!({"page": "graph", "run": {"id": null, "active": false, "message": "", "files": [], "at": {}},
        "drawer": {"tab": "info", "selection": {"table": null}}});
    assert_eq!(print::describe(&answer), "page: graph\ndrawer:\n  tab: info\n");
}
