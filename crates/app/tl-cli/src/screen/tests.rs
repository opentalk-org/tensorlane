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
        &["--errors", "--logs"][..],
        &["--where", "x > 1"],
        &["a.tlane:t", "--row", "1", "--sort", "x"],
        &["a.tlane:t", "--sql", "SELECT 1"],
        &["--as", "anna", "--all", "--errors"],
        &["--tab", "t1", "--all", "--errors"],
        &["--changes", "one"],
    ] {
        assert!(show(args).is_err(), "{args:?}");
    }
    for args in [&[][..], &["a.tlane:t", "--fleet"], &["a.tlane:t", "--graph", "--where", "x"]] {
        assert!(show(args).unwrap().request(None).is_err(), "{args:?}");
    }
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
