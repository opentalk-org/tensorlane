//! `tensorlane/graph` names the dependency each imported table comes from and
//! the pin the project locked for it, for the Workbench's import boxes.
use super::{at, fixtures};
use serde_json::{Value, json};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const SHA: &str = "0123456789abcdef0123456789abcdef01234567";

fn graph(fs: &InMemoryVfs) -> Value {
    let mut compiler = Frontend::new(fixtures::no_sql);
    tl_lsp::Editor::default().request(&mut compiler, fs, "main.tlane", "tensorlane/graph", &at(0, 0)).unwrap()
}

#[test]
fn imported_tables_name_their_dependency_and_the_graph_lists_its_pin() {
    let mut fs = InMemoryVfs::default();
    let pin = "[deps.audio_prep]\ngit='https://github.com/acme/audio_prep'\nrev='v1'\n";
    fs.add("tl.toml", pin);
    fs.add("tl.lock", format!("{pin}sha='{SHA}'\n"));
    fs.add("@audio_prep/tl.toml", "");
    fs.add("@audio_prep/pipeline.tlane", "let clips=[1,2,3]\nlet unused=[4]");
    fs.add(
        "main.tlane",
        "import \"@audio_prep/pipeline.tlane\" as prep\nlet local=[5]\nlet picked=prep.clips",
    );
    let out = graph(&fs);
    assert_eq!(
        out["deps"],
        json!({"audio_prep":{"git":"https://github.com/acme/audio_prep","rev":"v1","sha":SHA}})
    );
    let tables = out["tables"].as_array().unwrap();
    let find =
        |name: &str| tables.iter().find(|t| t["name"] == name).unwrap_or_else(|| panic!("{name}: {out}"));
    let upstream = find("@audio_prep/pipeline.tlane:clips");
    assert_eq!(upstream["dep"], "audio_prep");
    assert_eq!(upstream["file"], "@audio_prep/pipeline.tlane");
    assert_eq!(upstream["imported"], false);
    // The alias in the importing file and local tables have no dependency.
    for local in ["main.tlane:prep.clips", "main.tlane:local", "main.tlane:picked"] {
        assert!(find(local).get("dep").is_none(), "{local}: {out}");
    }
    // Importing a module exposes all of its tables, each named by its dependency.
    assert_eq!(find("@audio_prep/pipeline.tlane:unused")["dep"], "audio_prep");
    assert_eq!(find("main.tlane:prep.unused")["imported"], true);
}

#[test]
fn a_project_without_dependencies_reports_an_empty_pin_map() {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", "let rows=[1]");
    let out = graph(&fs);
    assert_eq!(out["deps"], json!({}));
    assert!(out["tables"].as_array().unwrap().iter().all(|t| t.get("dep").is_none()), "{out}");
}
