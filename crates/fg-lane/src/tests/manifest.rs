use crate::check::check;
use crate::manifest::{CodegenTarget, FgManifest, ProfileConfig};
use crate::pyast::{PyAstError, resolve_py_source};
use crate::resolve::load_project;
use std::fs;
use tempfile::TempDir;

#[test]
fn fg_toml_inheritance_stops_at_git_and_child_overrides_parent() {
    let dir = TempDir::new().unwrap();
    let outer = dir.path();
    let repo = outer.join("repo");
    let sub = repo.join("pipelines/audio");
    fs::create_dir_all(repo.join(".git")).unwrap();
    fs::create_dir_all(&sub).unwrap();

    // Outside `.git` — must NOT be loaded.
    fs::write(outer.join("fg.toml"), "[sources]\nleaked = \"/should/not/load\"\n").unwrap();

    fs::write(
        repo.join("fg.toml"),
        "# root manifest\n\
         [sources]\n\
         shared = \"github:acme/shared@abc123#lanes\" # pinned subdir\n\
         models = \"../models\"\n\
         \n\
         [profiles.dev]\n\
         store = \"./dev_store\"\n\
         project = \"demo\"\n\
         \n\
         [[codegen]]\n\
         file = \"schema.tlane\"\n\
         out = \"pkg/schema.py\"\n",
    )
    .unwrap();

    fs::write(
        sub.join("fg.toml"),
        "[sources]\n\
         models = \"./local_models\"\n\
         \n\
         [profiles.dev]\n\
         cluster = \"http://localhost:8080\"\n\
         \n\
         [profiles.prod]\n\
         store = \"s3://prod-bucket/fg\"\n\
         cluster = \"https://fg.internal\"\n\
         project = \"prod_demo\"\n",
    )
    .unwrap();

    let m = FgManifest::load(&sub);
    assert_eq!(m.root.as_deref(), Some(repo.as_path()));
    assert!(!m.sources.contains_key("leaked"));
    assert_eq!(m.sources.get("shared").map(String::as_str), Some("github:acme/shared@abc123#lanes"));
    assert_eq!(m.sources.get("models").map(String::as_str), Some("./local_models"));
    assert!(!m.has_local_overrides());

    assert_eq!(
        m.profiles.get("dev"),
        Some(&ProfileConfig {
            store: Some("./dev_store".into()),
            cluster: Some("http://localhost:8080".into()),
            project: Some("demo".into()),
        })
    );
    assert_eq!(
        m.profiles.get("prod"),
        Some(&ProfileConfig {
            store: Some("s3://prod-bucket/fg".into()),
            cluster: Some("https://fg.internal".into()),
            project: Some("prod_demo".into()),
        })
    );
    assert_eq!(
        m.codegen,
        vec![CodegenTarget {
            file: "schema.tlane".into(),
            out: "pkg/schema.py".into(),
            style: "dataclass".into(),
        }]
    );
}

#[test]
fn fg_local_toml_overrides_sources_and_marks_local_overrides() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::create_dir_all(root.join(".git")).unwrap();
    fs::write(
        root.join("fg.toml"),
        "[sources]\n\
         shared = \"github:acme/shared@deadbeef#sub\"\n\
         other = \"./other\"\n",
    )
    .unwrap();
    fs::write(
        root.join("fg.local.toml"),
        "[sources]\n\
         shared = \"../local-shared\"\n",
    )
    .unwrap();

    let m = FgManifest::load(root);
    assert!(m.has_local_overrides());
    assert!(m.local_overrides.contains("shared"));
    assert!(!m.local_overrides.contains("other"));
    assert_eq!(m.sources.get("shared").map(String::as_str), Some("../local-shared"));
    assert_eq!(m.sources.get("other").map(String::as_str), Some("./other"));
}

#[test]
fn named_source_resolves_python_modules_via_resolve_py_source() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let shared = root.join("shared_repo");
    let app = root.join("app_repo");
    fs::create_dir_all(shared.join("pkg")).unwrap();
    fs::create_dir_all(app.join(".git")).unwrap();

    fs::write(shared.join("ops.py"), "def score(x: str) -> int:\n    return len(x)\n").unwrap();
    fs::write(shared.join("pkg/__init__.py"), "def clean(x: str) -> str:\n    return x.strip()\n").unwrap();
    fs::write(
        app.join("fg.toml"),
        format!("[sources]\nshared = \"{}\"\n", shared.display()),
    )
    .unwrap();

    let p1 = resolve_py_source("shared:ops.py", &app).unwrap();
    assert_eq!(p1, shared.join("ops.py"));

    let p2 = resolve_py_source("shared:ops", &app).unwrap();
    assert_eq!(p2, shared.join("ops.py"));

    let p3 = resolve_py_source("shared:pkg", &app).unwrap();
    assert_eq!(p3, shared.join("pkg/__init__.py"));

    let err_unknown = resolve_py_source("missing:ops.py", &app).unwrap_err();
    assert!(matches!(err_unknown, PyAstError::NotFound(msg) if msg.contains("unknown source 'missing'")));

    let err_bad_gh = resolve_py_source("github:bad", &app).unwrap_err();
    assert!(matches!(err_bad_gh, PyAstError::BadGithubSpec(_)));
}

#[test]
fn named_source_resolves_cross_repo_tlane_and_py_imports() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let shared = root.join("shared_repo");
    let app = root.join("app_repo");
    fs::create_dir_all(&shared).unwrap();
    fs::create_dir_all(app.join(".git")).unwrap();

    fs::write(shared.join("ops.py"), "def score(text: str) -> int:\n    return len(text)\n").unwrap();
    fs::write(
        shared.join("audio.tlane"),
        "type Clip { id: str\n text: str }\nlet clips $= Clip { id: str\n text: str }\n",
    )
    .unwrap();
    fs::write(
        app.join("fg.toml"),
        "[sources]\nshared = \"../shared_repo\"\n",
    )
    .unwrap();
    fs::write(
        app.join("pipeline.tlane"),
        "import \"shared:audio.tlane\" as audio\n\
         from python(\"shared:ops.py\") import score\n\
         let scored $= {\n\
           from audio.clips\n\
           s $= score(text)\n\
         }\n",
    )
    .unwrap();

    let resolved = load_project(&app.join("pipeline.tlane")).unwrap();
    assert_eq!(resolved.files.len(), 2);
    let report = check(&resolved, true).unwrap();
    assert!(report.tables.contains_key("audio.clips"));
    assert!(report.tables.contains_key("scored"));
    assert_eq!(
        report.tables["scored"].columns.get("s").map(String::as_str),
        Some("int")
    );
}

#[test]
fn worker_supports_vram_and_ram_in_trun() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join("ops.py"), "def synth(text: list[str]) -> list[bytes]:\n    return []\n").unwrap();
    fs::write(
        root.join("pipe.tlane"),
        "from python(\"./ops.py\") import synth\n\
         let inp $= { _id: str\n text: str }\n\
         let out $= { from inp\n audio $= synth(out.text) }\n",
    )
    .unwrap();
    fs::write(
        root.join("pipe.trun"),
        "import ./pipe.tlane\n\
         project(\"demo\", store = \"./store\")\n\
         worker gpu_tts(ops = [synth], vram = 4GB, ram = 12GB)\n\
         run all(out)\n",
    )
    .unwrap();

    let resolved = load_project(&root.join("pipe.trun")).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = crate::lower(&resolved, &report);
    assert_eq!(lowered.workers.len(), 1);
    let w = &lowered.workers[0];
    assert_eq!(w.name, "gpu_tts");
    assert_eq!(w.vram.as_deref(), Some("4GB"));
    assert_eq!(w.memory, "12GB");
    assert!(w.gpu > 0.0, "vram should request GPU placement");

    // Old `gpu =` and `memory =` are rejected cleanly (no legacy shims).
    fs::write(
        root.join("bad.trun"),
        "import ./pipe.tlane\nworker gpu_tts(ops = [synth], gpu = 1, memory = 12GB)\nrun all(out)\n",
    )
    .unwrap();
    let errs = check(&load_project(&root.join("bad.trun")).unwrap(), true).unwrap_err();
    assert!(errs.iter().any(|d| d.message.contains("use 'vram = <size>' instead of 'gpu ='")), "{errs:?}");
    assert!(errs.iter().any(|d| d.message.contains("use 'ram = <size>' instead of 'memory ='")), "{errs:?}");
}
