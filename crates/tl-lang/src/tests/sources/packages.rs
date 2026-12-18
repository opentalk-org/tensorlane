use super::{Frontend, InMemoryVfs, Result, inspect, no_sql};
use serde_json::json;
use tl_graph::{Compilation, OpKind};

const PIPELINE: &str = "from pkg \"helper\" import read\nlet items=[1,2]\nlet rows=read(items)";
const LOCK: &str = "version=1\n[[package]]\nname='helper'\nversion='1'";
const CHILD: &str = "@dep/recipes/data.tlane";
const INPUT: &str = "import \"@dep/recipes/data.tlane\" as d\nlet selected=d.rows";

fn project() -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    let manifest = "[deps.dep]\ngit='https://github.com/example/data'\nrev='v1'\n";
    repo.add("tl.toml", manifest);
    repo.add("tl.lock", format!("{manifest}sha='0123456789abcdef0123456789abcdef01234567'"));
    repo.add("main.tlane", INPUT);
    repo.add(CHILD, PIPELINE);
    repo.add("@dep/tl.toml", "[python]\nlockfile='project.lock'");
    repo.add("@dep/project.lock", LOCK);
    repo
}

fn call<'a>(compilation: &'a Compilation, name: &str) -> &'a str {
    let row = &compilation.names.tables[name].row;
    let OpKind::Compute { call, .. } = &compilation.graph.nodes[&row.node].kind else {
        panic!("expected a computation at {name}");
    };
    &call.file
}

#[test]
fn dependency_packages_use_their_own_source_signature_and_configured_lock() -> Result<()> {
    for (path, code) in [
        ("@dep/helper.py", "def read(x:int)->int: return x+1"),
        ("@dep/helper/__init__.py", "def read(x:int)->int: return x+1"),
        ("@dep/@pkg/helper.pyi", "def read(x:int)->int: ..."),
    ] {
        let mut repo = project();
        repo.add(path, code);
        let compilation = Frontend::new(no_sql).compile(&repo)?;
        assert_eq!(call(&compilation, "main.tlane:selected"), "@dep/pkg:helper");
    }
    Ok(())
}

#[test]
fn caller_files_cannot_supply_a_missing_dependency_package_or_pin() {
    let mut repo = project();
    repo.add("uv.lock", LOCK);
    repo.add("helper.py", "def read(x:int)->int: return x+2");
    for path in ["@dep/helper.py", "@dep/project.lock"] {
        repo.add("@dep/helper.py", "def read(x:int)->int: return x+1");
        repo.add("@dep/project.lock", LOCK);
        repo.0.remove(path);
        assert!(Frontend::new(no_sql).compile(&repo).is_err(), "accepted missing {path}");
    }
}

#[test]
fn identical_package_names_have_independent_signatures_and_code_identities() -> Result<()> {
    let mut repo = project();
    repo.add("main.tlane", format!("{INPUT}\n{PIPELINE}"));
    repo.add("uv.lock", LOCK);
    repo.add("helper.py", "def read(x:int)->int: return x+2");
    repo.add("@dep/helper.py", "def read(x:int)->int: return x+1");
    let mut frontend = Frontend::new(no_sql);
    let initial = frontend.compile(&repo)?;
    let local = "main.tlane:rows";
    let imported = "main.tlane:selected";
    let tables = &initial.names.tables;
    assert_ne!(tables[local].row, tables[imported].row);
    assert_eq!(call(&initial, local), "pkg:helper");
    assert_eq!(call(&initial, imported), "@dep/pkg:helper");
    for (path, code, changed, stable) in [
        ("helper.py", "def read(x:int)->int: return x+3".to_string(), local, imported),
        ("@dep/helper.py", "def read(x:int)->int: return x+4".to_string(), imported, local),
        ("uv.lock", LOCK.replace("'1'", "'3'"), local, imported),
        ("@dep/project.lock", LOCK.replace("'1'", "'4'"), imported, local),
    ] {
        let mut edited = repo.clone();
        edited.add(path, code);
        let actual = frontend.compile(&edited)?;
        let clean = Frontend::new(no_sql).compile(&edited)?;
        let rows = &actual.names.tables;
        assert_ne!(rows[changed].row, tables[changed].row, "missed {path}");
        assert_eq!(rows[stable].row, tables[stable].row, "unrelated change after {path}");
        assert_eq!(rows[changed].row, clean.names.tables[changed].row);
        assert_eq!(rows[stable].row, clean.names.tables[stable].row);
    }
    Ok(())
}

#[test]
fn signature_help_uses_the_package_of_the_edited_module() -> Result<()> {
    let mut repo = project();
    repo.add("uv.lock", LOCK);
    repo.add("helper.py", "def read(local:int)->str: return str(local)");
    repo.add("@dep/helper.py", "def read(child:int)->int: return child+1");
    let position = json!({"position":{"line":2,"character":14}});
    let help = crate::editor_request(&repo, CHILD, "textDocument/signatureHelp", &position, None)?;
    assert_eq!(help["signatures"][0]["label"], "read(child: int) → int");
    Ok(())
}

#[test]
fn dependency_named_pkg_is_never_an_installed_python_package() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    let manifest = "[deps.pkg]\ngit='https://github.com/example/data'\nrev='v1'\n";
    repo.add("tl.toml", manifest);
    repo.add("tl.lock", format!("{manifest}sha='0123456789abcdef0123456789abcdef01234567'"));
    repo.add("main.tlane", PIPELINE);
    repo.add("uv.lock", LOCK);
    repo.add("@pkg/helper.py", "def read(x:int)->str: return str(x)");
    assert!(Frontend::new(no_sql).compile(&repo).is_err(), "borrowed a package from a Git dependency");
    repo.add("helper.py", "def read(x:int)->int: return x+1");
    let compilation = Frontend::new(no_sql).compile(&repo)?;
    assert_eq!(compilation.names.tables["main.tlane:rows"].schema[0].ty, tl_graph::TypeSpec::Int);
    Ok(())
}

#[test]
fn package_initializer_precedes_a_same_named_module() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("uv.lock", LOCK);
    repo.add("helper.py", "def read(x:int)->int: return x+1");
    repo.add("helper/__init__.py", "def read(x:int)->int: return x+2");
    let initial = inspect(&repo, "pkg:helper", "read")?.hash;
    repo.add("helper.py", "def read(x:int)->int: return x+3");
    assert_eq!(inspect(&repo, "pkg:helper", "read")?.hash, initial, "used shadowed module");
    repo.add("helper/__init__.py", "def read(x:int)->int: return x+4");
    assert_ne!(inspect(&repo, "pkg:helper", "read")?.hash, initial, "missed package change");
    Ok(())
}

#[test]
fn a_module_hides_namespace_children_until_the_directory_is_a_package() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("uv.lock", LOCK);
    repo.add("helper.py", "version=1");
    repo.add("helper/tools.py", "def read(x:int)->int: return x+1");
    assert!(inspect(&repo, "pkg:helper.tools", "read").is_err(), "accepted hidden child");
    repo.add("helper/__init__.py", "version=2");
    inspect(&repo, "pkg:helper.tools", "read")?;
    Ok(())
}

#[test]
fn package_signature_keeps_implementation_and_parent_initializer_dependencies() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("uv.lock", LOCK);
    repo.add("helper/__init__.py", "version=1");
    repo.add("helper/tools.pyi", "def read(x:int)->int: ...");
    repo.add("helper/tools.py", "def read(x): return x+1");
    let initial = inspect(&repo, "pkg:helper.tools", "read")?.hash;
    repo.add("helper/tools.py", "def read(x): return x+2");
    let changed = inspect(&repo, "pkg:helper.tools", "read")?.hash;
    assert_ne!(changed, initial, "missed implementation");
    repo.add("helper/__init__.py", "version=2");
    assert_ne!(inspect(&repo, "pkg:helper.tools", "read")?.hash, changed, "missed parent initializer");
    Ok(())
}

#[test]
fn dependency_package_requires_a_version_or_a_local_project() -> Result<()> {
    let mut repo = project();
    repo.add("@dep/helper.py", "def read(x:int)->int: return x+1");
    let entry = "version=1\n[[package]]\nname='helper'\n";
    for version in ["version='*'", "", "version='>=1'"] {
        repo.add("@dep/project.lock", format!("{entry}{version}"));
        assert!(Frontend::new(no_sql).compile(&repo).is_err(), "accepted unpinned {version}");
    }
    repo.add("@dep/project.lock", format!("{entry}source={{virtual='.'}}"));
    Frontend::new(no_sql).compile(&repo)?;
    Ok(())
}

#[test]
fn staged_stub_keeps_the_owning_repositories_code_and_initializers() -> Result<()> {
    for mount in ["", "@dep/"] {
        let mut repo = InMemoryVfs::default();
        let source = format!("{mount}helper/tools.py");
        let init = format!("{mount}helper/__init__.py");
        let import = format!("{mount}pkg:helper.tools");
        repo.add(&format!("{mount}uv.lock"), LOCK);
        repo.add(&format!("{mount}@pkg/helper/tools.pyi"), "def read(x:int)->int: ...");
        repo.add(&init, "version=1");
        repo.add(&source, "def read(x): return x+1");
        let initial = inspect(&repo, &import, "read")?.hash;
        repo.add(&source, "def read(x): return x+2");
        let changed = inspect(&repo, &import, "read")?.hash;
        assert_ne!(changed, initial, "staged signature hid {source}");
        repo.add(&init, "version=2");
        assert_ne!(inspect(&repo, &import, "read")?.hash, changed, "staged signature hid {init}");
    }
    Ok(())
}

#[test]
fn staged_signature_imports_use_the_declaring_projects_lock() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("uv.lock", format!("{LOCK}\n[[package]]\nname='extra'\nversion='1'"));
    repo.add("@pkg/helper.pyi", "import extra\ndef read(x:int)->int: ...");
    inspect(&repo, "pkg:helper", "read")?;
    repo.add("uv.lock", LOCK);
    assert!(inspect(&repo, "pkg:helper", "read").is_err());
    Ok(())
}

#[test]
fn a_local_module_wins_over_staged_code() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("uv.lock", LOCK);
    repo.add("@pkg/helper.py", "def read(x:int)->int: return x+1");
    repo.add("helper.py", "def read(x:int)->int: return x+2");
    let initial = inspect(&repo, "pkg:helper", "read")?.hash;
    repo.add("helper.py", "def read(x:int)->int: return x+3");
    assert_ne!(inspect(&repo, "pkg:helper", "read")?.hash, initial, "used staged code");
    Ok(())
}
