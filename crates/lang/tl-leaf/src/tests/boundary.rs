use super::{Cell, TypeSpec, inspect, vfs};

const LEAF: &str = "ops/measure.py";

#[test]
fn assigned_sys_modules_cannot_change_import_paths() {
    for assignment in [
        "access = runtime",
        "access: object = runtime",
        "alias = runtime\naccess = alias",
        "alias = access = runtime",
        "other, access = 1, runtime",
        "(access := runtime)",
    ] {
        let text = format!(
            "import sys as runtime\n{assignment}\naccess.path.append('elsewhere')\ndef f()->int: return 1"
        );
        let repo = vfs(&[(LEAF, &text)]);
        let result = inspect(&repo, LEAF, "f");
        assert!(result.unwrap_err().to_string().contains("sys.path"), "{text}");
    }
}

#[test]
fn indirect_path_access_and_dynamic_loading_are_rejected() {
    for access in [
        "getattr(runtime, 'path').append('elsewhere')",
        "runtime.__dict__['path'].append('elsewhere')",
        "vars(runtime)['path'].append('elsewhere')",
        "def update():\n    access = runtime\n    access.path.clear()",
        "from builtins import __import__ as load\nload('missing')",
    ] {
        let repo = vfs(&[(LEAF, &format!("import sys as runtime\n{access}\ndef f()->int: return 1"))]);
        assert!(inspect(&repo, LEAF, "f").is_err(), "accepted {access}");
    }
}

#[test]
fn path_access_is_scoped_to_the_imported_module() {
    let source = r#"import sys as runtime
def version():
    access = runtime
    return access.version
def f()->str:
    import os as access
    return access.path.sep
"#;
    inspect(&vfs(&[(LEAF, source)]), LEAF, "f").unwrap();
    let late = "def f()->str:\n    access = runtime\n    return access.path[0]\nimport sys as runtime";
    assert!(inspect(&vfs(&[(LEAF, late)]), LEAF, "f").is_err());
}

#[test]
fn local_shadow_does_not_inherit_standard_annotation_semantics() {
    for (module, member, suffix) in
        [("pathlib", "Path", ""), ("datetime", "datetime", ""), ("typing", "Optional", "[int]")]
    {
        for path in [format!("{module}.py"), format!("{module}/__init__.py")] {
            for (import, hint) in [
                (format!("from {module} import {member}"), member.to_owned()),
                (format!("import {module} as local"), format!("local.{member}")),
            ] {
                let src = format!("{import}\ndef f(x:{hint}{suffix})->int: return 1");
                let repo = vfs(&[(LEAF, &src), (&path, &format!("class {member}: pass"))]);
                assert!(inspect(&repo, LEAF, "f").is_err(), "accepted {path}: {src}");
                inspect(&vfs(&[(LEAF, &src), ("ops/pathlib.py", "class Path: pass")]), LEAF, "f").unwrap();
            }
        }
    }
}

#[test]
fn typed_reexports_follow_reachable_sources_and_stop_at_cycles() {
    let mut repo = vfs(&[
        (LEAF, "from .relay import Handle as T\ndef f(x:T)->int: return 1"),
        ("ops/relay.py", "from .base import File as Handle"),
        ("ops/base.py", "from pathlib import Path as File"),
    ]);
    let original = inspect(&repo, LEAF, "f").unwrap();
    assert_eq!(original.params[0].ty, Cell(TypeSpec::Blob));
    repo.add("ops/base.py", "from datetime import datetime as File");
    let changed = inspect(&repo, LEAF, "f").unwrap();
    assert_eq!(changed.params[0].ty, Cell(TypeSpec::Timestamp));
    assert_ne!(original.hash, changed.hash);
    repo.add("ops/base.py", "from .relay import Handle as File");
    assert!(inspect(&repo, LEAF, "f").is_err());
    repo.add("ops/base.py", "from pathlib import Path as File\nclass File: pass");
    assert!(inspect(&repo, LEAF, "f").is_err());
}

#[test]
fn relative_package_exports_are_resolved_without_accepting_missing_modules() {
    let mut repo = vfs(&[
        (LEAF, "from . import double\ndef f(x:int)->int: return double(x)"),
        ("ops/__init__.py", "from .base import twice as double"),
        ("ops/base.py", "def twice(x): return 2*x"),
    ]);
    let original = inspect(&repo, LEAF, "f").unwrap();
    repo.add("ops/base.py", "def twice(x): return x+x");
    assert_ne!(original.hash, inspect(&repo, LEAF, "f").unwrap().hash);
    repo.add("ops/__init__.py", "");
    assert!(inspect(&repo, LEAF, "f").is_err());
}

#[test]
fn sys_reexports_preserve_the_search_path_restriction() {
    for expression in [
        "from .relay import runtime as access\naccess.path.clear()",
        "from . import relay\nrelay.runtime.path.clear()",
        "def update():\n    from .relay import runtime\n    runtime.path.clear()",
        "from .relay import runtime\nother = runtime\nother.path.clear()",
    ] {
        let mut repo = vfs(&[
            (LEAF, &format!("{expression}\ndef f()->int: return 1")),
            ("ops/relay.py", "from .base import library as runtime"),
            ("ops/base.py", "import sys as library"),
        ]);
        let result = inspect(&repo, LEAF, "f");
        assert!(result.unwrap_err().to_string().contains("sys.path"), "{expression}");
        repo.add("ops/base.py", "import os as library");
        inspect(&repo, LEAF, "f").unwrap();
    }
}

#[test]
fn builtin_importers_cannot_be_accessed_as_attributes() {
    for expression in ["builtins.__import__", "getattr(builtins, '__import__')"] {
        let text = format!("import builtins\nload = {expression}\ndef f()->int: return 1");
        assert!(inspect(&vfs(&[(LEAF, &text)]), LEAF, "f").is_err(), "accepted {expression}");
    }
}
