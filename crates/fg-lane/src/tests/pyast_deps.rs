use crate::pyast_deps::op_key_for_path;
use std::fs;
use tempfile::TempDir;

#[test]
fn unrelated_edit_in_imported_lib_keeps_op_key_identical() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(
        root.join("lib.py"),
        "def used_helper(x: int) -> int:\n    return x + 1\n\ndef unused_helper(x: int) -> int:\n    return x * 2\n",
    )
    .unwrap();
    fs::write(
        root.join("ops.py"),
        "from lib import used_helper\n\ndef my_op(x: int) -> int:\n    return used_helper(x)\n",
    )
    .unwrap();

    let (k1, reached1) = op_key_for_path(&root.join("ops.py"), "my_op").unwrap();
    assert_eq!(reached1, vec!["lib.py:used_helper", "ops.py:my_op"]);

    fs::write(
        root.join("lib.py"),
        "def used_helper(x: int) -> int:\n    return x + 1\n\ndef unused_helper(x: int) -> int:\n    return x * 999\n",
    )
    .unwrap();

    let (k2, reached2) = op_key_for_path(&root.join("ops.py"), "my_op").unwrap();
    assert_eq!(k1, k2);
    assert_eq!(reached1, reached2);
}

#[test]
fn reached_edit_in_imported_lib_changes_op_key_and_lists_symbol() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(
        root.join("lib.py"),
        "SCALE = 2\n\ndef helper(x: int) -> int:\n    return x * SCALE\n\ndef other(x: int) -> int:\n    return x\n",
    )
    .unwrap();
    fs::write(
        root.join("ops.py"),
        "from .lib import helper as h\n\ndef my_op(x: int) -> int:\n    return h(x)\n",
    )
    .unwrap();

    let (k1, reached1) = op_key_for_path(&root.join("ops.py"), "my_op").unwrap();
    assert!(reached1.contains(&"lib.py:helper".to_string()));
    assert!(reached1.contains(&"lib.py:SCALE".to_string()));
    assert!(!reached1.contains(&"lib.py:other".to_string()));

    fs::write(
        root.join("lib.py"),
        "SCALE = 2\n\ndef helper(x: int) -> int:\n    return x * SCALE + 1\n\ndef other(x: int) -> int:\n    return x\n",
    )
    .unwrap();

    let (k2, _) = op_key_for_path(&root.join("ops.py"), "my_op").unwrap();
    assert_ne!(k1, k2);
}

#[test]
fn module_alias_import_walks_only_called_attribute() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(
        root.join("lib.py"),
        "def used(x: int) -> int:\n    return x + 1\n\ndef unused(x: int) -> int:\n    return x - 1\n",
    )
    .unwrap();
    fs::write(root.join("ops.py"), "import lib as l\n\ndef my_op(x: int) -> int:\n    return l.used(x)\n")
        .unwrap();

    let (k1, reached) = op_key_for_path(&root.join("ops.py"), "my_op").unwrap();
    assert_eq!(reached, vec!["lib.py:used", "ops.py:my_op"]);

    fs::write(
        root.join("lib.py"),
        "def used(x: int) -> int:\n    return x + 1\n\ndef unused(x: int) -> int:\n    return x - 999\n",
    )
    .unwrap();
    let (k2, _) = op_key_for_path(&root.join("ops.py"), "my_op").unwrap();
    assert_eq!(k1, k2);
}

#[test]
fn pep723_inline_script_deps_change_op_key() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(
        root.join("script.py"),
        "# /// script\n# dependencies = [\n#   \"numpy>=1.26\",\n# ]\n# ///\n\n\
         def my_op(x: int) -> int:\n    return x + 1\n",
    )
    .unwrap();
    let (k1, _) = op_key_for_path(&root.join("script.py"), "my_op").unwrap();

    fs::write(
        root.join("script.py"),
        "# /// script\n# dependencies = [\n#   \"numpy>=2.0\",\n# ]\n# ///\n\n\
         def my_op(x: int) -> int:\n    return x + 1\n",
    )
    .unwrap();
    let (k2, _) = op_key_for_path(&root.join("script.py"), "my_op").unwrap();
    assert_ne!(k1, k2);
}

#[test]
fn pep723_requires_python_and_tool_uv_change_op_key() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(
        root.join("script.py"),
        "# /// script\n# requires-python = \">=3.11\"\n# dependencies = [\"torch\"]\n# [tool.uv]\n# extra-index-url = [\"https://example.invalid/cu124\"]\n# ///\n\n\
         def my_op(x: int) -> int:\n    return x + 1\n",
    )
    .unwrap();
    let (k1, _) = op_key_for_path(&root.join("script.py"), "my_op").unwrap();

    fs::write(
        root.join("script.py"),
        "# /// script\n# requires-python = \">=3.12\"\n# dependencies = [\"torch\"]\n# [tool.uv]\n# extra-index-url = [\"https://example.invalid/cu124\"]\n# ///\n\n\
         def my_op(x: int) -> int:\n    return x + 1\n",
    )
    .unwrap();
    let (k2, _) = op_key_for_path(&root.join("script.py"), "my_op").unwrap();
    assert_ne!(k1, k2);

    fs::write(
        root.join("script.py"),
        "# /// script\n# requires-python = \">=3.12\"\n# dependencies = [\"torch\"]\n# [tool.uv]\n# extra-index-url = [\"https://example.invalid/cu126\"]\n# ///\n\n\
         def my_op(x: int) -> int:\n    return x + 1\n",
    )
    .unwrap();
    let (k3, _) = op_key_for_path(&root.join("script.py"), "my_op").unwrap();
    assert_ne!(k2, k3);
}

#[test]
fn pep723_ignores_ambient_uv_lock() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join("uv.lock"), "version = 1\n[[package]]\nname = \"numpy\"\nversion = \"1.26.4\"\n")
        .unwrap();
    fs::write(
        root.join("script.py"),
        "# /// script\n# dependencies = [\"numpy>=1.26\"]\n# ///\n\n\
         def my_op(x: int) -> int:\n    return x + 1\n",
    )
    .unwrap();
    let (k1, _) = op_key_for_path(&root.join("script.py"), "my_op").unwrap();

    fs::write(root.join("uv.lock"), "version = 1\n[[package]]\nname = \"numpy\"\nversion = \"2.0.0\"\n")
        .unwrap();
    let (k2, _) = op_key_for_path(&root.join("script.py"), "my_op").unwrap();
    assert_eq!(k1, k2);
}

#[test]
fn reformatting_and_moving_file_keeps_op_key_identical() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join("ops.py"), "def my_op(x: int, y: int) -> int:\n    return x + y\n").unwrap();
    let (k1, _) = op_key_for_path(&root.join("ops.py"), "my_op").unwrap();

    let nested = root.join("sub").join("deep");
    fs::create_dir_all(&nested).unwrap();
    fs::write(
        nested.join("moved_ops.py"),
        "# leading comment\ndef my_op(\n    x: int,\n    y: int\n) -> int:\n  # inline comment\n\n  return x+y  # trailing\n",
    )
    .unwrap();
    let (k2, _) = op_key_for_path(&nested.join("moved_ops.py"), "my_op").unwrap();
    assert_eq!(k1, k2, "reformatting whitespace/comments and moving file must keep fn_hash identical");
}

#[test]
fn uv_lock_package_version_change_updates_op_key() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join("uv.lock"), "version = 1\n[[package]]\nname = \"numpy\"\nversion = \"1.26.4\"\n")
        .unwrap();
    fs::write(root.join("ops.py"), "import numpy as np\n\ndef my_op(x: int) -> int:\n    return x + 1\n")
        .unwrap();
    let (k1, _) = op_key_for_path(&root.join("ops.py"), "my_op").unwrap();

    fs::write(root.join("uv.lock"), "version = 1\n[[package]]\nname = \"numpy\"\nversion = \"2.0.0\"\n")
        .unwrap();
    let (k2, _) = op_key_for_path(&root.join("ops.py"), "my_op").unwrap();
    assert_ne!(k1, k2, "changing reached uv.lock package version must invalidate fn_hash");
}
