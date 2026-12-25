//! Prune Rust ASTs, `Cargo.toml`, and `Cargo.lock` to runtime-affecting inputs.
mod docs;

use docs::item_attrs;
pub(super) use docs::{custom_derive, normalize_file};
use syn::{Attribute, Item};
use tl_core::{Hash, Map, Set, digest};
use toml::{Table, Value};

/// Package fields that reach compiled code only through `CARGO_PKG_*`.
const CARGO_METADATA: &[&str] = &[
    "description",
    "readme",
    "authors",
    "maintainers",
    "homepage",
    "documentation",
    "repository",
    "keywords",
    "categories",
    "license",
    "license-file",
    "metadata",
    "badges",
];

const STANDARD_MACROS: &[&str] = &[
    "vec",
    "format",
    "format_args",
    "write",
    "writeln",
    "print",
    "println",
    "eprint",
    "eprintln",
    "matches",
    "assert",
    "assert_eq",
    "assert_ne",
    "debug_assert",
    "debug_assert_eq",
    "debug_assert_ne",
    "panic",
    "todo",
    "unimplemented",
    "unreachable",
    "dbg",
    "env",
    "option_env",
    "concat",
    "stringify",
    "file",
    "line",
    "column",
    "module_path",
    "cfg",
    "compile_error",
    "is_x86_feature_detected",
];

const STANDARD_ATTRS: &[&str] = &[
    "path",
    "doc",
    "derive",
    "inline",
    "allow",
    "warn",
    "deny",
    "forbid",
    "expect",
    "must_use",
    "cold",
    "track_caller",
    "deprecated",
    "test",
    "ignore",
    "should_panic",
    "rustfmt",
    "clippy",
    "repr",
    "serde",
    "cfg",
    "automatically_derived",
    "non_exhaustive",
    "no_mangle",
    "export_name",
    "link_name",
    "target_feature",
    "default",
    "diagnostic",
];

pub(super) fn is_cfg_test(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg") && attr.parse_args::<syn::Ident>().is_ok_and(|id| id == "test")
    })
}

pub(super) fn is_cfg_test_item(item: &Item) -> bool {
    is_cfg_test(item_attrs(item))
}

pub(super) fn is_standard_macro(path: &syn::Path) -> bool {
    let segs: Vec<_> = path.segments.iter().map(|s| s.ident.to_string()).collect();
    let name = match segs.as_slice() {
        [single] => single.as_str(),
        [ns, single] if matches!(ns.as_str(), "std" | "core" | "alloc") => single.as_str(),
        _ => return false,
    };
    STANDARD_MACROS.contains(&name)
}

pub(super) fn is_standard_attr(path: &syn::Path) -> bool {
    path.segments.first().is_some_and(|s| STANDARD_ATTRS.contains(&s.ident.to_string().as_str()))
}

pub(super) fn prune_cargo_toml(effective: &mut Table, unified: bool) {
    for key in ["test", "bench", "example"] {
        effective.remove(key);
    }
    if unified {
        return;
    }
    effective.remove("dev-dependencies");
    if let Some(targets) = effective.get_mut("target").and_then(Value::as_table_mut) {
        for (_, cfg) in targets.iter_mut() {
            if let Some(table) = cfg.as_table_mut() {
                table.remove("dev-dependencies");
            }
        }
    }
}

/// Drops the descriptive fields of a crate whose code cannot observe them.
pub(super) fn prune_metadata(effective: &mut Table) {
    if let Some(pkg) = effective.get_mut("package").and_then(Value::as_table_mut) {
        for key in CARGO_METADATA {
            pkg.remove(*key);
        }
    }
}

/// Whether a macro can read package metadata: `env!("CARGO_PKG_NAME")`, also
/// as an argument of another macro.
pub(super) fn reads_metadata(mac: &syn::Macro) -> bool {
    mac.tokens.to_string().contains("CARGO_PKG_")
}

pub(super) fn declared_paths(cargo: &Value) -> impl Iterator<Item = &str> {
    let build = cargo.get("package").and_then(|p| p.get("build")?.as_str());
    let targets = ["lib", "bin", "example", "test", "bench"]
        .into_iter()
        .filter_map(|key| cargo.get(key))
        .flat_map(|v| v.as_array().map(Vec::as_slice).unwrap_or(std::slice::from_ref(v)))
        .filter_map(|target| target.get("path")?.as_str());
    build.into_iter().chain(targets)
}

pub(super) fn runtime_paths(cargo: &Value) -> impl Iterator<Item = &str> {
    let build = cargo.get("package").and_then(|p| p.get("build")?.as_str());
    let lib = cargo.get("lib").and_then(|target| target.get("path")?.as_str());
    build.into_iter().chain(lib)
}

pub(super) fn dependency_groups(cargo: &Value) -> impl Iterator<Item = &Table> {
    groups(cargo, &["dependencies", "build-dependencies"])
}

pub(super) fn dev_dependencies(cargo: &Value) -> impl Iterator<Item = (&String, &Value)> {
    groups(cargo, &["dev-dependencies"]).flatten()
}

fn groups<'a>(cargo: &'a Value, keys: &'static [&'static str]) -> impl Iterator<Item = &'a Table> {
    let targets = cargo.get("target").and_then(Value::as_table).into_iter().flat_map(|t| t.values());
    let sections = std::iter::once(cargo).chain(targets);
    sections.flat_map(|section| keys.iter().filter_map(|key| section.get(key)?.as_table()))
}

/// Whether Cargo adds the features that tests ask for to every build, as its
/// first resolver does. `root` is the manifest of the workspace or package.
pub(super) fn unifies(root: &Value) -> bool {
    let resolver = |key: &str| root.get(key)?.get("resolver")?.as_str();
    let edition = |key: &str| {
        let edition = root.get(key)?.get("edition")?;
        edition.as_str().or_else(|| root.get("workspace")?.get("package")?.get("edition")?.as_str())
    };
    match resolver("workspace").or_else(|| resolver("package")) {
        Some(version) => version == "1",
        None => !edition("package").is_some_and(|edition| edition >= "2021"),
    }
}

pub(super) fn inherits(value: &Value) -> bool {
    value.get("workspace").and_then(Value::as_bool) == Some(true)
}

/// Filter `Cargo.lock` to the transitive closure of non-dev dependencies.
/// Falls back to hashing all packages if none of the root/direct names resolve.
pub(super) fn cargo_lock_hash(lock: &Value, root_crates: &Set<String>, direct_deps: &Set<String>) -> Hash {
    let mut header = Table::new();
    if let Some(root) = lock.as_table() {
        for (k, v) in root {
            if k != "package" && k != "patch" {
                header.insert(k.clone(), v.clone());
            }
        }
    }
    let header_str = Value::Table(header).to_string();
    let Some(entries) = lock.get("package").and_then(Value::as_array) else {
        return digest("cargo-lock", [header_str]);
    };
    if entries.is_empty() {
        return digest("cargo-lock", [header_str]);
    }
    let mut by_name = Map::<&str, Vec<usize>>::new();
    for (idx, pkg) in entries.iter().enumerate() {
        if let Some(name) = pkg.get("name").and_then(Value::as_str) {
            by_name.entry(name).or_default().push(idx);
        }
    }
    // Cargo.lock mixes dev-dependencies into the dependency array of a root
    // package. Only the names that its library builds with count.
    let mut selected = Set::new();
    for name in root_crates {
        if let Some(indices) = by_name.get(name.as_str()) {
            selected.extend(indices.iter().copied());
        }
    }
    let mut queue = Set::new();
    for name in direct_deps {
        if let Some(indices) = by_name.get(name.as_str()) {
            queue.extend(indices.iter().copied());
        }
    }
    if selected.is_empty() && queue.is_empty() {
        let mut all: Vec<String> = entries.iter().map(ToString::to_string).collect();
        all.sort_unstable();
        return digest("cargo-lock", std::iter::once(header_str).chain(all));
    }
    while let Some(idx) = queue.pop_first() {
        if !selected.insert(idx) {
            continue;
        }
        if let Some(deps) = entries[idx].get("dependencies").and_then(Value::as_array) {
            for dep in deps.iter().filter_map(Value::as_str) {
                if let Some(name) = dep.split_whitespace().next()
                    && let Some(next) = by_name.get(name)
                {
                    queue.extend(next.iter().copied());
                }
            }
        }
    }
    let direct = |dep: &Value| {
        dep.as_str().and_then(|s| s.split_whitespace().next()).is_none_or(|name| direct_deps.contains(name))
    };
    let mut pkg_strings: Vec<String> = selected
        .into_iter()
        .map(|i| {
            let mut entry = entries[i].clone();
            if entry.get("name").and_then(Value::as_str).is_some_and(|name| root_crates.contains(name))
                && let Some(deps) = entry.get_mut("dependencies").and_then(Value::as_array_mut)
            {
                deps.retain(direct);
            }
            entry.to_string()
        })
        .collect();
    pkg_strings.sort_unstable();
    digest("cargo-lock", std::iter::once(header_str).chain(pkg_strings))
}
