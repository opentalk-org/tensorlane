//! What is remembered of a manifest or a lock gives the hash that reading it anew gives.
use super::vfs;
use crate::{Hash, Map, Set, Sources, digest, inspect, inspect_in};
use toml::{Table, Value};

const PROJECT: &str = "[project]\nname='app'\ndependencies=['alpha[fast]']\n[tool.deptry.package_module_name_map]\nrenamed-lib='other'\nmany=['one', 'two']\n";
const LOCK: &str = "version=1
revision=3
[[package]]
name='app'
version='0.1'
source={ROOT}
dependencies=[{name='alpha', extra=['fast']}, {name='renamed-lib'}]
[package.optional-dependencies]
tools=[{name='many'}]
[[package]]
name='alpha'
version='1.0'
dependencies=[{name='shared-base'}]
[package.optional-dependencies]
fast=[{name='beta'}]
slow=[{name='gamma'}]
[[package]]
name='beta'
version='2.0'
dependencies=[{name='alpha'}]
[[package]]
name='gamma'
version='3.0'
[[package]]
name='shared-base'
version='1.0'
[[package]]
name='shared-base'
version='2.0'
[[package]]
name='renamed-lib'
version='4.0'
[[package]]
name='many'
version='5.0'
";

/// The definition of a lock's hash, with nothing prepared: the header and the reached packages.
fn defined(lock: &Value, aliases: &[(&str, &[&str])], reached: &[&str]) -> Hash {
    let header = lock.as_table().unwrap().iter().filter(|(key, _)| *key != "package");
    let header = Value::Table(header.map(|(k, v)| (k.clone(), v.clone())).collect::<Table>()).to_string();
    if reached.is_empty() {
        return digest("uv-lock", [header]);
    }
    let packages = lock["package"].as_array().unwrap();
    let name = |package: &Value| package["name"].as_str().unwrap().to_owned();
    let list =
        |value: Option<&Value>| value.and_then(Value::as_array).cloned().unwrap_or_default().into_iter();
    let extras = |package: &Value| {
        package.get("optional-dependencies").and_then(Value::as_table).cloned().unwrap_or_default()
    };
    let mut asked = Map::<String, Set<String>>::new();
    for package in packages {
        let optional = extras(package).into_iter().flat_map(|(_, deps)| deps.as_array().cloned().unwrap());
        for dep in list(package.get("dependencies")).chain(optional) {
            let names = list(dep.get("extra")).map(|extra| extra.as_str().unwrap().to_owned());
            asked.entry(name(&dep)).or_default().extend(names);
        }
    }
    let imports = |package: &Value| {
        let name = name(package);
        let mapped = aliases.iter().find(|(dist, _)| *dist == name);
        mapped.map_or_else(
            || vec![name.replace('-', "_")],
            |(_, names)| names.iter().map(|n| (*n).to_owned()).collect(),
        )
    };
    let offers = |import: &str| -> Vec<String> {
        packages.iter().filter(|p| imports(p).iter().any(|name| name == import)).map(name).collect()
    };
    let mut pending = reached.iter().flat_map(|import| offers(import)).collect::<Vec<_>>();
    if reached.iter().any(|import| offers(import).is_empty()) {
        let own = packages.iter().filter(|p| {
            p.get("source")
                .and_then(|s| s.get("virtual").or(s.get("editable")))
                .is_some_and(|path| path.as_str() == Some("."))
        });
        pending = own.map(name).collect();
        if pending.is_empty() {
            pending = packages.iter().map(name).collect();
        }
    }
    let mut selected = Set::new();
    while let Some(next) = pending.pop() {
        if !selected.insert(next.clone()) {
            continue;
        }
        for package in packages.iter().filter(|package| name(package) == next) {
            pending.extend(list(package.get("dependencies")).map(|dep| name(&dep)));
            for (extra, deps) in extras(package) {
                if asked.get(&next).is_some_and(|asked| asked.contains(&extra)) {
                    pending.extend(list(Some(&deps)).map(|dep| name(&dep)));
                }
            }
        }
    }
    let mut chosen = packages
        .iter()
        .filter(|package| selected.contains(&name(package)))
        .map(Value::to_string)
        .collect::<Vec<_>>();
    chosen.sort_unstable();
    digest("uv-lock", std::iter::once(header).chain(chosen))
}

#[test]
fn a_prepared_lock_hashes_as_its_packages_do() {
    let aliases: &[(&str, &[&str])] = &[("renamed-lib", &["other"]), ("many", &["one", "two"])];
    for root in ["{virtual='.'}", "{editable='.'}", "{registry='r'}"] {
        let text = LOCK.replace("{ROOT}", root);
        let repo = vfs(&[("pyproject.toml", PROJECT), ("uv.lock", &text)]);
        let sources = Sources::new(&repo).unwrap();
        let (lock, project) = (sources.toml("uv.lock").unwrap(), sources.toml("pyproject.toml").unwrap());
        for (metadata, aliases) in [(None, &[][..]), (Some(project), aliases)] {
            let env =
                crate::pylock::Environment::new("uv.lock", sources.pylock("uv.lock").unwrap(), metadata)
                    .unwrap();
            for reached in [
                &[][..],
                &["alpha"],
                &["beta"],
                &["gamma"],
                &["shared_base"],
                &["other"],
                &["renamed_lib"],
                &["two", "gamma"],
                &["many"],
                &["app"],
                &["unknown"],
                &["alpha", "unknown"],
            ] {
                let names = reached.iter().map(|name| (*name).to_owned()).collect();
                assert_eq!(env.hash(&names), defined(lock, aliases, reached), "{root} {reached:?}");
            }
        }
    }
}

#[test]
fn operations_of_one_snapshot_hash_as_each_does_alone() {
    let lock = LOCK.replace("{ROOT}", "{virtual='.'}");
    let mut repo = vfs(&[
        ("pyproject.toml", PROJECT),
        ("uv.lock", &lock),
        ("ops/shared.py", "import alpha\nRATES = {}\nRATES.update(a=1)\ndef rate(): return RATES['a']"),
        (
            "ops/one.py",
            "import other\nfrom ops.shared import rate\ndef f(x:int)->int: return other.g(x) * rate()\ndef g(x:int)->int: return x",
        ),
        (
            "ops/two.py",
            "import two, gamma\nfrom ops import shared\ndef f(x:int)->int: return two.g(gamma.g(x)) + shared.rate()",
        ),
        (
            "ops/script.py",
            "# /// script\n# dependencies=['alpha']\n# ///\nimport alpha\ndef f(x:int)->int: return alpha.g(x)",
        ),
        ("ops/script.py.lock", "version=1\n[[package]]\nname='alpha'\nversion='9'"),
    ]);
    let ops = [("ops/one.py", "f"), ("ops/one.py", "g"), ("ops/two.py", "f"), ("ops/script.py", "f")];
    let mut before = Vec::new();
    for change in [None, Some(("uv.lock", lock.replace("version='3.0'", "version='3.1'")))] {
        if let Some((path, text)) = change {
            repo.add(path, text);
        }
        let sources = Sources::new(&repo).unwrap();
        let mut hashes = Vec::new();
        for (file, name) in ops.iter().chain(ops.iter().rev()) {
            let (shared, alone) =
                (inspect_in(&sources, file, name).unwrap(), inspect(&repo, file, name).unwrap());
            assert_eq!(shared.hash, alone.hash, "{file} {name}");
            assert_eq!(shared.source.packages, alone.source.packages, "{file} {name}");
            hashes.push(shared.hash);
        }
        if !before.is_empty() {
            let changed = std::iter::zip(&before, &hashes).take(ops.len()).map(|(a, b)| a != b);
            assert_eq!(changed.collect::<Vec<_>>(), [false, false, true, false]);
        }
        before = hashes;
    }
}

#[test]
fn the_first_package_with_an_invalid_alias_is_reported() {
    let error = |names: [&str; 2]| {
        let packages = names.map(|name| format!("[[package]]\nname='{name}'\nversion='1'\n")).concat();
        let repo = vfs(&[
            ("ops.py", "import numpy\ndef f(x: int) -> int: return x\n"),
            ("pyproject.toml", "[tool.deptry.package_module_name_map]\nalpha=1\nbeta=2\n"),
            ("uv.lock", &format!("version=1\n{packages}")),
        ]);
        inspect(&repo, "ops.py", "f").unwrap_err().to_string()
    };
    assert!(error(["alpha", "beta"]).contains("invalid import name for alpha"));
    assert!(error(["beta", "alpha"]).contains("invalid import name for beta"));
}
