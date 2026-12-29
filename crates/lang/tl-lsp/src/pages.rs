//! What a version offers from its files alone, so a page still opens while the
//! pipelines beside it do not compile: `tensorlane/files` lists its sources,
//! `tensorlane/apps` the `[app.*]` of its tl.toml, `tensorlane/views` its
//! `views/*.html`, `tensorlane/types` the row types of a client language, and
//! `tensorlane/source` reads a source, view, or a manifest or lock at the root of the
//! project or a dependency, and never anything else: a snapshot may hold keys and
//! data, whether it compiles or not.
use serde_json::{Value, json};
use tl_core::{Error, Result, invalid};
use tl_source::{Vfs, mount};

/// The largest file that `tensorlane/source` reads.
pub const TEXT_LIMIT: u64 = 8 << 20;
const SOURCES: [&str; 4] = [".py", ".pyi", ".rs", ".tlane"];
/// By their whole names, since any other TOML file may hold secrets.
const MANIFESTS: [&str; 6] = ["tl.toml", "tl.lock", "pyproject.toml", "uv.lock", "Cargo.toml", "Cargo.lock"];

/// Whether a file is code, by its name.
pub fn is_source(path: &str) -> bool {
    SOURCES.iter().any(|suffix| path.ends_with(suffix))
}

/// Whether compiling may read a file, by its name. Packages have manifests in any directory.
pub fn is_compiled(path: &str) -> bool {
    is_source(path) || MANIFESTS.contains(&path.rsplit('/').next().unwrap_or(path))
}

/// Only at the root of the project or of a mounted dependency: elsewhere such a name may be anything.
fn manifest(path: &str) -> bool {
    MANIFESTS.contains(&&path[mount(path).len()..])
}

fn view(path: &str) -> bool {
    path.strip_prefix("views/")
        .and_then(|name| name.strip_suffix(".html"))
        .is_some_and(|name| !name.is_empty() && !name.contains('/'))
}

/// The file a request is about. `tensorlane/source` may name it in its parameters, whatever document asks.
pub fn subject<'a>(method: &str, path: &'a str, params: &'a Value) -> &'a str {
    let named = params["path"].as_str().filter(|named| method == "tensorlane/source" && !named.is_empty());
    named.unwrap_or(path)
}

/// Whether a request is answered without compiling the project.
pub fn plain(method: &str) -> bool {
    matches!(
        method,
        "tensorlane/apps"
            | "tensorlane/files"
            | "tensorlane/source"
            | "tensorlane/types"
            | "tensorlane/views"
    )
}

pub(super) fn refused() -> Error {
    invalid("expected a source, view, manifest or lock file")
}

pub(super) fn answer(vfs: &dyn Vfs, method: &str, path: &str, params: &Value) -> Result<Value> {
    if method == "tensorlane/types" {
        let language = params["language"].as_str().unwrap_or_default();
        return Ok(Value::String(tl_lang::row_types(vfs, language)?));
    }
    if method == "tensorlane/apps" {
        let apps = tl_lang::project_manifest(vfs, None)?.app;
        return Ok(apps
            .into_iter()
            .map(|(name, app)| {
                let mut app = json!(app);
                app["name"] = json!(name);
                app
            })
            .collect());
    }
    if matches!(method, "tensorlane/files" | "tensorlane/views") {
        let mut files = vfs.paths();
        files.retain(|path| if method == "tensorlane/files" { is_source(path) } else { view(path) });
        files.sort();
        return Ok(json!(files));
    }
    if !(is_source(path) || view(path) || manifest(path)) {
        return Err(refused());
    }
    // Asking for the size first would read the file twice in a snapshot that does not know it.
    let text = vfs.text(path)?;
    if text.len() as u64 > TEXT_LIMIT {
        return Err(invalid(format!("{path} is larger than 8 MiB")));
    }
    Ok(Value::String(text))
}
