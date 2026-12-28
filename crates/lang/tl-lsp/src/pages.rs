//! The apps and views a version offers: `tensorlane/apps` lists `[app.*]` of
//! its tl.toml, `tensorlane/views` its `views/*.html`,
//! `tensorlane/types` the row types of a client language, and
//! `tensorlane/source` reads a view. They come from the files alone, so a
//! page still opens while the pipelines beside it do not compile.
use serde_json::{Value, json};
use tl_core::{Result, invalid};
use tl_source::Vfs;

const VIEW_LIMIT: u64 = 8 << 20;

fn view(path: &str) -> bool {
    path.strip_prefix("views/")
        .and_then(|name| name.strip_suffix(".html"))
        .is_some_and(|name| !name.is_empty() && !name.contains('/'))
}

/// Whether a request is answered without compiling the project.
pub fn plain(method: &str, path: &str) -> bool {
    matches!(method, "tensorlane/apps" | "tensorlane/types" | "tensorlane/views")
        || (method == "tensorlane/source" && view(path))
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
    if method == "tensorlane/views" {
        let mut views = vfs.paths();
        views.retain(|path| view(path));
        views.sort();
        return Ok(json!(views));
    }
    if vfs.size(path)? > VIEW_LIMIT {
        return Err(invalid(format!("{path} is larger than 8 MiB")));
    }
    Ok(Value::String(vfs.text(path)?))
}
