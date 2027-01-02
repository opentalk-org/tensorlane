//! Commands that serve until a signal ends them. `tl` brings the servers.
use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

use tl_api::Visitors;
use tl_core::{Result, invalid, runtime};

use crate::{Discovered, LocalHost, ServerSetup, Service, discover, settings::selected};

/// Serve one project, or with `scan` those below a directory.
pub(crate) async fn workbench(
    host: &Arc<dyn LocalHost>,
    (store, branch): (Option<String>, Option<String>),
    listen: SocketAddr,
    scan: Option<PathBuf>,
    view: Option<&Path>,
    visitors: Visitors,
    json: bool,
) -> Result<u8> {
    visitors.access()?;
    let (projects, view) = match &scan {
        Some(dir) => {
            let (projects, truncated) = discover(dir, store, branch)?;
            if projects.is_empty() {
                return Err(invalid(format!("no folder below {} has a tl.toml", dir.display())));
            }
            if truncated {
                eprintln!("The scan stopped at its limits, so some projects may be missing.");
            }
            (projects, None)
        }
        None => {
            let project = selected(store, branch)?.local("tl ui")?;
            let view = view.map(|view| inside(&project.root, view)).transpose()?;
            let crate::LocalProject { name, root, store, branch, bucket } = project;
            (vec![Discovered { name, root, store: bucket.is_none().then_some(store), bucket, branch }], view)
        }
    };
    host.serve(Service::Workbench { projects, scan, listen, view, visitors }, json).await
}

/// How the Workbench names a page of the project, or one elsewhere on this machine.
fn inside(root: &Path, path: &Path) -> Result<String> {
    let missing = |_| invalid(format!("view file not found: {}", path.display()));
    let view = root.join(path).canonicalize().map_err(missing)?;
    if !fs::metadata(&view).map_err(runtime)?.is_file() {
        return Err(invalid(format!("view path must be a regular file: {}", path.display())));
    }
    let root = root.canonicalize().map_err(runtime)?;
    let name = view.strip_prefix(&root).unwrap_or(&view).to_str();
    name.map(str::to_owned).ok_or_else(|| invalid("view path must be valid UTF-8"))
}

pub(crate) async fn server(
    host: &Arc<dyn LocalHost>,
    setup: ServerSetup,
    listen: Option<SocketAddr>,
    json: bool,
) -> Result<u8> {
    host.serve(Service::Server { setup, listen }, json).await
}

/// Work for the server that a credential names.
pub(crate) async fn join(
    host: &Arc<dyn LocalHost>,
    file: &Path,
    server: Option<&str>,
    json: bool,
) -> Result<u8> {
    let join = crate::auth::join(file, server)?;
    host.serve(Service::Node { join }, json).await
}

/// Change the node that already runs here.
pub(crate) async fn tune(
    host: &Arc<dyn LocalHost>,
    scale: Option<String>,
    drain: bool,
    json: bool,
) -> Result<u8> {
    host.serve(Service::Tune { scale, drain }, json).await
}

#[test]
fn a_view_is_a_file_named_from_the_project() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("views")).unwrap();
    fs::write(dir.path().join("views/eval.html"), "<p>").unwrap();
    assert_eq!(inside(dir.path(), Path::new("views/eval.html")).unwrap(), "views/eval.html");
    assert!(inside(dir.path(), Path::new("views")).is_err());
    assert!(inside(dir.path(), Path::new("views/other.html")).is_err());
}
