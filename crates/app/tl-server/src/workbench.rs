//! The static files of the Workbench. They need no token, because they hold no data. A browser keeps them, and
//! asks each time whether they changed.
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use futures::{Stream, stream};
use hyper::header::HeaderValue;
use hyper::{Method, Request, Response};
use rustix::fs::{CWD, FileType, Mode, OFlags, fstat, openat};
use tl_core::{Error, Result, runtime};

use crate::http::{Body, decode, plain, streamed};
use crate::server::Server;

const RULES: &str = "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; \
    style-src 'self' 'unsafe-inline'; img-src data: blob:; media-src 'self' blob:; frame-ancestors 'none'; \
    base-uri 'none'";
const POLICY: HeaderValue = HeaderValue::from_static(RULES);
/// The frame for pages that a project defines. It has no origin, so its scripts reach nothing of ours.
const FRAME: &str = "/workbench/views/custom/frame.html";
const FRAME_POLICY: HeaderValue = HeaderValue::from_static(
    "sandbox allow-scripts; frame-ancestors 'self'; base-uri 'none'; default-src 'none'; \
     script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; media-src blob:",
);
/// Of a file, read at once.
const PART: u64 = 256 << 10;

#[derive(Clone, Copy)]
struct Embedded {
    /// By path, in order.
    files: &'static [(&'static str, &'static [u8])],
    /// Changes with any of them.
    tag: &'static str,
}

/// Where the files are. The first page is `index.html` or `workbench/index.html`.
#[derive(Clone)]
enum Place {
    /// A build has them all in `root`, and its source has the others elsewhere.
    Disk {
        root: PathBuf,
        /// Answers below `/workbench/sdk/`.
        sdk: Option<PathBuf>,
        /// Has the `/highlights.scm` of the editors.
        grammar: Option<PathBuf>,
    },
    /// This program has them.
    Embedded(Embedded),
}

/// The files of the Workbench, and what its page may do here.
#[derive(Clone)]
pub struct Assets {
    place: Place,
    /// The first page lists the projects, even if there is only one.
    pub lists: bool,
    /// The host runs the apps of its projects on ports of their own, which the page then shows in frames.
    pub apps: bool,
}

fn kind(name: &str) -> Option<&'static str> {
    Some(match name.rsplit_once('.')?.1 {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "scm" => "text/plain; charset=utf-8",
        "json" | "map" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "wasm" => "application/wasm",
        "woff2" => "font/woff2",
        _ => return None,
    })
}

enum Content {
    /// An open file, which nobody can replace any more.
    File(File),
    Embedded(&'static [u8]),
}

struct Found {
    kind: &'static str,
    content: Content,
    size: u64,
    /// Changes with the content.
    tag: String,
}

/// A file below `root`. Each part is opened by itself and never through a link, so there is no path that leads
/// anywhere else, even if somebody changes the directory meanwhile.
fn open(root: &Path, path: &str) -> Result<Option<Found>> {
    let safe = |part: &str| !part.is_empty() && !part.starts_with('.') && !part.contains(['\\', '\0']);
    let Some(kind) = kind(path).filter(|_| path.split('/').all(safe)) else { return Ok(None) };
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK;
    // Only the operator names the root, which may be a link.
    let mut at = openat(CWD, root, flags | OFlags::DIRECTORY, Mode::empty()).map_err(runtime)?;
    for part in path.split('/') {
        let Ok(next) = openat(&at, part, flags | OFlags::NOFOLLOW, Mode::empty()) else { return Ok(None) };
        at = next;
    }
    let stat = fstat(&at).map_err(runtime)?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        return Ok(None);
    }
    let size = u64::try_from(stat.st_size).map_err(runtime)?;
    let tag = format!("\"{:x}-{:x}-{:x}.{:x}\"", stat.st_ino, size, stat.st_mtime, stat.st_mtime_nsec);
    Ok(Some(Found { kind, content: Content::File(at.into()), size, tag }))
}

/// The first `size` bytes of a file, a part at a time.
fn parts(file: File, size: u64) -> impl Stream<Item = Result<Bytes>> {
    stream::try_unfold(file.take(size), |mut file| async move {
        let read = move || {
            let mut part = Vec::new();
            file.by_ref().take(PART).read_to_end(&mut part).map_err(runtime)?;
            Ok::<_, Error>((!part.is_empty()).then(|| (Bytes::from(part), file)))
        };
        tokio::task::spawn_blocking(read).await.map_err(runtime)?
    })
}

impl Embedded {
    fn open(self, path: &str) -> Option<Found> {
        let kind = kind(path)?;
        let at = self.files.binary_search_by_key(&path, |(name, _)| name).ok()?;
        let bytes = self.files[at].1;
        Some(Found {
            kind,
            content: Content::Embedded(bytes),
            size: bytes.len() as u64,
            tag: self.tag.to_owned(),
        })
    }
}

impl Place {
    fn open(&self, path: &str) -> Result<Option<Found>> {
        let (root, sdk, grammar) = match self {
            Self::Embedded(files) => return Ok(files.open(path)),
            Self::Disk { root, sdk, grammar } => (root, sdk, grammar),
        };
        match (path.strip_prefix("workbench/sdk/"), sdk, grammar) {
            (Some(rest), Some(sdk), _) => open(sdk, rest),
            (_, _, Some(grammar)) if path == "highlights.scm" => open(grammar, path),
            _ => open(root, path),
        }
    }
}

/// What a page may load. With apps also frames of other ports of this machine, under the name that the browser
/// used for it.
fn policy(apps: bool, host: Option<&str>) -> HeaderValue {
    if !apps {
        return POLICY;
    }
    let mut sources = String::from("'self' http://localhost:* http://127.0.0.1:*");
    let name = host.map(|host| match host.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => name,
        _ => host,
    });
    // Anything else could end this directive and start another.
    let plain = |name: &&str| {
        // The only address of version 6 at which this machine runs apps.
        *name == "[::1]"
            || !name.is_empty()
                && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || b".-".contains(&byte))
    };
    if let Some(name) = name.filter(plain) {
        sources.push_str(&format!(" http://{name}:*"));
    }
    let policy = format!("{RULES}; frame-src {sources}; connect-src {sources}");
    HeaderValue::try_from(policy).unwrap_or(POLICY)
}

impl Assets {
    /// The Workbench of a checkout: its build if there is one, or else its source.
    pub fn of(ui: &Path) -> Self {
        let built = ui.join("dist");
        let place = if built.is_dir() {
            Place::Disk { root: built, sdk: None, grammar: None }
        } else {
            let beside = |path| ui.parent().map(|repository| repository.join(path));
            Place::Disk {
                root: ui.to_owned(),
                sdk: beside("sdks/js"),
                grammar: beside("editors/tree-sitter-tlane/queries"),
            }
        };
        Self { place, lists: false, apps: false }
    }

    /// A Workbench inside this program. `files` are sorted by the path that serves them, and `etag` is a quoted tag
    /// that changes with any of them.
    pub fn embedded(files: &'static [(&'static str, &'static [u8])], etag: &'static str) -> Self {
        assert!(files.is_sorted_by(|(a, _), (b, _)| a < b), "embedded files are not in order");
        Self { place: Place::Embedded(Embedded { files, tag: etag }), lists: false, apps: false }
    }

    /// Whether there is a first page to serve.
    pub fn has_page(&self) -> bool {
        matches!(self.find("index.html"), Ok(Some(_)))
    }

    /// A file by its path, without holding up other requests while a disk works.
    async fn look(self, path: String) -> Result<Option<Found>> {
        match self.place {
            Place::Embedded(_) => self.find(&path),
            Place::Disk { .. } => {
                tokio::task::spawn_blocking(move || self.find(&path)).await.map_err(runtime)?
            }
        }
    }

    fn find(&self, path: &str) -> Result<Option<Found>> {
        if path.is_empty() || path == "index.html" {
            return match self.place.open("index.html")? {
                None => self.place.open("workbench/index.html"),
                found => Ok(found),
            };
        }
        self.place.open(path)
    }
}

impl Server {
    /// Any path that is no route of the API.
    pub(crate) async fn page<B>(&self, request: &Request<B>, path: &str) -> Response<Body> {
        // The connection leaves out the body of an answer to HEAD.
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            return plain(405, "text/plain", "expected GET or HEAD");
        }
        if path == "/mode.json" {
            return crate::http::json(200, &self.mode());
        }
        let host = request.headers().get("host").and_then(|host| host.to_str().ok()).map(str::to_owned);
        let (Some(assets), Some(name)) = (self.assets.clone(), decode(path)) else {
            return plain(404, "text/plain", "");
        };
        let apps = assets.apps;
        let file = name.trim_start_matches('/').to_owned();
        // Twice the slash is another path, not another way to write this one.
        if name.len() != file.len() + 1 {
            return plain(404, "text/plain", "");
        }
        match assets.look(file).await {
            Ok(Some(found)) => {
                let (tag, size) = (found.tag.parse::<HeaderValue>(), found.size);
                let known = request.headers().get("if-none-match").zip(tag.as_ref().ok());
                let same = known.is_some_and(|(known, tag)| known == tag);
                let mut response = match found.content {
                    _ if same => plain(304, found.kind, ""),
                    Content::File(file) => streamed(found.kind, parts(file, size)),
                    Content::Embedded(bytes) => plain(200, found.kind, bytes),
                };
                let headers = response.headers_mut();
                if !same {
                    headers.insert("content-length", size.into());
                }
                headers.insert("cache-control", HeaderValue::from_static("no-cache"));
                headers.extend(tag.ok().map(|tag| (hyper::header::ETAG, tag)));
                let policy = if name == FRAME { FRAME_POLICY } else { policy(apps, host.as_deref()) };
                headers.insert("content-security-policy", policy);
                response
            }
            Ok(None) => plain(404, "text/plain", ""),
            Err(_) => plain(500, "text/plain", "the files of the Workbench cannot be read"),
        }
    }

    /// How the page should start. It names a project only if its visitors need no token.
    fn mode(&self) -> serde_json::Value {
        let mut mode = serde_json::json!({
            "hosted": self.visitors.is_none(),
            "branch": "main",
            "projects": true,
        });
        if self.assets.as_ref().is_some_and(|assets| assets.apps) {
            mode["apps"] = true.into();
        }
        if self.visitors.is_some()
            && let [only] = self.projects.all().as_slice()
        {
            let only = &only.slot;
            mode["projects"] = self.assets.as_ref().is_some_and(|assets| assets.lists).into();
            mode["project"] = only.name().into();
            mode["branch"] = only.branch().into();
        }
        mode
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_may_show_apps_of_this_machine_only_where_it_runs_them() {
        let said = |apps, host| policy(apps, host).to_str().unwrap().to_owned();
        assert!(!said(false, Some("localhost:80")).contains("frame-src"));
        assert!(said(true, Some("127.0.0.1:80")).contains("frame-src 'self' http://localhost:*"));
        assert!(said(true, Some("tl.lan:80")).contains(" http://tl.lan:*"));
        assert!(said(true, Some("[::1]:80")).contains(" http://[::1]:*;"));
        assert!(!FRAME_POLICY.to_str().unwrap().contains("http"), "a page of a project reaches nothing");
        for bad in ["evil; script-src *", "a b", "*", "[::2]:80", "[::1];x", ""] {
            assert_eq!(said(true, Some(bad)), said(true, None), "{bad}");
        }
    }
}
