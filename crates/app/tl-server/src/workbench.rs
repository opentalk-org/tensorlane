//! The static files of the Workbench. They need no token, because they hold no data. A browser keeps them, and
//! asks each time whether they changed.
use std::fs::File;
use std::io::Read;
use std::path::PathBuf;

use bytes::Bytes;
use futures::{Stream, stream};
use hyper::header::HeaderValue;
use hyper::{Method, Request, Response};
use rustix::fs::{CWD, FileType, Mode, OFlags, fstat, openat};
use tl_core::{Error, Result, runtime};

use crate::http::{Body, decode, plain, streamed};
use crate::server::Server;

const POLICY: HeaderValue = HeaderValue::from_static(
    "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; \
     img-src data: blob:; media-src 'self' blob:; frame-ancestors 'none'; base-uri 'none'",
);
/// The frame for pages that a project defines. It has no origin, so its scripts reach nothing of ours.
const FRAME: &str = "/workbench/views/custom/frame.html";
const FRAME_POLICY: HeaderValue = HeaderValue::from_static(
    "sandbox allow-scripts; frame-ancestors 'self'; base-uri 'none'; default-src 'none'; \
     script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; media-src blob:",
);
/// Of a file, read at once.
const PART: u64 = 256 << 10;

/// Where the files are. A build has them all in `root`, and its source has the SDK elsewhere.
#[derive(Clone, Debug)]
pub struct Assets {
    /// The first page is `index.html` or `workbench/index.html` in here.
    pub root: PathBuf,
    /// Answers below `/workbench/sdk/`.
    pub sdk: Option<PathBuf>,
    /// Has the `/highlights.scm` of the editors.
    pub grammar: Option<PathBuf>,
    /// The first page lists the projects, even if there is only one.
    pub lists: bool,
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

/// An open file, which nobody can replace any more.
struct Found {
    kind: &'static str,
    file: File,
    size: u64,
    /// Changes with the content.
    tag: String,
}

/// A file below `root`. Each part is opened by itself and never through a link, so there is no path that leads
/// anywhere else, even if somebody changes the directory meanwhile.
fn open(root: &PathBuf, path: &str) -> Result<Option<Found>> {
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
    Ok(Some(Found { kind, file: at.into(), size, tag }))
}

impl Found {
    /// The content, a part at a time.
    fn parts(self) -> impl Stream<Item = Result<Bytes>> {
        stream::try_unfold(self.file.take(self.size), |mut file| async move {
            let read = move || {
                let mut part = Vec::new();
                file.by_ref().take(PART).read_to_end(&mut part).map_err(runtime)?;
                Ok::<_, Error>((!part.is_empty()).then(|| (Bytes::from(part), file)))
            };
            tokio::task::spawn_blocking(read).await.map_err(runtime)?
        })
    }
}

impl Assets {
    fn find(&self, path: &str) -> Result<Option<Found>> {
        if path.is_empty() || path == "index.html" {
            return match open(&self.root, "index.html")? {
                None => open(&self.root, "workbench/index.html"),
                found => Ok(found),
            };
        }
        match (path.strip_prefix("workbench/sdk/"), &self.sdk, &self.grammar) {
            (Some(rest), Some(sdk), _) => open(sdk, rest),
            (_, _, Some(grammar)) if path == "highlights.scm" => open(grammar, path),
            _ => open(&self.root, path),
        }
    }
}

impl Server {
    /// Any path that is no route of the API.
    pub(crate) async fn page<B>(&self, request: &Request<B>, path: &str) -> Response<Body> {
        if request.method() != Method::GET {
            return plain(405, "text/plain", "expected GET");
        }
        if path == "/mode.json" {
            return crate::http::json(200, &self.mode());
        }
        let (Some(assets), Some(name)) = (self.assets.clone(), decode(path)) else {
            return plain(404, "text/plain", "");
        };
        let file = name.trim_start_matches('/').to_owned();
        // Twice the slash is another path, not another way to write this one.
        if name.len() != file.len() + 1 {
            return plain(404, "text/plain", "");
        }
        match tokio::task::spawn_blocking(move || assets.find(&file)).await {
            Ok(Ok(Some(found))) => {
                let (tag, size) = (found.tag.parse::<HeaderValue>(), found.size);
                let known = request.headers().get("if-none-match").zip(tag.as_ref().ok());
                let same = known.is_some_and(|(known, tag)| known == tag);
                let mut response = match same {
                    true => plain(304, found.kind, ""),
                    false => streamed(found.kind, found.parts()),
                };
                let headers = response.headers_mut();
                if !same {
                    headers.insert("content-length", size.into());
                }
                headers.insert("cache-control", HeaderValue::from_static("no-cache"));
                headers.extend(tag.ok().map(|tag| (hyper::header::ETAG, tag)));
                let policy = if name == FRAME { FRAME_POLICY } else { POLICY };
                headers.insert("content-security-policy", policy);
                response
            }
            Ok(Ok(None)) => plain(404, "text/plain", ""),
            _ => plain(500, "text/plain", "the files of the Workbench cannot be read"),
        }
    }

    /// How the page should start. It names a project only if its visitors need no token.
    fn mode(&self) -> serde_json::Value {
        let mut mode = serde_json::json!({
            "hosted": self.visitors.is_none(),
            "branch": "main",
            "projects": true,
        });
        if let (Some(_), Some(only), 1) = (&self.visitors, self.projects.values().next(), self.projects.len())
        {
            mode["projects"] = self.assets.as_ref().is_some_and(|assets| assets.lists).into();
            mode["project"] = only.name().into();
            mode["branch"] = only.branch().into();
        }
        mode
    }
}
