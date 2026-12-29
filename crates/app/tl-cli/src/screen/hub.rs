//! The running `tl ui` windows and the requests this command line sends them.
//! Each window records its address below `~/.config/tl/ui/`; a record whose
//! address no longer answers is removed.
use std::{
    fs,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    path::{Path, PathBuf},
    time::Duration,
};

use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tl_client::Kind;
use tl_core::{Result, invalid, runtime};
use url::Url;

use super::people::Tab;
use crate::{files, place::fault};

/// Longer than a tab may take to answer.
const ANSWER: Duration = Duration::from_secs(50);
/// A window lists its tabs at once.
const LISTING: Duration = Duration::from_secs(10);
const MAX_RECORD: u64 = 1 << 16;

/// `~/.config/tl/ui`, private to this account.
pub(super) fn folder() -> Result<PathBuf> {
    files::private_folder("ui")
}

#[derive(Serialize, Deserialize)]
struct Record {
    url: String,
    /// The directory of `--scan`, which project names are relative to.
    scan: Option<PathBuf>,
}

/// The name of a window's record: a killed window's is replaced by the next one at its address.
fn record(url: &str) -> Result<String> {
    let url = Url::parse(url).map_err(|error| invalid(error.to_string()))?;
    let (host, port) = (url.host_str(), url.port_or_known_default());
    let (host, port) = host.zip(port).ok_or_else(|| invalid("the window has no host and port"))?;
    Ok(format!("{}-{port}.json", host.trim_matches(['[', ']'])))
}

/// Whether a file here is the record of a window. The link of `tl ui link` is not.
fn is_record(path: &Path) -> bool {
    let address = path.file_stem().and_then(|stem| stem.to_str()).and_then(|stem| stem.rsplit_once('-'));
    path.extension().is_some_and(|kind| kind == "json")
        && address.is_some_and(|(_, port)| port.parse::<u16>().is_ok())
}

/// Removes the record when the window closes.
pub struct Announced(Option<PathBuf>);

impl Drop for Announced {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = fs::remove_file(path);
        }
    }
}

/// Record that this process serves the Workbench at `url`. The window works
/// without the record, so failing to write it is only reported.
pub fn announce(url: &str, scan: Option<&Path>) -> Announced {
    let scan = scan.and_then(|dir| dir.canonicalize().ok());
    let write = || {
        let path = folder()?.join(record(url)?);
        files::save(&path, &Record { url: url.to_owned(), scan }).map(|()| path)
    };
    match write() {
        Ok(path) => Announced(Some(path)),
        Err(e) => {
            eprintln!("`tl ui state` and `tl ui show` will need --url with this address: {e}");
            Announced(None)
        }
    }
}

/// One reachable window.
pub(super) struct Hub {
    server: tl_client::Server,
    /// Its host and port.
    bound: String,
    scan: Option<PathBuf>,
    /// Its last tab listing.
    listing: Value,
}

/// The window at `url`, else every window this account runs here.
pub(super) async fn open(url: Option<&str>) -> Result<Vec<Hub>> {
    if let Some(url) = url {
        let wrong = |why: String| invalid(format!("no `tl ui` answers at the given address{why}"));
        let hub = Hub::reach(url, None).await.map_err(|error| wrong(format!(": {error}")))?;
        return Ok(vec![hub.ok_or_else(|| wrong(String::new()))?]);
    }
    let mut records = Vec::new();
    for entry in fs::read_dir(folder()?).map_err(runtime)? {
        let path = entry.map_err(runtime)?.path();
        let Some(text) = is_record(&path).then(|| files::read_private(&path, MAX_RECORD).ok()).flatten()
        else {
            continue;
        };
        if let Ok(Record { url, scan }) = serde_json::from_slice(&text) {
            records.push((path, url, scan));
        }
    }
    let reached = join_all(records.into_iter().map(async |(path, url, scan)| {
        // Busy, or another program's port by now.
        let hub = Hub::reach(&url, scan).await.ok()?;
        if hub.is_none() {
            let _ = fs::remove_file(&path);
        }
        hub
    }));
    Ok(reached.await.into_iter().flatten().collect())
}

pub(super) fn tabs(hubs: &[Hub]) -> Vec<Tab> {
    let mut tabs: Vec<_> = hubs
        .iter()
        .enumerate()
        .flat_map(|(n, hub)| {
            hub.listing["tabs"].as_array().into_iter().flatten().filter_map(move |t| Tab::new(n, t))
        })
        .collect();
    tabs.sort_by(|a, b| a.person.cmp(&b.person).then(a.idle.cmp(&b.idle)));
    tabs
}

impl Hub {
    /// The window at `url`, or `None` when nobody listens there.
    async fn reach(url: &str, scan: Option<PathBuf>) -> Result<Option<Self>> {
        let url = Url::parse(url).map_err(|error| invalid(error.to_string()))?;
        let host = url.host_str().filter(|_| url.scheme() == "http");
        let host = host.ok_or_else(|| invalid("expected an http:// address"))?;
        // A window bound to every address is reached through this machine's own.
        let host = match host.trim_matches(['[', ']']).parse::<IpAddr>() {
            Ok(IpAddr::V4(ip)) if ip.is_unspecified() => Ipv4Addr::LOCALHOST.to_string(),
            Ok(IpAddr::V6(ip)) if ip.is_unspecified() => format!("[{}]", Ipv6Addr::LOCALHOST),
            _ => host.to_owned(),
        };
        // A token in the environment is for a project, and this address is plain HTTP.
        let bound = format!("{host}:{}", url.port_or_known_default().unwrap_or(80));
        let server = tl_client::anonymous(&format!("http://{bound}"), None).map_err(fault)?;
        let mut hub = Self { server, bound, scan, listing: Value::Null };
        match hub.ask("tabs", "{}", LISTING).await? {
            Ok(listing) => hub.listing = listing,
            Err(error) if error.kind == Kind::ConnectionLost && !error.may_have_happened => return Ok(None),
            Err(error) => return Err(fault(error)),
        }
        Ok(Some(hub))
    }

    async fn ask(&self, route: &str, body: &str, limit: Duration) -> Result<tl_client::Result<Value>> {
        let screen = self.server.screen();
        let answer = tokio::time::timeout(limit, screen.window(route, body)).await;
        answer.map_err(|_| runtime("the window does not answer"))
    }

    pub(super) async fn post(&self, route: &str, body: &str) -> Result<Value> {
        self.ask(route, body, ANSWER).await?.map_err(fault)
    }

    /// The project at `root`, as this window names it.
    pub(super) fn project(&self, root: &Path) -> Option<String> {
        let scan = self.scan.as_ref()?;
        let name = root.strip_prefix(scan).ok()?;
        let name = if name.as_os_str().is_empty() { Path::new(scan.file_name()?) } else { name };
        Some(name.to_str()?.to_owned())
    }

    /// Where a browser opens this window: the address browsers last used.
    pub(super) fn address(&self) -> String {
        format!("http://{}/", self.listing["host"].as_str().unwrap_or(&self.bound))
    }

    /// A page that opens at `ask`, for a person without an open tab.
    pub(super) fn link(&self, ask: &Value) -> String {
        let project = ask["project"].as_str();
        let query = project
            .map(|p| url::form_urlencoded::Serializer::new(String::new()).append_pair("project", p).finish());
        let spec = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("show", &ask.to_string())
            .finish();
        format!("{}{}#{spec}", self.address(), query.map(|q| format!("?{q}")).unwrap_or_default())
    }
}

#[test]
fn windows_at_one_port_have_their_own_records() {
    let names = ["http://127.0.0.1:7750/", "http://[::1]:7750"].map(|url| record(url).unwrap());
    assert_eq!(names, ["127.0.0.1-7750.json", "::1-7750.json"]);
    assert!(names.iter().all(|name| is_record(Path::new(name))));
    for other in ["link.json", "127.0.0.1-7750.abc.part", "a-b.json"] {
        assert!(!is_record(Path::new(other)), "{other}");
    }
}
