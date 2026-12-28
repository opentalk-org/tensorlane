//! The running `tl ui` windows and the requests this command line sends them.
//! Each window records its address below `~/.config/tl/ui/`; a record whose
//! address no longer answers is removed.
use super::people::Tab;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs, io,
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, TcpStream, ToSocketAddrs},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tl_core::{Result, invalid, runtime};
use url::Url;

/// Longer than a tab may take to answer (`screen.rs` on the server).
const ANSWER: Duration = Duration::from_secs(50);
const CONNECT: Duration = Duration::from_secs(5);
const MAX_ANSWER: u64 = 16 << 20;

/// `~/.config/tl/ui`, private to this account.
pub(super) fn folder() -> Result<PathBuf> {
    let home = std::env::var_os("HOME").ok_or_else(|| invalid("HOME is not set"))?;
    let dir = PathBuf::from(home).join(".config/tl/ui");
    fs::DirBuilder::new().mode(0o700).recursive(true).create(&dir).map_err(runtime)?;
    Ok(dir)
}

/// Replace a small private file whole, so a reader never sees half of it.
pub(super) fn save(path: &Path, value: &impl Serialize) -> Result<()> {
    let part = path.with_extension(format!("{}.part", std::process::id()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&part)
        .map_err(runtime)?;
    file.write_all(&serde_json::to_vec(value).map_err(runtime)?).map_err(runtime)?;
    fs::rename(&part, path).map_err(runtime)
}

#[derive(Serialize, Deserialize)]
struct Record {
    url: String,
    /// The directory of `--scan`, which project names are relative to.
    scan: Option<PathBuf>,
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
        let port = Url::parse(url).ok().and_then(|url| url.port_or_known_default());
        let port = port.ok_or_else(|| invalid("the window has no port"))?;
        // By port: a killed window's record is replaced by the next one there.
        let path = folder()?.join(format!("{port}.json"));
        save(&path, &Record { url: url.to_owned(), scan }).map(|()| path)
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
    host: String,
    port: u16,
    scan: Option<PathBuf>,
    /// Its last tab listing.
    listing: Value,
}

/// The window at `url`, else every window this account runs here.
pub(super) fn open(url: Option<&str>) -> Result<Vec<Hub>> {
    if let Some(url) = url {
        let hub = Hub::reach(url, None)
            .map_err(|e| invalid(format!("no `tl ui` answers at the given address: {e}")))?;
        return Ok(vec![hub]);
    }
    let mut hubs = Vec::new();
    for entry in fs::read_dir(folder()?).map_err(runtime)? {
        let path = entry.map_err(runtime)?.path();
        let own = path.file_stem().and_then(|s| s.to_str()).is_some_and(|s| s.parse::<u16>().is_ok());
        if !own || path.extension().is_none_or(|e| e != "json") {
            continue;
        }
        let Ok(text) = fs::read(&path) else { continue };
        let Ok(record) = serde_json::from_slice::<Record>(&text) else { continue };
        match Hub::reach(&record.url, record.scan) {
            Ok(hub) => hubs.push(hub),
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
                let _ = fs::remove_file(&path);
            }
            // Busy, or another program's port by now.
            Err(_) => {}
        }
    }
    Ok(hubs)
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
    fn reach(url: &str, scan: Option<PathBuf>) -> io::Result<Self> {
        let wrong = |text: &str| io::Error::new(io::ErrorKind::InvalidInput, text.to_owned());
        let url = Url::parse(url).map_err(|e| wrong(&e.to_string()))?;
        if url.scheme() != "http" {
            return Err(wrong("expected an http:// address"));
        }
        let host = url.host_str().ok_or_else(|| wrong("expected a host"))?;
        // A window bound to every address is reached through this machine's own.
        let host = match host.trim_matches(['[', ']']).parse::<IpAddr>() {
            Ok(IpAddr::V4(ip)) if ip.is_unspecified() => Ipv4Addr::LOCALHOST.to_string(),
            Ok(IpAddr::V6(ip)) if ip.is_unspecified() => format!("[{}]", Ipv6Addr::LOCALHOST),
            _ => host.to_owned(),
        };
        let mut hub =
            Hub { host, port: url.port_or_known_default().unwrap_or(80), scan, listing: Value::Null };
        hub.listing = hub.send("tabs", b"{}")?;
        Ok(hub)
    }

    pub(super) fn post(&self, route: &str, body: &[u8]) -> Result<Value> {
        self.send(route, body).map_err(runtime)
    }

    /// One request per connection: the window closes it after each reply.
    fn send(&self, route: &str, body: &[u8]) -> io::Result<Value> {
        let mut last = io::Error::new(io::ErrorKind::NotFound, "unknown host");
        let mut stream = None;
        for address in (self.host.trim_matches(['[', ']']), self.port).to_socket_addrs()? {
            match TcpStream::connect_timeout(&address, CONNECT) {
                Ok(open) => {
                    stream = Some(open);
                    break;
                }
                Err(e) => last = e,
            }
        }
        let Some(mut stream) = stream else { return Err(last) };
        stream.set_read_timeout(Some(ANSWER))?;
        stream.set_write_timeout(Some(ANSWER))?;
        let head = format!(
            "POST /screen/{route} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            self.host,
            self.port,
            body.len()
        );
        stream.write_all(head.as_bytes())?;
        stream.write_all(body)?;
        let mut answer = Vec::new();
        stream.take(MAX_ANSWER).read_to_end(&mut answer)?;
        let bad = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "this address does not serve these commands; restart its `tl ui`",
            )
        };
        let split = answer.windows(4).position(|w| w == b"\r\n\r\n").ok_or_else(bad)?;
        let status =
            std::str::from_utf8(&answer[..split]).ok().and_then(|h| h.split(' ').nth(1)).ok_or_else(bad)?;
        let value: Value = serde_json::from_slice(&answer[split + 4..]).map_err(|_| bad())?;
        match (status, value["error"].as_str()) {
            ("200", _) => Ok(value),
            (_, Some(error)) => Err(io::Error::other(error.to_owned())),
            _ => Err(bad()),
        }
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
        let bound = || format!("{}:{}", self.host, self.port);
        format!("http://{}/", self.listing["host"].as_str().map_or_else(bound, str::to_owned))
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
