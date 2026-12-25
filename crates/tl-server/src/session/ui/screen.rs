//! The open Workbench tabs of one `tl ui`, for `tl ui tabs|state|show`. Tabs
//! keep a long poll open here and answer what the command line asks them. It
//! belongs to the window, not to a project: no request here opens an owner.
//! Everything is held in memory, and tabs report again after a restart.
use super::{HttpReply, Reach, reply};
use http_body_util::{BodyExt, Limited};
use hyper::{
    Request,
    body::{Bytes, Incoming},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};
use tokio::sync::{Notify, oneshot};

pub(super) const PREFIX: &str = "/screen/";
/// An idle poll answers before a proxy or the connection limit ends it.
const POLL: Duration = Duration::from_secs(25);
/// The command line hears of a silent tab before its connection ends.
const LONGEST_ASK: Duration = Duration::from_secs(45);
/// A client that stopped polling is gone. Reloads take less than this.
const GONE: Duration = Duration::from_secs(8);
const MAX_CLIENTS: usize = 128;
const MAX_TABS: usize = 64;
const MAX_QUEUE: usize = 64;
const MAX_BODY: usize = 4 << 20;
const MAX_PAGES: usize = 16;
const MAX_PAGE_BYTES: usize = 32 << 20;

/// What one tab last said about itself, and how long before that it had focus.
#[derive(Clone, Deserialize)]
struct Tab {
    id: String,
    #[serde(default)]
    idle_ms: u32,
    #[serde(flatten)]
    about: serde_json::Map<String, Value>,
}

impl Tab {
    /// Whether it shows a project that `reach` has.
    fn within(&self, reach: &Reach) -> bool {
        matches!(reach, Reach::All)
            || self.about.get("project").and_then(Value::as_str).is_some_and(|project| reach.has(project))
    }
}

/// One polling connection: a browser's shared worker, or a single tab where
/// shared workers do not exist.
struct Client {
    browser: String,
    name: Option<String>,
    label: String,
    tabs: Vec<(Tab, Instant)>,
    queue: VecDeque<(u64, Value)>,
    wake: Arc<Notify>,
    /// A newer poll ends an older one the browser has already given up on.
    poll: u64,
    polling: bool,
    seen: Instant,
}

struct Open {
    clients: BTreeMap<String, Client>,
    /// The client asked, which alone may answer.
    waiting: BTreeMap<u64, (String, oneshot::Sender<Value>)>,
    pages: VecDeque<(u64, String)>,
    /// The address browsers use, which can differ from the bound one.
    host: Option<String>,
    serial: u64,
}

pub(super) struct Screen(Mutex<Open>);

impl Default for Screen {
    /// IDs start at the clock: browsers outlive this server, and ignore the
    /// commands and hold the page addresses they know from the last one.
    fn default() -> Self {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
        Self(Mutex::new(Open {
            clients: BTreeMap::new(),
            waiting: BTreeMap::new(),
            pages: VecDeque::new(),
            host: None,
            serial: u64::try_from(now.as_millis()).unwrap_or_default(),
        }))
    }
}

#[derive(Deserialize)]
struct Report {
    client: String,
    browser: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    label: String,
    tabs: Vec<Tab>,
    #[serde(default)]
    answers: Vec<(u64, Value)>,
}

#[derive(Deserialize)]
struct Poll {
    client: String,
    /// Commands up to this one arrived; later ones are sent again.
    #[serde(default)]
    received: u64,
}

#[derive(Deserialize)]
struct Ask {
    tabs: Vec<String>,
    ask: Value,
    #[serde(default)]
    wait_ms: u64,
}

fn error(code: u16, message: &str) -> HttpReply {
    reply(code, "application/json", json!({ "error": message }).to_string().into())
}

/// Whether a route sees or moves other tabs. A tab itself only reports,
/// polls and loads the page it was told to show.
pub(super) fn controls(method: &hyper::Method, route: &str) -> bool {
    method == "POST" && matches!(route, "tabs" | "ask" | "page")
}

fn answer(value: Value) -> HttpReply {
    reply(200, "application/json", value.to_string().into())
}

impl Screen {
    pub(super) async fn serve(&self, request: Request<Incoming>, reach: &Reach) -> HttpReply {
        let path = request.uri().path().strip_prefix(PREFIX).unwrap_or_default().to_owned();
        if request.method() == "GET" {
            // Text, never HTML: only the Workbench's sandboxed frame renders it.
            let page = path.strip_prefix("page/").and_then(|id| self.page(id.parse().ok()?));
            return match page {
                Some(html) => reply(200, "text/plain; charset=utf-8", html.into()),
                None => reply(
                    404,
                    "text/plain",
                    Bytes::from_static(b"This page is no longer open; show it again"),
                ),
            };
        }
        if request.method() != "POST" {
            return reply(405, "text/plain", Bytes::new());
        }
        let host = request.headers().get("host").and_then(|h| h.to_str().ok()).map(str::to_owned);
        let Ok(body) = Limited::new(request.into_body(), MAX_BODY).collect().await else {
            return error(413, "a page or answer may hold at most 4 MiB");
        };
        let body = body.to_bytes();
        let parsed = match path.as_str() {
            "report" => serde_json::from_slice(&body).map(|r| self.report(r, host)),
            "poll" => match serde_json::from_slice(&body) {
                Ok(poll) => return answer(self.poll(poll, POLL).await),
                Err(e) => Err(e),
            },
            "tabs" => Ok(Ok(self.tabs(reach))),
            "ask" => match serde_json::from_slice(&body) {
                Ok(ask) => return answer(self.ask(ask, reach).await),
                Err(e) => Err(e),
            },
            "page" => {
                return match String::from_utf8(body.to_vec()) {
                    Ok(html) => match self.keep(html) {
                        Ok(id) => answer(json!({ "page": id })),
                        Err(failed) => error(500, &failed.to_string()),
                    },
                    Err(_) => error(400, "expected UTF-8 HTML"),
                };
            }
            _ => return reply(404, "text/plain", Bytes::new()),
        };
        match parsed {
            Ok(Ok(value)) => answer(value),
            Ok(Err(message)) => error(429, message),
            Err(e) => error(400, &e.to_string()),
        }
    }

    fn open(&self) -> MutexGuard<'_, Open> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn report(&self, report: Report, host: Option<String>) -> Result<Value, &'static str> {
        let now = Instant::now();
        let mut open = self.open();
        open.prune(now);
        if report.tabs.len() > MAX_TABS
            || !open.clients.contains_key(&report.client) && open.clients.len() >= MAX_CLIENTS
        {
            return Err("too many Workbench tabs are open");
        }
        open.host = host.or(open.host.take());
        for (id, value) in report.answers {
            if open.waiting.get(&id).is_some_and(|(asked, _)| *asked == report.client)
                && let Some((_, waiting)) = open.waiting.remove(&id)
            {
                let _ = waiting.send(value);
            }
        }
        // A tab that opened another project may come back through a new worker.
        for (id, client) in &mut open.clients {
            if *id != report.client {
                client.tabs.retain(|(tab, _)| report.tabs.iter().all(|new| new.id != tab.id));
            }
        }
        let client = open.clients.entry(report.client).or_insert_with(|| Client {
            browser: String::new(),
            name: None,
            label: String::new(),
            tabs: Vec::new(),
            queue: VecDeque::new(),
            wake: Arc::default(),
            poll: 0,
            polling: false,
            seen: now,
        });
        client.tabs = report.tabs.into_iter().map(|tab| (tab, now)).collect();
        client.browser = report.browser;
        client.name = report.name.map(|n| n.trim().to_owned()).filter(|n| !n.is_empty());
        client.label = report.label;
        client.seen = now;
        Ok(json!({}))
    }

    /// Wait for commands to this client's tabs. `unknown` asks it to report
    /// first: the server restarted, or dropped it after a long sleep.
    async fn poll(&self, poll: Poll, wait: Duration) -> Value {
        let deadline = tokio::time::Instant::now() + wait;
        let mut mine = None;
        loop {
            let wake = {
                let mut open = self.open();
                let Some(client) = open.clients.get_mut(&poll.client) else {
                    return json!({ "unknown": true });
                };
                let turn = *mine.get_or_insert_with(|| {
                    client.poll += 1;
                    client.wake.notify_waiters();
                    client.poll
                });
                client.seen = Instant::now();
                if client.poll != turn {
                    return json!({ "commands": [] });
                }
                client.polling = true;
                client.queue.retain(|(id, _)| *id > poll.received);
                if !client.queue.is_empty() || tokio::time::Instant::now() >= deadline {
                    client.polling = false;
                    let commands: Vec<_> = client.queue.iter().map(|(_, command)| command.clone()).collect();
                    return json!({ "commands": commands });
                }
                client.wake.clone().notified_owned()
            };
            // Dropped with its connection, the poll must not count as live.
            let guard = Polling { screen: self, client: &poll.client, turn: mine.unwrap_or_default() };
            let _ = tokio::time::timeout_at(deadline, wake).await;
            drop(guard);
        }
    }

    fn tabs(&self, reach: &Reach) -> Value {
        let now = Instant::now();
        let mut open = self.open();
        open.prune(now);
        let mut tabs = Vec::new();
        for client in open.clients.values() {
            for (tab, at) in client.tabs.iter().filter(|(tab, _)| tab.within(reach)) {
                let mut about = tab.about.clone();
                about.insert("tab".into(), json!(tab.id));
                about.insert("browser".into(), json!(client.browser));
                about.insert("person".into(), json!(client.name.as_ref().unwrap_or(&client.label)));
                about.insert("named".into(), json!(client.name.is_some()));
                about.insert(
                    "focused_s".into(),
                    json!(
                        (now.duration_since(*at) + Duration::from_millis(tab.idle_ms.into())).as_secs_f64()
                    ),
                );
                tabs.push(about);
            }
        }
        json!({ "host": open.host, "tabs": tabs })
    }

    /// Send one request to each tab and gather the answers that arrive in time.
    async fn ask(&self, ask: Ask, reach: &Reach) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(ask.wait_ms).min(LONGEST_ASK);
        let mut answers = Vec::new();
        for tab in ask.tabs.into_iter().take(MAX_TABS) {
            let mut open = self.open();
            open.serial += 1;
            let id = open.serial;
            let client = open
                .clients
                .iter_mut()
                .find(|(_, c)| c.tabs.iter().any(|(t, _)| t.id == tab && t.within(reach)));
            let Some((asked, client)) = client.filter(|(_, c)| c.queue.len() < MAX_QUEUE) else {
                answers.push((id, tab, None));
                continue;
            };
            client.queue.push_back((id, json!({ "id": id, "tab": tab, "ask": ask.ask })));
            client.wake.notify_waiters();
            let (send, receive) = oneshot::channel();
            let asked = asked.clone();
            open.waiting.insert(id, (asked, send));
            answers.push((id, tab, Some(receive)));
        }
        let mut found = serde_json::Map::new();
        for (id, tab, receive) in answers {
            let value = match receive {
                Some(receive) => match tokio::time::timeout_at(deadline, receive).await {
                    Ok(Ok(value)) => value,
                    _ => json!({ "error": "the tab did not answer in time", "silent": true }),
                },
                None => json!({ "error": "the tab is closed", "closed": true }),
            };
            self.open().waiting.remove(&id);
            found.insert(tab, value);
        }
        json!({ "answers": found })
    }

    fn keep(&self, html: String) -> tl_core::Result<u64> {
        let mut open = self.open();
        // Whoever knows the ID reads the page, so it cannot be guessed. It
        // stays within the integers a browser holds.
        let id = u64::from_le_bytes(crate::secret::random()?) >> 11;
        open.pages.push_back((id, html));
        while open.pages.len() > MAX_PAGES
            || open.pages.iter().map(|(_, p)| p.len()).sum::<usize>() > MAX_PAGE_BYTES
        {
            open.pages.pop_front();
        }
        Ok(id)
    }

    fn page(&self, id: u64) -> Option<String> {
        self.open().pages.iter().find(|(page, _)| *page == id).map(|(_, html)| html.clone())
    }
}

struct Polling<'a> {
    screen: &'a Screen,
    client: &'a str,
    turn: u64,
}

impl Drop for Polling<'_> {
    fn drop(&mut self) {
        if let Some(client) = self.screen.open().clients.get_mut(self.client)
            && client.poll == self.turn
        {
            client.polling = false;
            client.seen = Instant::now();
        }
    }
}

impl Open {
    fn prune(&mut self, now: Instant) {
        self.clients.retain(|_, c| c.polling || now.duration_since(c.seen) < GONE);
    }
}

#[cfg(test)]
mod tests;
