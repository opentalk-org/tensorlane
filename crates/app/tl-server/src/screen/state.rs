//! What the open tabs said, and what they are asked. A tab keeps a poll open here and answers what the command
//! line asks it. This belongs to the browsers that are connected to this process, and tabs report again after a
//! restart.
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde::Deserialize;
use serde_json::{Value, json};
use tl_core::{Error, Result, Set, invalid};
use tl_run::StoreId;
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, timeout_at};

use super::pages::{Page, Pages};
use crate::registry::{Credential, now_s};
use crate::sealing::random;

const LONGEST_ASK: Duration = Duration::from_secs(45);
/// A client that does not poll for this long is gone. Reloading a page takes less.
const GONE: Duration = Duration::from_secs(8);
/// Of one project.
const CLIENTS: usize = 128;
const TABS: usize = 64;
/// Of all that a client says about itself.
const CLIENT_BYTES: usize = 256 << 10;
const QUEUE: usize = 64;
const QUEUE_BYTES: usize = 256 << 10;

/// What a tab last said about itself, and how long before that it had the focus.
#[derive(Clone, Deserialize)]
struct Tab {
    id: String,
    #[serde(default)]
    idle_ms: u32,
    #[serde(flatten)]
    about: serde_json::Map<String, Value>,
}

impl Tab {
    fn project(&self) -> Option<&str> {
        self.about.get("project").and_then(Value::as_str)
    }

    fn within(&self, projects: &Set<String>) -> bool {
        self.project().is_some_and(|project| projects.contains(project))
    }

    /// Whether whoever may see these projects may have this tab open. The list of projects belongs to none.
    fn allowed(&self, projects: &Set<String>) -> bool {
        self.within(projects) || self.about.get("project").is_none_or(Value::is_null)
    }
}

/// Something that a tab was asked while it showed a project. Only its client may answer.
struct Command {
    id: u64,
    tab: String,
    project: String,
    text: Value,
    bytes: usize,
    arrived: bool,
    /// Closed once nobody waits for the answer.
    answer: Option<oneshot::Sender<Value>>,
}

/// One connection that polls: the shared worker of a browser, or a single tab.
#[derive(Default)]
struct Client {
    /// Who it belongs to. Nobody else speaks for it.
    principal: String,
    /// The project of its token, whose clients share limits. The operator's has none.
    tenant: Option<StoreId>,
    /// The address that this browser uses.
    host: Option<String>,
    browser: String,
    name: Option<String>,
    label: String,
    tabs: Vec<(Tab, Option<Instant>)>,
    queue: VecDeque<Command>,
    wake: Arc<Notify>,
    /// A newer poll ends an older one, which the browser has given up on.
    poll: u64,
    polling: bool,
    seen: Option<Instant>,
}

impl Client {
    fn shows(&self, tab: &str, project: &str) -> bool {
        self.tabs.iter().any(|(own, _)| own.id == tab && own.project() == Some(project))
    }

    fn has_room(&self, bytes: usize) -> bool {
        let queued: usize = self.queue.iter().map(|command| command.bytes).sum();
        self.queue.len() < QUEUE && queued + bytes <= QUEUE_BYTES
    }

    /// Forget what is done, and what was asked of tabs that are closed or show another project now.
    fn tidy(&mut self) {
        let mut queue = std::mem::take(&mut self.queue);
        queue.retain(|command| {
            let waits = command.answer.as_ref().is_some_and(|answer| !answer.is_closed());
            (waits || !command.arrived) && self.shows(&command.tab, &command.project)
        });
        self.queue = queue;
    }
}

#[derive(Default)]
struct Open {
    clients: BTreeMap<String, Client>,
    pages: Pages,
    serial: u64,
}

#[derive(Default)]
pub(crate) struct Screen(Mutex<Open>);

#[derive(Deserialize)]
pub(super) struct Report {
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

impl Report {
    fn bytes(&self) -> usize {
        let tabs = self.tabs.iter().map(|tab| tab.id.len() + json!(tab.about).to_string().len());
        let name = self.name.as_ref().map_or(0, String::len);
        self.client.len() + self.browser.len() + self.label.len() + name + tabs.sum::<usize>()
    }
}

#[derive(Deserialize)]
pub(super) struct Poll {
    client: String,
    /// Commands up to this one arrived. Later ones are sent again.
    #[serde(default)]
    received: u64,
}

#[derive(Deserialize)]
pub(super) struct Ask {
    tabs: Vec<String>,
    ask: Value,
    #[serde(default)]
    wait_ms: u64,
}

impl Screen {
    fn open(&self) -> MutexGuard<'_, Open> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `projects` are those that the sender may read.
    pub(super) fn report(
        &self,
        report: Report,
        sender: &Credential,
        projects: &Set<String>,
        host: Option<String>,
    ) -> Result<Value> {
        let now = Instant::now();
        if !report.tabs.iter().all(|tab| tab.allowed(projects)) {
            return Err(Error::PermissionDenied(
                "a tab shows a project that this token does not open".into(),
            ));
        }
        if report.bytes() > CLIENT_BYTES {
            return Err(invalid(format!("a browser may say up to {} KiB about itself", CLIENT_BYTES >> 10)));
        }
        let mut open = self.open();
        open.prune(now);
        let known = open.clients.get(&report.client);
        if known.is_some_and(|client| client.principal != sender.principal) {
            return Err(invalid("this client belongs to somebody else"));
        }
        let own = open.clients.values().filter(|client| client.tenant == sender.project).count();
        if report.tabs.len() > TABS || known.is_none() && own >= CLIENTS {
            return Err(Error::RateLimited(1000));
        }
        // A tab that opened another project may come back through another worker.
        for (_, client) in open.clients.iter_mut().filter(|(id, _)| **id != report.client) {
            if client.principal == sender.principal {
                client.tabs.retain(|(tab, _)| report.tabs.iter().all(|new| new.id != tab.id));
                client.tidy();
            }
        }
        let client = open.clients.entry(report.client).or_default();
        client.principal.clone_from(&sender.principal);
        client.tenant.clone_from(&sender.project);
        client.host = host.or(client.host.take());
        client.tabs = report.tabs.into_iter().map(|tab| (tab, Some(now))).collect();
        client.browser = report.browser;
        client.name = report.name.map(|name| name.trim().to_owned()).filter(|name| !name.is_empty());
        client.label = report.label;
        client.seen = Some(now);
        // An answer may be about what the tab shows now, so this comes first.
        client.tidy();
        for (id, value) in report.answers {
            let command = client.queue.iter_mut().find(|command| command.id == id);
            if let Some(answer) = command.and_then(|command| command.answer.take()) {
                let _nobody_waits = answer.send(value);
            }
        }
        client.tidy();
        Ok(json!({}))
    }

    /// Wait for commands. `unknown` asks a client to report first, as it has to when its token opens less than
    /// before.
    pub(super) async fn poll(
        &self,
        poll: Poll,
        principal: &str,
        projects: &Set<String>,
        wait: Duration,
    ) -> Value {
        let deadline = Instant::now() + wait;
        let mut mine = None;
        loop {
            let mut wake = {
                let mut open = self.open();
                let client =
                    open.clients.get_mut(&poll.client).filter(|client| client.principal == principal);
                let Some(client) = client else { return json!({ "unknown": true }) };
                if !client.tabs.iter().all(|(tab, _)| tab.allowed(projects)) {
                    open.clients.remove(&poll.client);
                    return json!({ "unknown": true });
                }
                let turn = *mine.get_or_insert_with(|| {
                    client.poll += 1;
                    client.wake.notify_waiters();
                    client.poll
                });
                client.seen = Some(Instant::now());
                if client.poll != turn {
                    return json!({ "commands": [] });
                }
                client.queue.iter_mut().for_each(|command| command.arrived |= command.id <= poll.received);
                client.tidy();
                let new = client.queue.iter().filter(|command| !command.arrived);
                let commands: Vec<_> = new.map(|command| &command.text).collect();
                client.polling = commands.is_empty() && Instant::now() < deadline;
                if !client.polling {
                    return json!({ "commands": commands });
                }
                // It counts from here on, while nobody else can queue a command yet.
                let mut wake = Box::pin(client.wake.clone().notified_owned());
                wake.as_mut().enable();
                wake
            };
            // A poll whose connection is gone must not count as one.
            let polling = Polling { screen: self, client: &poll.client, turn: mine.unwrap_or_default() };
            let _woken = timeout_at(deadline, &mut wake).await;
            drop(polling);
        }
    }

    /// The address is one that a browser of the same project uses. Others could name any.
    pub(super) fn tabs(&self, asker: &Credential, projects: &Set<String>) -> Value {
        let now = Instant::now();
        let mut open = self.open();
        open.prune(now);
        let mut tabs = Vec::new();
        for client in open.clients.values() {
            for (tab, at) in client.tabs.iter().filter(|(tab, _)| tab.within(projects)) {
                let since = at.map_or(Duration::ZERO, |at| now.duration_since(at));
                let idle = since + Duration::from_millis(tab.idle_ms.into());
                let mut about = tab.about.clone();
                about.insert("tab".into(), json!(tab.id));
                about.insert("browser".into(), json!(client.browser));
                about.insert("person".into(), json!(client.name.as_ref().unwrap_or(&client.label)));
                about.insert("named".into(), json!(client.name.is_some()));
                about.insert("focused_s".into(), json!(idle.as_secs_f64()));
                tabs.push(about);
            }
        }
        let own =
            open.clients.values().filter(|client| client.tenant == asker.project && client.host.is_some());
        let host = own.max_by_key(|client| client.seen).and_then(|client| client.host.as_ref());
        json!({ "host": host, "tabs": tabs })
    }

    /// Ask each tab the same, and gather the answers that come in time.
    pub(super) async fn ask(&self, ask: Ask, principal: &str, projects: &Set<String>) -> Value {
        let deadline = Instant::now() + Duration::from_millis(ask.wait_ms).min(LONGEST_ASK);
        let mut asked = Vec::new();
        for tab in ask.tabs.into_iter().take(TABS) {
            let receive = self.open().send(&tab, &ask.ask, principal, projects);
            asked.push((tab, receive));
        }
        let mut answers = serde_json::Map::new();
        for (tab, receive) in asked {
            let closed = || json!({ "error": "the tab is closed", "closed": true });
            let answer = match receive {
                Some(receive) => match timeout_at(deadline, receive).await {
                    Ok(Ok(value)) => value,
                    // It was closed, or it shows another project now.
                    Ok(Err(_)) => closed(),
                    Err(_) => json!({ "error": "the tab did not answer in time", "silent": true }),
                },
                None => closed(),
            };
            answers.insert(tab, answer);
        }
        json!({ "answers": answers })
    }

    /// Keep a page for tabs of these projects. With several nobody can tell yet which one it is for, so it is
    /// for none until a tab is asked to show it.
    pub(super) fn keep(&self, html: String, maker: &Credential, mut projects: Set<String>) -> Result<u64> {
        if projects.len() > 1 {
            projects.clear();
        }
        // Nobody may guess it either. Browsers hold integers of 53 bits.
        let id = u64::from_le_bytes(random()?) >> 11;
        let (principal, tenant) = (maker.principal.clone(), maker.project.clone());
        self.open().pages.keep(Page { id, html, principal, tenant, projects });
        Ok(id)
    }

    /// A page for its maker, and for whoever may read one of its projects.
    pub(super) fn page(&self, id: u64, principal: &str, projects: &Set<String>) -> Option<String> {
        let open = self.open();
        let page = open.pages.find(id)?;
        let shown = page.principal == principal || !page.projects.is_disjoint(projects);
        shown.then(|| page.html.clone())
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
            client.seen = Some(Instant::now());
        }
    }
}

impl Open {
    fn prune(&mut self, now: Instant) {
        let here = |client: &Client| client.seen.is_some_and(|seen| now.duration_since(seen) < GONE);
        self.clients.retain(|_, client| client.polling || here(client));
    }

    /// Queue a command for a tab. Returns what will have its answer, or `None` if there is no such tab.
    fn send(
        &mut self,
        tab: &str,
        ask: &Value,
        principal: &str,
        projects: &Set<String>,
    ) -> Option<oneshot::Receiver<Value>> {
        // Browsers ignore commands that they know, also from before a restart, so IDs start with the clock.
        self.serial = self.serial.max(now_s() * 1000) + 1;
        let id = self.serial;
        let (project, client) = self.clients.values_mut().find_map(|client| {
            let shown = client.tabs.iter().find(|(own, _)| own.id == tab && own.within(projects))?;
            Some((shown.0.project()?.to_owned(), client))
        })?;
        let text = json!({ "id": id, "tab": tab, "ask": ask });
        let bytes = text.to_string().len();
        client.tidy();
        if !client.has_room(bytes) {
            return None;
        }
        let page = ask.get("html").and_then(Value::as_u64).and_then(|id| self.pages.find_mut(id));
        if let Some(page) = page.filter(|page| page.principal == principal) {
            page.projects.insert(project.clone());
        }
        let (answer, receive) = oneshot::channel();
        let (tab, answer) = (tab.to_owned(), Some(answer));
        client.queue.push_back(Command { id, tab, project, text, bytes, arrived: false, answer });
        client.wake.notify_waiters();
        Some(receive)
    }
}
