//! One browser, its tabs, and what these were asked.
use std::collections::VecDeque;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;
use tl_core::Set;
use tl_run::StoreId;
use tokio::sync::{Notify, oneshot};
use tokio::time::Instant;

use crate::registry::Credential;

const QUEUE: usize = 64;
const QUEUE_BYTES: usize = 256 << 10;

/// What a tab last said about itself, and how long before that it had the focus.
#[derive(Clone, Deserialize)]
pub(super) struct Tab {
    pub id: String,
    #[serde(default)]
    pub idle_ms: u32,
    #[serde(flatten)]
    pub about: serde_json::Map<String, Value>,
}

impl Tab {
    /// `None` for the list of projects.
    pub fn project(&self) -> Option<&str> {
        self.about.get("project").and_then(Value::as_str)
    }

    fn lists(&self) -> bool {
        self.about.get("project").is_none_or(Value::is_null)
    }

    /// Whether whoever may see these projects may have this tab open. The list of projects belongs to none.
    pub fn allowed(&self, projects: &Set<String>) -> bool {
        self.lists() || self.project().is_some_and(|project| projects.contains(project))
    }
}

/// Where a tab should go before it answers, if the request says so: a project, or `None` for their list. Fails for
/// anything but the commands that tabs know, and for a project that is none of `projects`, also where the command
/// would not go there.
pub(super) fn destination(
    ask: &Value,
    projects: &Set<String>,
) -> std::result::Result<Option<Option<String>>, String> {
    let goes = match ask.get("kind").and_then(Value::as_str) {
        Some("show") => true,
        Some("state") => false,
        _ => return Err("a tab only knows the commands state and show".into()),
    };
    let foreign = |project: &str| format!("this token opens no project {project}");
    let project = match ask.get("project") {
        None | Some(Value::Null) => None,
        Some(Value::String(project)) if projects.contains(project) => Some(project.clone()),
        Some(Value::String(project)) => return Err(foreign(project)),
        Some(other) => return Err(foreign(&other.to_string())),
    };
    let list = ask.get("page").and_then(Value::as_str) == Some("projects");
    Ok(if !goes {
        None
    } else if list {
        Some(None)
    } else {
        project.map(Some)
    })
}

/// Something that a tab was asked. Only its client may answer.
pub(super) struct Command {
    pub id: u64,
    pub tab: String,
    /// What the tab showed then: a project, or `None` for their list.
    pub from: Option<String>,
    /// Where it was sent. The page there answers, which is loaded anew.
    pub to: Option<Option<String>>,
    pub text: Value,
    pub bytes: usize,
    pub arrived: bool,
    /// Closed once nobody waits for the answer.
    pub answer: Option<oneshot::Sender<Value>>,
}

impl Command {
    /// Whether an answer of its tab is still about what it was asked. `shown` is nothing for a tab that is closed,
    /// which it also is for a moment on its way to another project.
    fn meant(&self, shown: Option<Option<&str>>) -> bool {
        match shown {
            Some(now) => {
                now == self.from.as_deref() || self.to.as_ref().is_some_and(|to| to.as_deref() == now)
            }
            None => self.to.is_some(),
        }
    }
}

/// One connection that polls: the shared worker of a browser, or a single tab.
#[derive(Default)]
pub(super) struct Client {
    /// Who it belongs to. Nobody else speaks for it.
    pub principal: String,
    /// The project of its token, whose clients share limits. The operator's has none.
    pub tenant: Option<StoreId>,
    /// What its token opened when it last spoke. Nobody sends it anywhere else.
    pub projects: Set<String>,
    /// The address that this browser uses.
    pub host: Option<String>,
    pub browser: String,
    pub name: Option<String>,
    pub label: String,
    pub tabs: Vec<(Tab, Option<Instant>)>,
    pub queue: VecDeque<Command>,
    pub wake: Arc<Notify>,
    /// A newer poll ends an older one, which the browser has given up on.
    pub poll: u64,
    pub polling: bool,
    pub seen: Option<Instant>,
}

impl Client {
    /// Whether somebody who may move the tabs of `projects` may move this one. The list of projects belongs to
    /// none of them, so only those with a token of the same project see such a tab, or whoever has them all.
    pub fn seen_by(&self, tab: &Tab, asker: &Credential, projects: &Set<String>) -> bool {
        match tab.project() {
            Some(project) => projects.contains(project),
            None => tab.lists() && (asker.project.is_none() || asker.project == self.tenant),
        }
    }

    /// Whether `asker` may send its tabs there. Somebody with more projects cannot lend them to this browser.
    pub fn may_go(&self, to: &Option<String>, asker: &Credential) -> bool {
        match to {
            Some(project) => self.projects.contains(project),
            None => asker.project.is_none() || asker.project == self.tenant,
        }
    }

    pub fn has_room(&self, bytes: usize) -> bool {
        let queued: usize = self.queue.iter().map(|command| command.bytes).sum();
        self.queue.len() < QUEUE && queued + bytes <= QUEUE_BYTES
    }

    /// Forget what is done, and what was asked of tabs that are closed or show something else now.
    pub fn tidy(&mut self) {
        let tabs = &self.tabs;
        self.queue.retain(|command| {
            let waits = command.answer.as_ref().is_some_and(|answer| !answer.is_closed());
            let shown = tabs.iter().find(|(tab, _)| tab.id == command.tab).map(|(tab, _)| tab.project());
            // Without a tab nobody would ever take it, so then somebody has to wait.
            (waits || !command.arrived && shown.is_some()) && command.meant(shown)
        });
    }

    /// Take what tabs were asked that another client has now.
    pub fn give_up(&mut self, moved: impl Fn(&str) -> bool) -> Vec<Command> {
        let queue = std::mem::take(&mut self.queue);
        let (gone, kept): (Vec<_>, Vec<_>) = queue.into_iter().partition(|command| moved(&command.tab));
        self.queue = kept.into();
        gone
    }
}
