//! Subscribe under the same owner lock as head validation. Close only after
//! commit, before another snapshot can register a listener for the new head.
use std::sync::{Arc, Mutex};
use tl_core::Map;
use tokio::sync::watch;

type Listeners = Map<String, Vec<watch::Sender<bool>>>;

#[derive(Clone, Default)]
pub(crate) struct Heads(Arc<Mutex<Listeners>>);

pub struct HeadWatch {
    registry: Heads,
    branch: String,
    stop: watch::Receiver<bool>,
}

impl HeadWatch {
    pub fn cancellation(&self) -> watch::Receiver<bool> {
        self.stop.clone()
    }
}

impl Drop for HeadWatch {
    fn drop(&mut self) {
        let mut active = self.registry.0.lock().unwrap();
        if let Some(signals) = active.get_mut(&self.branch) {
            signals.retain(|s| !s.subscribe().same_channel(&self.stop));
            if signals.is_empty() {
                active.remove(&self.branch);
            }
        }
    }
}

impl Heads {
    pub(crate) fn register(&self, branch: &str) -> HeadWatch {
        let (signal, stop) = watch::channel(false);
        self.0.lock().unwrap().entry(branch.to_owned()).or_default().push(signal);
        HeadWatch { registry: self.clone(), branch: branch.to_owned(), stop }
    }

    /// Dropping the sender wakes every clone without waiting for any reader.
    pub(crate) fn invalidate(&self, branch: Option<String>) {
        let mut active = self.0.lock().unwrap();
        if let Some(name) = branch {
            active.remove(&name);
        } else {
            active.clear();
        }
    }
}

#[test]
fn registrations_last_exactly_as_long_as_the_grant() {
    let heads = Heads::default();
    let main = heads.register("main");
    for i in 0..1024 {
        let _short = heads.register(&format!("dev/{i}"));
        let _sibling = heads.register("main");
    }
    let (branches, listeners) = {
        let active = heads.0.lock().unwrap();
        (active.len(), active["main"].len())
    };
    assert_eq!(branches, 1);
    assert_eq!(listeners, 1);
    let cancel = main.cancellation();
    assert!(cancel.has_changed().is_ok());
    heads.invalidate(Some("main".into()));
    assert!(cancel.has_changed().is_err());
    let fresh = heads.register("main");
    drop(main);
    assert!(fresh.cancellation().has_changed().is_ok());
    drop(fresh);
    assert!(heads.0.lock().unwrap().is_empty());
}
