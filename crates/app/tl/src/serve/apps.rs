//! Apps that a Workbench runs beside itself: each is a `tl app run` in the folder of its project. The page of an app
//! is code that the Workbench does not trust, so it gets a port, and with it a browser origin, of its own.
mod process;

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex, PoisonError};

use tl_api::{Program, ProgramChange, ProgramState};
use tl_cli::LocalProject;
use tl_core::{Error, Map, Result, invalid, runtime};
use tokio::sync::watch;

use process::{Failed, Running, launch};

/// Project, app and branch.
type Key = (String, String, String);

pub struct Apps {
    /// The address of this machine at which the apps are. They ask nobody for a token, so no other machine may
    /// reach them, also when it reaches the window.
    ip: IpAddr,
    running: Mutex<Map<Key, Running>>,
    /// By project, each made at its first use.
    gates: Mutex<Map<String, Arc<Gate>>>,
    /// The window ends, and nothing starts any more.
    closing: watch::Sender<bool>,
}

/// Whether the apps of a project may start.
struct Gate {
    /// One start at a time, so that no app starts twice.
    turn: tokio::sync::Mutex<()>,
    /// Somebody removes the data. Its version also tells those who wait for their turn of a removal that is over.
    removing: watch::Sender<bool>,
}

impl Default for Gate {
    fn default() -> Self {
        Self { turn: Default::default(), removing: watch::channel(false).0 }
    }
}

/// The apps of a project whose data goes away. None starts for as long as this exists.
pub struct Removing<'a> {
    apps: &'a Apps,
    project: &'a str,
    gate: Arc<Gate>,
}

impl Removing<'_> {
    /// Stop them, and return whether there were any.
    pub async fn stop(&self) -> bool {
        self.apps.stop(|(of, ..)| of == self.project).await
    }
}

impl Drop for Removing<'_> {
    fn drop(&mut self) {
        self.gate.removing.send_replace(false);
    }
}

impl Apps {
    /// `window` is where the window listens.
    pub fn new(window: IpAddr) -> Arc<Self> {
        let ip = match window {
            own if own.is_loopback() => own,
            IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
            IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
        };
        let closing = watch::channel(false).0;
        Arc::new(Self { ip, running: Mutex::default(), gates: Mutex::default(), closing })
    }

    fn gate(&self, project: &str) -> Arc<Gate> {
        let mut gates = self.gates.lock().unwrap_or_else(PoisonError::into_inner);
        gates.entry(project.to_owned()).or_default().clone()
    }

    fn running(&self) -> std::sync::MutexGuard<'_, Map<Key, Running>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn port(&self, key: &Key) -> Option<u16> {
        let mut running = self.running();
        running.retain(|_, app| !app.task.is_finished());
        running.get(key).map(|app| app.port)
    }

    /// Change or look at an app of `project`, which the window calls `name`.
    pub async fn change(&self, project: &LocalProject, name: &str, program: Program) -> Result<ProgramState> {
        let key = (name.to_owned(), program.name, program.branch);
        match program.change {
            ProgramChange::Status => {}
            ProgramChange::Start => match self.start(project, &key).await {
                Err(Failed { error, output }) if !output.is_empty() => {
                    return Ok(ProgramState { port: None, error: Some(error.to_string()), output });
                }
                started => started.map_err(|failed| failed.error)?,
            },
            ProgramChange::Stop => {
                self.stop(|running| *running == key).await;
            }
        }
        Ok(ProgramState { port: self.port(&key), ..ProgramState::default() })
    }

    async fn start(&self, project: &LocalProject, key: &Key) -> std::result::Result<(), Failed> {
        let gate = self.gate(&key.0);
        let mut removing = gate.removing.subscribe();
        if *removing.borrow_and_update() {
            return Err(removed(&key.0).into());
        }
        let _turn = gate.turn.lock().await;
        let mut closing = self.closing.subscribe();
        if *closing.borrow_and_update() {
            return Err(stops().into());
        }
        // Also when that removal is over by now.
        if removing.has_changed().map_err(runtime)? {
            return Err(removed(&key.0).into());
        }
        if self.port(key).is_some() {
            return Ok(());
        }
        let refused = async {
            tokio::select! {
                () = async { drop(closing.wait_for(|closing| *closing).await) } => stops(),
                () = async { drop(removing.wait_for(|removing| *removing).await) } => removed(&key.0),
            }
        };
        let app = launch(project, key, self.ip, refused).await?;
        self.running().insert(key.clone(), app);
        Ok(())
    }

    /// Returns whether there was one to stop.
    async fn stop(&self, which: impl Fn(&Key) -> bool) -> bool {
        let stopped: Vec<Running> = {
            let mut running = self.running();
            let keys: Vec<Key> = running.keys().filter(|key| which(key)).cloned().collect();
            keys.iter().filter_map(|key| running.remove(key)).collect()
        };
        for app in &stopped {
            app.stop.send_replace(true);
        }
        let any = !stopped.is_empty();
        for app in stopped {
            if let Err(error) = app.task.await {
                eprintln!("an app did not stop cleanly: {error}");
            }
        }
        any
    }

    /// Keep the apps of a project from starting, and end a start that goes on. Those that run stay for now.
    pub async fn remove<'a>(&'a self, project: &'a str) -> Result<Removing<'a>> {
        let gate = self.gate(project);
        if gate.removing.send_replace(true) {
            return Err(removed(project));
        }
        let removing = Removing { apps: self, project, gate: gate.clone() };
        let _none_starts = gate.turn.lock().await;
        Ok(removing)
    }

    /// Stop every app for good. This has to come before the owners of the stores stop: an app that loses its owner
    /// starts another one.
    pub async fn close(&self) {
        self.closing.send_replace(true);
        let gates: Vec<_> =
            self.gates.lock().unwrap_or_else(PoisonError::into_inner).values().cloned().collect();
        for gate in gates {
            let _none_starts = gate.turn.lock().await;
        }
        self.stop(|_| true).await;
    }
}

fn stops() -> Error {
    invalid("the Workbench stops")
}

fn removed(project: &str) -> Error {
    invalid(format!("the data of {project} is being removed"))
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Waker};

    use super::*;

    #[tokio::test]
    async fn nothing_starts_once_the_window_closes() {
        let apps = Apps::new([127, 0, 0, 1].into());
        apps.close().await;
        let dir = tempfile::tempdir().unwrap();
        let project = project(dir.path());
        let program = |change| Program { branch: "main".into(), name: "a".into(), change };
        assert!(apps.change(&project, "p", program(ProgramChange::Start)).await.is_err());
        let state = apps.change(&project, "p", program(ProgramChange::Status)).await.unwrap();
        assert_eq!(state, ProgramState::default());
    }

    fn project(root: &std::path::Path) -> LocalProject {
        LocalProject { name: "p".into(), root: root.into(), store: root.join("store"), branch: "main".into() }
    }

    fn start() -> Program {
        Program { branch: "main".into(), name: "a".into(), change: ProgramChange::Start }
    }

    #[test]
    fn apps_are_only_at_an_address_of_this_machine() {
        for (window, apps) in [
            ("127.0.0.2", "127.0.0.2"),
            ("::1", "::1"),
            ("0.0.0.0", "127.0.0.1"),
            ("10.0.0.7", "127.0.0.1"),
            ("::", "::1"),
        ] {
            assert_eq!(Apps::new(window.parse().unwrap()).ip.to_string(), apps, "{window}");
        }
    }

    #[tokio::test]
    async fn nothing_starts_while_the_data_goes_away_or_right_after_it() {
        let (apps, dir) = (Apps::new(Ipv4Addr::LOCALHOST.into()), tempfile::tempdir().unwrap());
        let project = project(dir.path());
        let removing = apps.remove("p").await.unwrap();
        assert!(!removing.stop().await, "there was none");
        assert!(apps.remove("p").await.is_err(), "one removal at a time");
        let refused = apps.change(&project, "p", start()).await.unwrap_err().to_string();
        assert!(refused.contains("is being removed"), "{refused}");
        assert!(apps.remove("other").await.is_ok(), "other projects go on");
        drop(removing);

        // This one waits for its turn while a removal comes and goes.
        let gate = apps.gate("p");
        let turn = gate.turn.lock().await;
        let mut waits = Box::pin(apps.change(&project, "p", start()));
        let mut nobody = Context::from_waker(Waker::noop());
        assert!(waits.as_mut().poll(&mut nobody).is_pending());
        gate.removing.send_replace(true);
        gate.removing.send_replace(false);
        drop(turn);
        let refused = waits.await.unwrap_err().to_string();
        assert!(refused.contains("is being removed"), "{refused}");
    }
}
