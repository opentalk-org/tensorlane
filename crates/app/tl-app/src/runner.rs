//! The process of one app. Its environment holds only what it needs to run
//! and its own token, never a secret or a login of whoever starts it.
use rustix::process::{Pid, Signal, getpgrp, getpid, kill_current_process_group, kill_process_group};
use std::{
    ffi::OsStr,
    net::IpAddr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::Duration,
};
use tl_api::AppAccess;
use tl_core::{Result, invalid, runtime};
use tokio::process::{Child, Command};

pub(crate) struct AppRunSpec {
    pub entry: PathBuf,
    pub work_dir: PathBuf,
    pub access: AppAccess,
    pub branch: String,
    pub host: IpAddr,
    pub port: u16,
    /// Keep the app in the process group of this launcher, which whoever started it ends as a whole.
    pub joined: bool,
}

pub(crate) struct AppProcess {
    child: Child,
    /// The group of the app, with every process that it starts. `None` if that is the one of this launcher.
    group: Option<Pid>,
}

/// Whether this process leads its group, so that nobody else is in there.
pub(crate) fn leads_group() -> bool {
    getpgrp() == getpid()
}

const VENV: &str = ".venv";

/// The Python for an app of the project in `root`: that of the project, of the active environment or beside `tl`, and
/// else the one on the path.
fn python(root: &Path, active: Option<&OsStr>, tl: Option<&Path>) -> PathBuf {
    let active = active.filter(|dir| !dir.is_empty()).map(|dir| Path::new(dir).join("bin/python"));
    let beside = ["python3", "python"].map(|name| tl.map(|tl| tl.with_file_name(name)));
    let known = [Some(root.join(VENV).join("bin/python")), active].into_iter().chain(beside).flatten();
    let runs = |path: &PathBuf| {
        path.metadata().is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
    };
    known.into_iter().find(runs).unwrap_or_else(|| "python3".into())
}

impl AppProcess {
    pub fn spawn(spec: &AppRunSpec) -> Result<Self> {
        // Without a token the address admits this account, which may do everything.
        if spec.access.token.is_empty() {
            return Err(invalid("an app never starts without its token"));
        }
        // An app connects by this name, and Linux has room for no longer one.
        if spec.access.url.strip_prefix("unix:").is_some_and(|path| path.len() > 107) {
            return Err(invalid(
                "the store's path is too long for an app to connect to; use a shorter --store",
            ));
        }
        // The environment of the project, if the app runs in it.
        let mut own_env = None;
        let mut cmd = if spec.entry.extension().is_some_and(|kind| kind == "py") {
            let (active, tl) = (std::env::var_os("VIRTUAL_ENV"), std::env::current_exe().ok());
            let python = python(&spec.work_dir, active.as_deref(), tl.as_deref());
            let mut command = Command::new(&python);
            command.arg(&spec.entry);
            own_env = Some(spec.work_dir.join(VENV)).filter(|env| python.starts_with(env));
            command
        } else {
            Command::new(&spec.entry)
        };
        cmd.current_dir(&spec.work_dir)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        for safe in ["PATH", "TMPDIR", "LANG", "LC_ALL", "VIRTUAL_ENV", "PYTHONPATH"] {
            if let Some(value) = std::env::var_os(safe) {
                cmd.env(safe, value);
            }
        }
        // What the app starts has to find the same packages.
        if let Some(env) = own_env {
            cmd.env("VIRTUAL_ENV", env);
        }
        let (host, port) = (spec.host.to_string(), spec.port.to_string());
        cmd.envs([("HOST", &host), ("TL_APP_HOST", &host), ("PORT", &port), ("TL_APP_PORT", &port)]);
        let AppAccess { url, project, token } = &spec.access;
        cmd.envs([
            ("TL_URL", url),
            ("TL_TOKEN", token),
            ("TL_PROJECT", project),
            ("TL_BRANCH", &spec.branch),
        ]);
        if !spec.joined {
            cmd.process_group(0);
        }
        let child = cmd.spawn().map_err(runtime)?;
        let leader = child.id().and_then(|pid| Pid::from_raw(pid.try_into().ok()?));
        Ok(AppProcess { child, group: leader.filter(|_| !spec.joined) })
    }

    pub async fn wait(&mut self) -> Result<ExitStatus> {
        self.child.wait().await.map_err(runtime)
    }

    /// Request graceful termination of the app and all that it started via
    /// SIGTERM, waiting up to `grace` before escalating to SIGKILL.
    pub async fn shutdown(&mut self, grace: Duration) -> Result<ExitStatus> {
        if let Some(status) = self.child.try_wait().map_err(runtime)? {
            return Ok(status);
        }
        let _ = match self.group {
            Some(group) => kill_process_group(group, Signal::TERM),
            // The launcher waits for this signal itself, so it survives its own.
            None => kill_current_process_group(Signal::TERM),
        };
        match tokio::time::timeout(grace, self.child.wait()).await {
            Ok(res) => res.map_err(runtime),
            Err(_) => {
                let _ = self.child.kill().await;
                self.child.wait().await.map_err(runtime)
            }
        }
    }
}

impl Drop for AppProcess {
    /// Nothing that the app started outlives it, also when it ended by itself.
    fn drop(&mut self) {
        let _ = self.group.map(|group| kill_process_group(group, Signal::KILL));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use rustix::process::{PidfdFlags, pidfd_open};
    use std::{fs, os::unix::process::ExitStatusExt, time::Instant};

    fn spec(folder: &std::path::Path, script: &str) -> AppRunSpec {
        let entry = folder.join("app.py");
        fs::write(&entry, script).unwrap();
        let access =
            AppAccess { url: "unix:/s/api.sock".into(), project: "demo".into(), token: "tl_secret".into() };
        AppRunSpec {
            entry,
            work_dir: folder.into(),
            access,
            branch: "main".into(),
            host: [127, 0, 0, 1].into(),
            port: 8088,
            joined: false,
        }
    }

    #[test]
    fn an_app_runs_in_the_environment_of_its_project() {
        let folder = std::env::temp_dir().join(format!("tl-app-python-{}", std::process::id()));
        let (root, active, tl) = (folder.join("project"), folder.join("active"), folder.join("bin/tl"));
        let found = || python(&root, Some(active.as_os_str()), Some(&tl));
        assert_eq!(found(), Path::new("python3"));
        // From the last one to the first.
        for path in [
            folder.join("bin/python"),
            folder.join("bin/python3"),
            active.join("bin/python"),
            root.join(".venv/bin/python"),
        ] {
            let before = found();
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, "").unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            assert_eq!(found(), before, "{} is no program", path.display());
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
            assert_eq!(found(), path);
        }
        fs::remove_dir_all(folder).unwrap();
    }

    #[tokio::test]
    async fn an_app_sees_its_own_token_and_no_other_secret() {
        let folder = std::env::temp_dir().join(format!("tl-app-{}", std::process::id()));
        fs::create_dir_all(&folder).unwrap();
        let app = spec(
            &folder,
            "import os; open('env', 'w').write(repr(sorted(os.environ)) + str(dict(os.environ)))",
        );
        assert!(AppProcess::spawn(&app).unwrap().wait().await.unwrap().success());
        let seen = fs::read_to_string(folder.join("env")).unwrap();
        for part in [
            "'TL_URL': 'unix:/s/api.sock'",
            "'TL_TOKEN': 'tl_secret'",
            "'TL_PROJECT': 'demo'",
            "'PORT': '8088'",
        ] {
            assert!(seen.contains(part), "{part}: {seen}");
        }
        // The account's own logins and secrets are found through its home.
        assert!(std::env::var_os("HOME").is_some() && !seen.contains("'HOME'"), "{seen}");

        // The environment of the project replaces the active one, if there is any.
        let venv = folder.join(".venv");
        assert!(!seen.contains(&format!("'VIRTUAL_ENV': '{}'", venv.display())), "{seen}");
        let mut make = std::process::Command::new("python3");
        assert!(make.args(["-m", "venv", "--without-pip"]).arg(&venv).status().unwrap().success());
        let app = spec(
            &folder,
            "import os, sys; open('env', 'w').write(sys.prefix + ' ' + os.environ['VIRTUAL_ENV'])",
        );
        assert!(AppProcess::spawn(&app).unwrap().wait().await.unwrap().success());
        let venv = venv.display();
        assert_eq!(fs::read_to_string(folder.join("env")).unwrap(), format!("{venv} {venv}"));

        // An app that is asked to stop leaves at once instead of being killed later.
        let app = spec(&folder, "import time; time.sleep(60)");
        let begun = Instant::now();
        let status = AppProcess::spawn(&app).unwrap().shutdown(Duration::from_secs(20)).await.unwrap();
        assert!(status.signal() == Some(15) && begun.elapsed() < Duration::from_secs(10), "{status}");

        // Neither the end of an app nor a stop leaves what it started behind.
        let parent = "import subprocess, sys, time\n\
            child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n\
            open('child', 'w').write(str(child.pid) + '\\n')\n";
        for (end, stops) in [("", false), ("time.sleep(60)\n", true)] {
            let _old = fs::remove_file(folder.join("child"));
            let mut app = AppProcess::spawn(&spec(&folder, &format!("{parent}{end}"))).unwrap();
            let child = loop {
                let said = fs::read_to_string(folder.join("child")).unwrap_or_default();
                if let Some(pid) = said.strip_suffix('\n') {
                    break Pid::from_raw(pid.parse().unwrap()).unwrap();
                }
                tokio::task::yield_now().await;
            };
            let child = pidfd_open(child, PidfdFlags::empty()).unwrap();
            if stops {
                app.shutdown(Duration::from_secs(20)).await.unwrap();
            } else {
                assert!(app.wait().await.unwrap().success());
            }
            drop(app);
            // It becomes readable once the process is gone.
            let gone = tokio::task::spawn_blocking(move || {
                let mut ends = [PollFd::new(&child, PollFlags::IN)];
                poll(&mut ends, Some(&Timespec { tv_sec: 10, tv_nsec: 0 }))
            });
            assert_eq!(gone.await.unwrap(), Ok(1), "stopped: {stops}");
        }

        for (url, token) in [("unix:/s/api.sock", ""), (&*format!("unix:/{}", "s".repeat(107)), "tl_secret")]
        {
            let access = AppAccess { url: url.into(), project: "demo".into(), token: token.into() };
            assert!(AppProcess::spawn(&AppRunSpec { access, ..spec(&folder, "") }).is_err(), "{url} {token}");
        }
        fs::remove_dir_all(folder).unwrap();
    }
}
