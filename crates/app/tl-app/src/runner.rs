//! The process of one app. Its environment holds only what it needs to run
//! and its own token, never a secret or a login of whoever starts it.
use std::{
    net::IpAddr,
    path::PathBuf,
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
}

pub(crate) struct AppProcess {
    child: Child,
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
        let mut cmd = if spec.entry.extension().is_some_and(|kind| kind == "py") {
            let mut python = Command::new("python3");
            python.arg(&spec.entry);
            python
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
        let (host, port) = (spec.host.to_string(), spec.port.to_string());
        cmd.envs([("HOST", &host), ("TL_APP_HOST", &host), ("PORT", &port), ("TL_APP_PORT", &port)]);
        let AppAccess { url, project, token } = &spec.access;
        cmd.envs([
            ("TL_URL", url),
            ("TL_TOKEN", token),
            ("TL_PROJECT", project),
            ("TL_BRANCH", &spec.branch),
        ]);
        Ok(AppProcess { child: cmd.spawn().map_err(runtime)? })
    }

    pub async fn wait(&mut self) -> Result<ExitStatus> {
        self.child.wait().await.map_err(runtime)
    }

    /// Request graceful termination via SIGTERM, waiting up to `grace` before
    /// escalating to SIGKILL.
    pub async fn shutdown(&mut self, grace: Duration) -> Result<ExitStatus> {
        if let Some(status) = self.child.try_wait().map_err(runtime)? {
            return Ok(status);
        }
        let pid = self.child.id().and_then(|pid| rustix::process::Pid::from_raw(pid.try_into().ok()?));
        if let Some(pid) = pid {
            let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
        }
        match tokio::time::timeout(grace, self.child.wait()).await {
            Ok(res) => res.map_err(runtime),
            Err(_) => {
                let _ = self.child.kill().await;
                self.child.wait().await.map_err(runtime)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
        }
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

        // An app that is asked to stop leaves at once instead of being killed later.
        let app = spec(&folder, "import time; time.sleep(60)");
        let begun = Instant::now();
        let status = AppProcess::spawn(&app).unwrap().shutdown(Duration::from_secs(20)).await.unwrap();
        assert!(status.signal() == Some(15) && begun.elapsed() < Duration::from_secs(10), "{status}");

        for (url, token) in [("unix:/s/api.sock", ""), (&*format!("unix:/{}", "s".repeat(107)), "tl_secret")]
        {
            let access = AppAccess { url: url.into(), project: "demo".into(), token: token.into() };
            assert!(AppProcess::spawn(&AppRunSpec { access, ..spec(&folder, "") }).is_err(), "{url} {token}");
        }
        fs::remove_dir_all(folder).unwrap();
    }
}
