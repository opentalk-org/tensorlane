//! One owner per store, whoever opens it first: a Workbench attaches to the
//! live owner a `tl` command started, takes over or re-attaches when that
//! owner goes away, and racing Workbenches end with exactly one owner.
use super::*;

#[path = "apps.rs"]
mod apps;

/// A Git checkout `a` below a scanned directory, initialized by `tl init`.
fn project() -> (TempDir, PathBuf, PathBuf) {
    let scan = tempfile::tempdir().unwrap();
    let base = scan.path().canonicalize().unwrap();
    let a = base.join("a");
    fs::create_dir(&a).unwrap();
    let git = Command::new("git").current_dir(&a).args(["init", "-q"]).status().unwrap();
    assert!(git.success());
    let init = cli(&a, &base).arg("init").output().unwrap();
    assert!(init.status.success(), "{}", String::from_utf8_lossy(&init.stderr));
    (scan, base, a)
}

fn open_workbench(base: &Path) -> (Workbench, String) {
    let mut ui = Workbench(
        cli(base, base)
            .args(["--json", "ui", "--port", "0", "--scan"])
            .arg(base)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(ui.0.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let url: serde_json::Value = serde_json::from_str(&line).unwrap();
    let origin = url["url"].as_str().unwrap().strip_suffix('/').unwrap();
    (ui, origin.to_owned())
}

/// The first record of a successful Workbench answer.
fn asked(origin: &str, path: &str, body: &str) -> serde_json::Value {
    let reply = post(origin, path, body);
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    let line = reply.split_once("\r\n\r\n").unwrap().1.lines().find(|line| line.starts_with('{'));
    serde_json::from_str(line.unwrap_or_else(|| panic!("no record in {reply}"))).unwrap()
}

/// Opens the project, whose owner answers.
fn opened(origin: &str) -> serde_json::Value {
    asked(origin, "/v1/a/Health", HEALTH)["Health"].take()
}

/// The newest run on `main`.
fn latest(origin: &str) -> serde_json::Value {
    asked(origin, "/v1/a/Observe", r#"{"branch":"main","run":null,"mode":"Once"}"#)["Run"].take()
}

fn projects(origin: &str) -> serde_json::Value {
    asked(origin, "/v1/projects", "{}")
}

async fn owner_pid(store: &Path) -> i32 {
    let socket = UnixStream::connect(store.join("host.sock")).await.unwrap();
    socket.peer_cred().unwrap().pid().unwrap()
}

/// Kill a private host this test started and wait until it is gone.
async fn kill(pid: i32) {
    assert!(pid > 1);
    assert!(Command::new("kill").args(["-KILL", &pid.to_string()]).status().unwrap().success());
    let deadline = Instant::now() + LIMIT;
    while Path::new(&format!("/proc/{pid}")).exists() {
        assert!(Instant::now() < deadline, "host {pid} did not exit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn a_workbench_attaches_to_a_live_owner_and_survives_its_exit() {
    let (_scan, base, a) = project();
    let store = a.join(".tensorlane");
    // `tl run` leaves its private host running as the owner.
    let run = cli(&a, &base).args(["--json", "run", "pipeline.tlane:samples"]).output().unwrap();
    assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
    let ran: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    let host = owner_pid(&store).await;

    let (ui, origin) = open_workbench(&base);
    let run = latest(&origin);
    assert_eq!(owner_pid(&store).await, host, "the Workbench attached instead of taking over");
    assert_ne!(host as u32, ui.0.id());
    assert_eq!(run["progress"]["run"], ran["run_id"], "the run started elsewhere is listed: {run}");
    let listed = projects(&origin);
    assert_eq!(listed["projects"][0]["state"], "open");

    // The owner dies; the next request finds no owner and becomes it.
    kill(host).await;
    let run = latest(&origin);
    assert_eq!(owner_pid(&store).await as u32, ui.0.id(), "the Workbench took over");
    assert_eq!(run["progress"]["run"], ran["run_id"]);
    // `tl` commands in the checkout now reach the Workbench.
    let reached = sql(&a, &base, &[]);
    assert!(reached.status.success(), "{}", String::from_utf8_lossy(&reached.stderr));
    drop(ui);
    assert!(!store.join("host.sock").exists(), "the Workbench released the store");

    // A new Workbench attaches to whichever owner is live at its next request.
    let again = sql(&a, &base, &[]);
    assert!(again.status.success(), "{}", String::from_utf8_lossy(&again.stderr));
    let (ui, origin) = open_workbench(&base);
    let first = owner_pid(&store).await;
    opened(&origin);
    assert_eq!(owner_pid(&store).await, first);
    kill(first).await;
    let replaced = sql(&a, &base, &[]);
    assert!(replaced.status.success(), "{}", String::from_utf8_lossy(&replaced.stderr));
    let second = owner_pid(&store).await;
    assert_ne!(second as u32, ui.0.id());
    opened(&origin);
    assert_eq!(owner_pid(&store).await, second, "the Workbench attached to the new owner");
    drop(ui);
    stop_host(&store).await;
}

#[tokio::test]
async fn racing_workbenches_leave_exactly_one_owner() {
    let (_scan, base, a) = project();
    let store = a.join(".tensorlane");
    let created = sql(&a, &base, &[]);
    assert!(created.status.success(), "{}", String::from_utf8_lossy(&created.stderr));
    stop_host(&store).await;

    let (left, right) = (open_workbench(&base), open_workbench(&base));
    let answers = std::thread::scope(|scope| {
        let open = |(_, origin): &(Workbench, String)| {
            let origin = origin.clone();
            scope.spawn(move || opened(&origin))
        };
        let racers = [open(&left), open(&right)];
        racers.map(|racer| racer.join().unwrap())
    });
    assert_eq!(answers[0]["store"], answers[1]["store"]);
    let owner = owner_pid(&store).await as u32;
    let pids = [left.0.0.id(), right.0.0.id()];
    assert!(pids.contains(&owner), "one of the Workbenches owns the store");
    // The other one attached: both list the project as open.
    for (_, origin) in [&left, &right] {
        assert_eq!(projects(origin)["projects"][0]["state"], "open");
    }
    drop((left, right));
    assert!(!store.join("host.sock").exists());
}

/// The process serving the store socket and the file it runs.
async fn owner_exe(store: &Path) -> (i32, PathBuf) {
    let pid = owner_pid(store).await;
    (pid, fs::read_link(format!("/proc/{pid}/exe")).unwrap())
}

#[tokio::test]
async fn an_owner_of_another_build_steps_down_only_when_idle() {
    let (_scan, base, a) = project();
    let store = a.join(".tensorlane");
    // The same code from another file is another build, as after a rebuild.
    let other = base.join("tl-other");
    fs::copy(TL, &other).unwrap();
    let ours = fs::canonicalize(TL).unwrap();
    let builds = [&other, &ours].map(|exe| tl_api::Build::new(tl_net::executable_id(exe).unwrap()));
    assert_ne!(builds[0], builds[1]);
    let with = |binary: &Path| {
        let mut cmd = Command::new(binary);
        cmd.current_dir(&a).env("HOME", &base).env_remove("TL_STORE").env_remove("TL_BRANCH");
        cmd
    };
    let slow = "import time\n\ndef slow(x: int) -> int:\n    time.sleep(6)\n    return x\n";
    fs::write(a.join("slow.py"), slow).unwrap();
    let pipeline = "from \"slow.py\" import slow\nlet raw = [1]\nlet out = slow(raw.value)\n";
    fs::write(a.join("slow.tlane"), pipeline).unwrap();
    let locked = with(&ours).args(["check", "--update-lock"]).output().unwrap();
    assert!(locked.status.success(), "{}", String::from_utf8_lossy(&locked.stderr));

    // The other build's command leaves its private host running.
    let out = with(&other).args(["sql", "SELECT 7 AS n", "--json"]).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let (first, exe) = owner_exe(&store).await;
    assert_eq!(exe, other);
    // Idle, it steps down for this build, whose command starts its own owner.
    let reached = sql(&a, &base, &[]);
    assert!(reached.status.success(), "{}", String::from_utf8_lossy(&reached.stderr));
    let (second, exe) = owner_exe(&store).await;
    assert_ne!(second, first);
    assert_eq!(exe, ours);
    let deadline = Instant::now() + LIMIT;
    while Path::new(&format!("/proc/{first}")).exists() {
        assert!(Instant::now() < deadline, "the stepped-down owner {first} did not exit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // The other build takes the idle store back and starts a run there.
    let run = with(&other).args(["--json", "run", "slow.tlane:out", "--detach"]).output().unwrap();
    assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
    let queued: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    let (busy, exe) = owner_exe(&store).await;
    assert_eq!(exe, other);
    // Busy, it stays: this build's command names both builds and the run.
    let refused = sql(&a, &base, &[]);
    assert!(!refused.status.success());
    let error = String::from_utf8_lossy(&refused.stdout);
    for expected in [&builds[0].to_string(), &builds[1].to_string(), "1 active run", "tl cancel"] {
        assert!(error.contains(expected), "{expected}: {error}");
    }
    assert_eq!(owner_pid(&store).await, busy, "a busy owner is never replaced");
    // The run finishes undisturbed; then this build takes over.
    let id = queued["run_id"].as_str().unwrap();
    let wait = with(&other).args(["--json", "wait", id, "--timeout", "60s"]).output().unwrap();
    let done: serde_json::Value = serde_json::from_slice(&wait.stdout).unwrap();
    assert_eq!(done["status"], "succeeded", "{done}");
    let reached = sql(&a, &base, &[]);
    assert!(reached.status.success(), "{}", String::from_utf8_lossy(&reached.stderr));
    assert_eq!(owner_exe(&store).await.1, ours);
    stop_host(&store).await;
}
