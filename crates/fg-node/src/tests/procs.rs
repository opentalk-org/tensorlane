use super::*;

const WORKER: &str = "procs::tests::spawn_sets_session_deathsig_and_oom_score";

fn state(pid: u32) -> char {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    stat.rsplit(") ").next().unwrap().chars().next().unwrap_or('X')
}

fn procs(idle: Duration) -> Procs {
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), WORKER.into(), "--test-threads=1".into()];
    let launchers = ["t", "u"].map(|lang| Launcher { lang: lang.into(), argv: argv.clone() });
    Procs::new(launchers.to_vec(), idle).unwrap()
}

#[tokio::test]
async fn spawn_sets_session_deathsig_and_oom_score() {
    if let Ok(path) = std::env::var(fg_link::WORKER_ENV) {
        let link = Link::dial(path.as_ref()).await.unwrap();
        while link.accept().await.is_some() {}
        return std::future::pending().await; // only a signal ends a worker
    }
    let procs = procs(Duration::from_secs(60));
    let w = procs.take("t").await.unwrap();
    let stat = std::fs::read_to_string(format!("/proc/{}/stat", w.pid())).unwrap();
    let session: u32 = stat.rsplit(") ").next().unwrap().split(' ').nth(3).unwrap().parse().unwrap();
    assert_eq!(session, w.pid(), "setsid: the worker leads its own session");
    assert_eq!(std::fs::read_to_string(format!("/proc/{}/oom_score_adj", w.pid())).unwrap(), "1000\n");
    // PDEATHSIG: a worker dies with the thread that spawned it.
    let pid = std::thread::scope(|s| {
        let spawn = || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let pid = rt.block_on(procs.take("u")).map(|w| (w.pid(), std::mem::forget(w)).0).unwrap();
            rt.shutdown_background();
            pid
        };
        s.spawn(spawn).join().unwrap()
    });
    fg_testkit::eventually(Duration::from_secs(5), async || matches!(state(pid), 'X' | 'Z')).await;
    let mut reaper = 0;
    unsafe { libc::prctl(libc::PR_GET_CHILD_SUBREAPER, &mut reaper) };
    assert_eq!(reaper, 1, "the node is the subreaper");
    assert!(procs.take("cobol").await.is_err(), "no launcher row");
    assert_eq!(Launcher::python("python3").argv[1..], ["-m", "fieldgraph.worker"]);
}

#[tokio::test]
async fn slots_are_reused_and_idle_ones_exit() {
    let procs = procs(Duration::ZERO);
    let pid = procs.take("t").await.map(|w| (w.pid(), procs.give(w)).0).unwrap();
    let w = procs.take("t").await.unwrap();
    assert_eq!(w.pid(), pid, "an idle slot is reused");
    procs.give(w);
    procs.reap().await;
    assert_eq!(state(pid), 'X', "reaped");
    let w = procs.take("t").await.unwrap();
    let (pid, tag) = (w.pid(), w.tag.clone());
    unsafe { libc::kill(pid as i32, libc::SIGKILL) }; // as the kernel or cgroup OOM killer does
    fg_testkit::eventually(Duration::from_secs(5), async || state(pid) == 'Z').await;
    w.kill().await; // reaped by the node first, as when a respawn races a sibling call's stream
    assert!(tag.killed_elsewhere().await, "a foreign SIGKILL is an OOM kill");
    assert!(!tag.signal(libc::SIGTERM), "no signal once reaped: its pid may be a new worker's");
}

#[tokio::test]
async fn orphans_of_killed_workers_are_reaped() {
    let exe = std::env::current_exe().unwrap().display().to_string();
    let script = format!("sleep 600 & exec \"$0\" --exact {WORKER} --test-threads=1");
    let argv = ["sh", "-c", &script, &exe].map(str::to_owned).to_vec();
    let procs = Procs::new(vec![Launcher { lang: "t".into(), argv }], Duration::from_secs(60)).unwrap();
    let w = procs.take("t").await.unwrap();
    let children = format!("/proc/{0}/task/{0}/children", w.pid());
    let mut orphan = 0;
    fg_testkit::eventually(Duration::from_secs(5), async || {
        orphan = std::fs::read_to_string(&children).unwrap_or_default().trim().parse().unwrap_or(0);
        orphan != 0
    })
    .await;
    w.kill().await;
    fg_testkit::eventually(Duration::from_secs(5), async || state(orphan) == 'X').await;
}

#[tokio::test]
async fn worker_output_is_captured_by_call_and_never_reaches_the_terminal() {
    let exe = std::env::current_exe().unwrap().display().to_string();
    let marks = r"printf '\037fg K start\nhello\n'; printf '\037fg K start\noops\n' >&2; printf '\037fg K end\nout\n'";
    let script = format!("{marks}; exec \"$0\" --exact {WORKER} --test-threads=1");
    let argv = ["sh", "-c", &script, &exe].map(str::to_owned).to_vec();
    let procs = Procs::new(vec![Launcher { lang: "t".into(), argv }], Duration::from_secs(60)).unwrap();
    let w = procs.take("t").await.unwrap();
    let mut got = vec![];
    fg_testkit::eventually(Duration::from_secs(5), async || {
        let lines = std::mem::take(&mut *procs.shared.logs.lock().unwrap());
        got.extend(lines.into_iter().map(|l| (l.call, l.stream, l.line, l.process == w.pid())));
        got.iter().any(|l| l.2 == "out")
    })
    .await;
    let marks = [(Some("K"), "end", ""), (Some("K"), "stdout", "hello"), (Some("K"), "stderr", "oops")];
    for line in marks.into_iter().chain([(None, "stdout", "out")]) {
        assert!(got.contains(&(line.0.map(String::from), line.1, line.2.into(), true)), "{got:?}");
    }
    assert!(!got.iter().any(|l| l.2.contains("\x1ffg")), "markers are not log lines");
    w.kill().await;
}

#[tokio::test]
async fn slots_give_their_workers_back_while_still_shared() {
    let procs = procs(Duration::from_secs(60));
    let w = procs.take("t").await.unwrap();
    let pid = w.pid();
    let start: Start = Box::new(|| Box::pin(async { Err(Error::Invalid("no respawn here".into())) }));
    let slots = Arc::new(Slots::start(vec![w], start));
    let _in_flight = slots.clone(); // a clone a finished lease still holds
    let back: Vec<(u32, bool)> = slots.release().await.into_iter().map(|(w, up)| (w.pid(), up)).collect();
    assert_eq!(back, [(pid, true)]);
    // A worker still in a call (a cancelled lease) never goes back to the pool.
    let w = procs.take("t").await.unwrap();
    let start: Start = Box::new(|| Box::pin(async { Err(Error::Invalid("no respawn here".into())) }));
    let slots = Slots::start(vec![w], start);
    let _busy = slots.room().await.unwrap();
    let back: Vec<bool> = slots.release().await.into_iter().map(|(_, up)| up).collect();
    assert_eq!(back, [false], "a busy worker is killed");
}
