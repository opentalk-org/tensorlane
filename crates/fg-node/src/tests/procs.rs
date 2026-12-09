use super::*;
use fg_logic::ir::OpSpec;
use fg_model::ids::Key;
use fg_model::wire::Msg;

fn empty() -> arrow_array::RecordBatch {
    arrow_array::RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()))
}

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
        while let Some(s) = link.accept().await {
            tokio::spawn(async move { s.send(s.recv().await.unwrap().unwrap()).await }); // echoes a call
        }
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
async fn a_pooled_worker_serves_another_bundle_named_on_each_call() {
    let procs = procs(Duration::from_secs(60));
    let launch = |b: &str| Launch { bundle: Some(b.into()), ..Launch::default() };
    let w = procs.take_in("t", &launch("one")).await.unwrap();
    let pid = (w.pid(), procs.give(w)).0;
    let w = procs.take_in("t", &launch("two")).await.unwrap();
    assert_eq!(w.pid(), pid, "launches differing only in their bundle share the idle worker");
    let start: Start = Box::new(|| Box::pin(async { Err(Error::Invalid("no respawn here".into())) }));
    let slots = Slots::start(vec![w], start);
    let call = crate::stamp::call(&OpSpec::new("f", Key([1; 16]), "t", "m:f"), Key([2; 16]), empty(), &[]);
    let echoed = slots.call(call).await.unwrap().recv().await.unwrap();
    let Some(Msg::Call(c)) = echoed else { panic!("the worker echoes the call: {echoed:?}") };
    assert_eq!(c.bundle.as_deref(), Some("two"), "each call names its job's bundle");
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
async fn a_worker_reaped_elsewhere_never_signals_its_old_group() {
    // Its pid and group id may name a new worker then: one died of SIGTERM before dialing (soak).
    let exe = std::env::current_exe().unwrap().display().to_string();
    let script = format!("sleep 600 & exec \"$0\" --exact {WORKER} --test-threads=1");
    let argv = ["sh", "-c", &script, &exe].map(str::to_owned).to_vec();
    let procs = Procs::new(vec![Launcher { lang: "t".into(), argv }], Duration::from_secs(60)).unwrap();
    let w = procs.take("t").await.unwrap();
    let children = format!("/proc/{0}/task/{0}/children", w.pid());
    let mut other = 0; // a process of the worker's group that outlives it, as a new worker would
    fg_testkit::eventually(Duration::from_secs(5), async || {
        other = std::fs::read_to_string(&children).unwrap_or_default().trim().parse().unwrap_or(0);
        other != 0
    })
    .await;
    let (pid, mut status) = (w.pid() as i32, 0); // reaped here, not by its tag
    unsafe {
        libc::kill(pid, libc::SIGKILL);
        libc::waitpid(pid, std::ptr::null_mut(), 0);
    }
    w.tag.signal(libc::SIGTERM);
    unsafe {
        libc::kill(other, libc::SIGKILL);
        libc::waitpid(other, &mut status, 0);
    }
    assert_eq!(libc::WTERMSIG(status), libc::SIGKILL, "the group of a reaped worker got the signal");
}

#[tokio::test]
async fn worker_output_is_captured_by_call_and_never_reaches_the_terminal() {
    let exe = std::env::current_exe().unwrap().display().to_string();
    let marks = r"printf '\037fg K start\nhello\n'; printf '\037fg K start\noops\n' >&2; printf '\037fg K end\nout\n'";
    let script = format!("{marks}; exec \"$0\" --exact {WORKER} --test-threads=1");
    let argv = ["sh", "-c", &script, &exe].map(str::to_owned).to_vec();
    let procs = Procs::new(vec![Launcher { lang: "t".into(), argv }], Duration::from_secs(60)).unwrap();
    let w = procs.take("t").await.unwrap();
    let logs = std::sync::Arc::new(crate::tmpdir::LeaseLogs::default());
    w.tag.out.own((logs.clone(), "op".into()));
    let mut got = vec![];
    fg_testkit::eventually(Duration::from_secs(5), async || {
        let lines = logs.take().0;
        got.extend(lines.into_iter().map(|l| (l.1.call, l.1.stream, l.1.line, l.1.process == w.pid())));
        got.iter().any(|l| l.2 == "out")
    })
    .await;
    for line in [(Some("K"), "stdout", "hello"), (Some("K"), "stderr", "oops"), (None, "stdout", "out")] {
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

#[tokio::test]
async fn live_scaling_grows_slots_and_drains_the_newest() {
    let procs = Arc::new(procs(Duration::from_secs(60)));
    let launch = Launch { name: Some("w".into()), ..Launch::default() };
    let (p, l) = (procs.clone(), launch.clone());
    let start: Start = Box::new(move || {
        let (p, l) = (p.clone(), l.clone());
        Box::pin(async move { p.take_in("t", &l).await })
    });
    let first = vec![procs.take_in("t", &launch).await.unwrap(), procs.take_in("t", &launch).await.unwrap()];
    let slots = Slots::start(first, start).scaled(procs.shared.clone(), Some("w".into()));
    let named = || procs.workers().into_iter().filter(|w| w.name == "w" && w.status != "draining").count();
    procs.scale("w", 4).await;
    let busy: Vec<_> = futures::future::join_all((0..4).map(|_| slots.room())).await;
    assert_eq!(named(), 4, "the next calls start the grown workers");
    drop(busy);
    procs.scale("w", 1).await;
    for _ in 0..4 {
        drop(slots.room().await.unwrap()); // a draining slot with no open call stops
    }
    let alive = || procs.workers().into_iter().filter(|w| w.name == "w").count();
    fg_testkit::eventually(Duration::from_secs(5), async || alive() == 1).await;
    for (w, _) in slots.release().await {
        w.kill().await;
    }
}

#[tokio::test]
async fn starting_slots_start_their_workers_in_the_background() {
    let (procs, gate) = (Arc::new(procs(Duration::from_secs(60))), Arc::new(tokio::sync::Semaphore::new(0)));
    let (p, g) = (procs.clone(), gate.clone());
    let start: Start = Box::new(move || {
        let (p, g) = (p.clone(), g.clone());
        Box::pin(async move { (g.acquire_owned().await.map(|p| p.forget()), p.take("t").await).1 })
    });
    let slots = Slots::starting(2, 2, start); // returns while neither worker may start yet
    gate.add_permits(2);
    let back = slots.release().await;
    assert_eq!(back.iter().map(|w| w.1).collect::<Vec<_>>(), [true, true], "release waits for them");
    futures::future::join_all(back.into_iter().map(|w| w.0.kill())).await;
}

#[tokio::test]
async fn idle_workers_never_hold_the_node_past_its_cap() {
    // Workers of different launches (implicit workers are named after their ops) never reuse
    // each other, and idle ones stay for a minute: without a cap they pile up.
    let procs = procs(Duration::from_secs(60)).capped(2);
    let launch = |n: &str| crate::env::Launch {
        name: Some(n.into()),
        vars: vec![("FG_TEST_W".into(), n.into())],
        ..Default::default()
    };
    for n in ["a", "b", "c", "d"] {
        let w = procs.take_in("t", &launch(n)).await.unwrap();
        procs.give(w);
        assert!(procs.tags().len() <= 2, "{} live workers after {n}, cap 2", procs.tags().len());
    }
    let mut held = vec![];
    for n in ["x", "y", "z"] {
        held.push(procs.take_in("t", &launch(n)).await.unwrap()); // calls in flight are never refused
    }
    held.into_iter().for_each(|w| procs.give(w));
    fg_testkit::eventually(Duration::from_secs(5), async || procs.tags().len() <= 2).await;
}

#[tokio::test]
async fn idle_workers_exit_with_no_lease_and_one_process_keeps_one_cap() {
    let launch = |n: &str| crate::env::Launch {
        name: Some(n.into()),
        vars: vec![("FG_TEST_W".into(), n.into())],
        ..Default::default()
    };
    let quick = Arc::new(procs(Duration::from_millis(100)));
    crate::budget::tend_every(&quick, usize::MAX);
    let pid = quick.take("t").await.map(|w| (w.pid(), quick.give(w)).0).unwrap();
    fg_testkit::eventually(Duration::from_secs(5), async || state(pid) == 'X').await; // no lease ends
    // The nodes of one process (embedded projects) share the machine: idle workers past one cap
    // exit, oldest first, whichever node holds them.
    let nodes = [Arc::new(procs(Duration::from_secs(60))), Arc::new(procs(Duration::from_secs(60)))];
    for (i, n) in ["a", "b", "c", "d"].into_iter().enumerate() {
        let node = &nodes[i % 2];
        node.give(node.take_in("t", &launch(n)).await.unwrap());
    }
    let first = nodes[0].workers()[0].process;
    tend(&[&*nodes[0], &*nodes[1]], 2).await;
    assert_eq!(nodes.iter().map(|n| n.tags().len()).sum::<usize>(), 2, "one cap for the process");
    assert_eq!(state(first), 'X', "the oldest idle worker went first");
    // A new worker of a node tended so makes room first: the cap holds between the ticks too.
    let registered =
        [Arc::new(procs(Duration::from_secs(60)).capped(2)), Arc::new(procs(Duration::from_secs(60)))];
    registered.iter().for_each(|n| crate::budget::tend_every(n, 2));
    for (node, n) in [(&registered[0], "e"), (&registered[1], "f"), (&registered[0], "g")] {
        node.give(node.take_in("t", &launch(n)).await.unwrap());
        assert!(registered.iter().map(|n| n.tags().len()).sum::<usize>() <= 2, "after {n}");
    }
}

fn a_call() -> fg_model::wire::Call {
    crate::stamp::call(&OpSpec::new("f", Key([1; 16]), "t", "m:f"), Key([2; 16]), empty(), &[])
}

/// A call on `slots`, echoed by its worker.
async fn echoed(slots: &Slots<'_>) -> bool {
    matches!(slots.call(a_call()).await.unwrap().recv().await.unwrap(), Some(Msg::Call(_)))
}

#[tokio::test]
async fn workers_idle_in_stage_slots_count_against_the_cap() {
    // A stage holds its slots' workers between calls until its lease ends, and the implicit workers
    // of different ops never share one: one job's stages held 157 workers past a cap of 12.
    let procs = Arc::new(procs(Duration::from_secs(60)).capped(2));
    let stage = |n: &str, slots: usize, warm: usize| {
        let (p, launch) = (procs.clone(), Launch { name: Some(n.into()), ..Launch::default() });
        let start: Start = Box::new(move || {
            let (p, l) = (p.clone(), launch.clone());
            Box::pin(async move { p.take_in("t", &l).await })
        });
        Slots::starting(slots, warm, start).pooled(procs.clone())
    };
    // Calls one at a time on a stage of two slots reuse its one worker up.
    let two = stage("h", 2, 0);
    assert!(echoed(&two).await && echoed(&two).await);
    assert_eq!(procs.workers().iter().filter(|w| w.name == "h").count(), 1, "one worker serves both calls");
    drop(two);
    let stages = ["a", "b", "c", "d"].map(|n| stage(n, 1, 0));
    let busy = stages[3].call(a_call()).await.unwrap(); // a call held open: its worker is never stopped
    for (slots, n) in stages[..3].iter().zip(["a", "b", "c"]) {
        assert!(echoed(slots).await, "stage {n} calls");
        assert!(procs.tags().len() <= 2, "{} live workers after stage {n}, cap 2", procs.tags().len());
    }
    assert!(echoed(&stages[0]).await, "a stage whose idle worker was stopped starts another");
    assert!(procs.tags().len() <= 2 && matches!(busy.recv().await.unwrap(), Some(Msg::Call(_))));
    // Workers started in the background that never got a call are idle in their slots too.
    let _started = ["e", "f", "g"].map(|n| stage(n, 1, 1));
    let all = || procs.shared.tags.lock().unwrap().iter().filter_map(Weak::upgrade).collect::<Vec<_>>();
    let begun = || all().iter().filter(|t| ["e", "f", "g"].contains(&t.name.as_str())).count();
    fg_testkit::eventually(Duration::from_secs(10), async || {
        tend(&[&*procs], 2).await;
        begun() == 3 && procs.tags().len() <= 2
    })
    .await;
}

#[tokio::test]
async fn a_second_call_at_once_starts_a_worker_of_its_own() {
    // It waited for the first slot's worker to start: a cold lease's workers started one at a time.
    let (procs, gate) = (Arc::new(procs(Duration::from_secs(60))), Arc::new(tokio::sync::Semaphore::new(0)));
    let (p, g, n) = (procs.clone(), gate.clone(), Arc::new(AtomicU64::new(0)));
    let start: Start = Box::new(move || {
        let (p, g, first) = (p.clone(), g.clone(), n.fetch_add(1, Relaxed) == 0);
        Box::pin(async move {
            if first {
                g.acquire().await.unwrap().forget(); // the first slot's worker starts once the gate opens
            }
            p.take("t").await
        })
    });
    let slots = Arc::new(Slots::starting(2, 1, start));
    let s = slots.clone();
    let first = tokio::spawn(async move { s.call(a_call()).await.unwrap() });
    for _ in 0..3 {
        tokio::task::yield_now().await; // the first call takes the first slot and waits for its start
    }
    let second = tokio::time::timeout(Duration::from_secs(10), slots.call(a_call())).await;
    assert!(second.is_ok_and(|c| c.is_ok()), "the second call went on while the first worker started");
    gate.add_permits(1);
    drop(first.await.unwrap());
    for (w, _) in slots.release().await {
        w.kill().await;
    }
}
