use super::*;
use std::time::{Duration, Instant};
use tl_storage::Traffic;
use tl_store::DatabaseStats;

struct Trial {
    start: Instant,
    db: DatabaseStats,
    objects: Traffic,
}
impl Trial {
    fn begin(s: &Store<Local>) -> Self {
        Self { start: Instant::now(), db: s.stats(), objects: s.traffic() }
    }
    fn report(self, s: &Store<Local>, name: &str, times: &mut [Duration]) {
        times.sort();
        let n = times.len();
        let avg = |value: u64| value as f64 / n as f64;
        let db = s.stats();
        let io = s.traffic();
        let rss = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        let peak = rss.lines().find(|line| line.starts_with("VmHWM")).unwrap_or("unavailable");
        eprintln!(
            "{name} n={n} total={:?} p50={:?} p95={:?} queries={:.2} tx={:.2} write_tx={:.2} db_bytes={:.0}/{:.0} pages={:.2}/{:.2} objects={:.2} gets={:.2} puts={:.2} object_bytes={:.0}/{:.0} {peak}",
            self.start.elapsed(),
            times[n / 2],
            times[(95 * n / 100).min(n - 1)],
            avg(db.queries - self.db.queries),
            avg(db.transactions - self.db.transactions),
            avg(db.writes - self.db.writes),
            avg(db.bytes_read - self.db.bytes_read),
            avg(db.bytes_written - self.db.bytes_written),
            avg(db.pages_read - self.db.pages_read),
            avg(db.pages_written - self.db.pages_written),
            avg(io.requests - self.objects.requests),
            avg(io.gets - self.objects.gets),
            avg(io.puts - self.objects.puts),
            avg(io.bytes_read - self.objects.bytes_read),
            avg(io.bytes_written - self.objects.bytes_written)
        );
    }
}
#[tokio::test]
async fn persisted_operations() -> Result<()> {
    let (_root, s) = catalog();
    let (req, id, out) = audio::clips();
    let large = std::env::var_os("TL_SCALE").is_some();
    let (rows, n) = if large { (100_000, 101) } else { (500, 3) };
    let values = (0..rows).map(|i| format!("example {i}")).collect::<Vec<_>>();
    let strings = values.iter().map(String::as_str).collect::<Vec<_>>();
    let row = data(&[("value", strings), ("label", vec!["x"; rows])]);
    let source = Trial::begin(&s);
    let started = Instant::now();
    let root = s.tables().ingest(&id, &req.graph.nodes[&id].outputs[""], &row).await?;
    s.history().put_source(&s.head("main")?, &id, &root)?;
    source.report(&s, "source ingest", &mut [started.elapsed()]);
    let mut p = prepare(&s, &req).await?;
    let node = &p.graph.nodes[&out];
    let out_data = data(&[("value", vec!["constant"; rows])]);
    let result = s.tables().aligned(&root, &node.outputs[""], &out_data).await?;
    let proof = s.seal(
        node,
        &p.resolved.nodes[&out].snapshot_hash,
        Map::from([(String::new(), result)]),
        rows as u64,
    )?;
    p.complete_stage(StageCompletion {
        stage: 0,
        plan_hash: p.plan_hash.clone(),
        proof,
        changes: Map::new(),
    })?;
    publish(&s, p, "initial").await?;
    let mut times = Vec::new();
    let warm = Trial::begin(&s);
    for _ in 0..n {
        let start = Instant::now();
        assert!(prepare(&s, &req).await?.stages.is_empty());
        times.push(start.elapsed())
    }
    assert_eq!(s.traffic().requests, warm.objects.requests);
    warm.report(&s, "cached plan", &mut times);
    times.clear();
    let run = Trial::begin(&s);
    for i in 0..n {
        let start = Instant::now();
        let p = prepare(&s, &req).await?;
        let head = s.head("main")?;
        let git = git(i);
        s.begin_run(&head, &git, head.expected.clone(), None)?;
        let m = CommitManifest {
            nodes: p.resolved.nodes,
            targets: p.targets,
            git,
            parent: head.expected.clone(),
            eviction_epoch: head.eviction_epoch,
            branch: "main".into(),
            status: "complete".into(),
            ..Default::default()
        };
        assert!(matches!(s.publish(head, m).await?, Publication::Advanced(_)));
        times.push(start.elapsed());
    }
    assert_eq!(s.traffic().requests, run.objects.requests);
    run.report(&s, "cached plan + register + publish", &mut times);
    times.clear();
    let changed = Trial::begin(&s);
    for i in 0..n {
        let start = Instant::now();
        replace(&s, &id, 1, &format!("new-{i}")).await?;
        times.push(start.elapsed())
    }
    assert_eq!(s.traffic().gets - changed.objects.gets, n as u64);
    assert_eq!(s.traffic().puts - changed.objects.puts, n as u64);
    changed.report(&s, "one cell", &mut times);
    assert!(prepare(&s, &req).await?.stages.is_empty());
    Ok(())
}
fn git(i: usize) -> GitRun {
    GitRun { run_id: format!("cached-{i}"), git_sha: format!("{:040x}", i + 1), ..Default::default() }
}
