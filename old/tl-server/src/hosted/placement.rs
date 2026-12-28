//! Bind the eligible sessions at admission. A native executable is local
//! to its builder. Other runs can use independent lanes concurrently.
use super::*;

pub(super) fn attach(
    project: Project<Provider>,
    pool: Arc<Nodes>,
    authority: Arc<Authority>,
) -> Project<Provider> {
    let workers = pool.clone();
    project.with_placement(
        Arc::new(move |caller, names, profiles, native| {
            let secrets = authority.secrets(&caller.principal, names)?;
            let workers = pool.0.lock().unwrap();
            let mut lanes = workers
                .iter()
                .filter(|w| {
                    !w.query.is_closed()
                        && (names.is_empty() || w.trusted)
                        && (!native || w.native && profiles.iter().all(|p| w.profiles.contains_key(*p)))
                })
                .flat_map(|w| w.compute.iter().take(w.slots).enumerate().map(move |(i, slot)| (i, w, slot)))
                .collect::<Vec<_>>();
            lanes.sort_by_key(|(i, _, slot)| (Arc::strong_count(slot), *i));
            if native && let Some((_, first, _)) = lanes.first().copied() {
                lanes.retain(|(_, worker, _)| worker.id == first.id);
            }
            let Some((_, first, slot)) = lanes.first().copied() else { return Ok(None) };
            if !profiles.iter().all(|p| lanes.iter().any(|(_, w, _)| w.profiles.contains_key(*p))) {
                return Ok(None);
            }
            let builder = slot.clone();
            let waiting = pool.crowd().clone();
            let connected = first.query.clone();
            let mut launch = Vec::new();
            let sessions = Arc::new(peers::Links::default());
            let sources = Arc::new(Mutex::new(tl_core::Map::new()));
            let links = Arc::new(Mutex::new(tl_core::Map::new()));
            for (_, worker, slot) in lanes {
                let first: Placed = (
                    slot.clone(),
                    worker.query.clone(),
                    peers::Peers {
                        pool: pool.clone(),
                        trusted: worker.trusted,
                        local: worker.peer.clone(),
                        sources: sources.clone(),
                        sessions: sessions.clone(),
                        links: links.clone(),
                    },
                );
                let (id, secrets) = (worker.id.clone(), secrets.clone());
                let crowd = pool.crowd().clone();
                launch.push(tl_coord::ComputeSlot {
                    worker: worker.id.clone(),
                    profiles: Some(worker.profiles.clone()),
                    heartbeat: Some(worker.pulse.subscribe()),
                    execute: Arc::new(move |job, source, access, stop, events| {
                        let placed = (first.clone(), id.clone(), secrets.clone(), crowd.clone());
                        Box::pin(compute(placed, job, source, access, stop, events))
                    }),
                });
            }
            Ok(Some((
                launch,
                Some((
                    Arc::new(move |job, source, request, mut stop| {
                        let (slot, crowd) = (builder.clone(), waiting.clone());
                        let online = connected.clone();
                        Box::pin(async move {
                            let execute = async {
                                assignment::execute(
                                    (slot, crowd),
                                    online.clone(),
                                    &job,
                                    JobPayload::Build(request),
                                    move || source.pack_assignment(),
                                    &Default::default(),
                                    None,
                                )
                                .await??
                                .try_into()
                                .map_err(|_| invalid("invalid build events"))
                            };
                            tokio::select! {
                                _=online.closed()=>Err(runtime("build node disconnected")),
                                _=stop.wait_for(|b|*b)=>Err(runtime("build cancelled")),
                                result=execute=>result,
                            }
                        })
                    }),
                    1,
                )),
            )))
        }),
        move || workers.inventory(),
    )
}

type Placed = (Slot, mpsc::Sender<Work>, peers::Peers);
type Secrets = Arc<tl_core::Map<String, tl_job::SecretGrant>>;
// A failed lane is a lost node only if its heartbeat ends as well. A
// replacement must join, or free a slot, before the wait expires.
const LOSS_GRACE: Duration = Duration::from_secs(12);
const REPLACE_WAIT: Duration = Duration::from_secs(30);
const REPLACEMENTS: usize = 2;

/// Run the lease and replay it on another node if its producer is lost.
/// Only a rewound isolated grant can replay: no subscriber observed the lost
/// prefix, so no provisional descendant can publish it. Everything else fails.
async fn compute(
    (mut placed, mut worker, secrets, crowd): (Placed, String, Secrets, tl_coord::Crowd),
    job: Arc<tl_job::JobAssignment>,
    source: Arc<tl_repo::GitVfs>,
    access: &mut tl_store::JobAccess<Provider>,
    mut stop: watch::Receiver<bool>,
    events: mpsc::Sender<tl_job::JobEvent>,
) -> Result<()> {
    let cancelled = || runtime("assignment cancelled");
    for replaced in 0..=REPLACEMENTS {
        let (slot, online, peers) = placed.clone();
        let pack = {
            let source = source.clone();
            move || source.pack_assignment()
        };
        let compute = JobPayload::Compute(&mut *access);
        let attempt = assignment::execute(
            (slot, crowd.clone()),
            online.clone(),
            &job,
            compute,
            pack,
            &secrets,
            Some(&peers),
        );
        // Decide after the attempt is dropped so the grant can be rewound.
        let failure = tokio::select! {
            _ = online.closed() => None,
            _ = stopped(&mut stop) => return Err(cancelled()),
            result = attempt => match result {
                Ok(result) => {
                    for event in result? {
                        events.send(event).await.map_err(runtime)?;
                    }
                    return Ok(());
                }
                Err(error) => Some(error),
            },
        };
        if let Some(error) = failure {
            tokio::select! {
                _ = stopped(&mut stop) => return Err(cancelled()),
                lost = timeout(LOSS_GRACE, online.closed()) => if lost.is_err() { return Err(error) },
            }
        }
        if replaced == REPLACEMENTS || !replayable(&job) || !access.rewind()? {
            break;
        }
        // Later readers must not route to the lost node's peer spool.
        peers.sources.lock().unwrap().retain(|_, p| !Arc::ptr_eq(&p.lane, &peers.local.lane));
        let deadline = tokio::time::Instant::now() + REPLACE_WAIT;
        (placed, worker) = loop {
            if let Some(found) = replacement(&peers, &worker, &job) {
                break found;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(runtime("worker heartbeat lost and no replacement node joined"));
            }
            tokio::select! {
                _ = stopped(&mut stop) => return Err(cancelled()),
                _ = tokio::time::sleep(Duration::from_millis(250)) => (),
            }
        };
        eprintln!("replaying lease {} on replacement node", job.lease.run);
    }
    Err(runtime("worker heartbeat lost"))
}

// Never hold the non-Send watch guard across a later await.
async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|b| *b).await;
}

// A native executable is local to the node that built it. A split SQL
// projection pairs the lease with a second node under a lease-derived id.
fn replayable(job: &tl_job::JobAssignment) -> bool {
    let tl_job::JobTask::Execute(work) = &job.task else { return false };
    let op = &work.operation;
    tl_job::RustSource::calls(&op.kind).next().is_none()
        && op.selection_slot() != Some("$in0")
        && matches!(tl_coord::ordered_keys(op), Ok(None))
}

/// The replacement inherits the lease unchanged. It must offer the same
/// profile GPU count and admitted resources, and trust when secrets are
/// granted. Rank by idle slots, then headroom and stable identity.
fn replacement(peers: &peers::Peers, lost: &str, job: &tl_job::JobAssignment) -> Option<(Placed, String)> {
    let tl_job::JobTask::Execute(work) = &job.task else { return None };
    let profile = work.operation.hints.get("profile");
    let secret = !work.operation.secret_names().is_empty();
    let need = &job.resources;
    let workers = peers.pool.0.lock().unwrap();
    let idle = |w: &Worker| -> Vec<Slot> {
        w.compute.iter().take(w.slots).filter(|s| s.try_lock().is_ok_and(|s| s.is_some())).cloned().collect()
    };
    let (worker, slots): (&Worker, Vec<Slot>) = workers
        .iter()
        .filter(|w| {
            w.id != lost
                && !w.query.is_closed()
                && (w.trusted || !secret)
                // A profile caps GPU shares at its devices; without one, the
                // node's free devices do.
                && profile.map_or(w.limits.gpu_millis, |p| w.profiles.get(p).map_or(0, |n| n * 1000))
                    >= need.gpu_millis
                && (profile.is_none_or(|p| w.profiles.contains_key(p)))
                && w.limits.vram_bytes >= need.vram_bytes
                && w.limits.cpu_millis >= need.cpu_millis
                && w.limits.ram_bytes >= need.ram_bytes
                && w.limits.disk_bytes >= need.disk_bytes
        })
        .map(|w| (w, idle(w)))
        .filter(|(_, slots)| !slots.is_empty())
        .max_by_key(|(w, slots)| (slots.len(), w.limits.compute_slots(), std::cmp::Reverse(w.id.clone())))?;
    let local = peers::Peers { trusted: worker.trusted, local: worker.peer.clone(), ..peers.clone() };
    Some(((slots[0].clone(), worker.query.clone(), local), worker.id.clone()))
}
