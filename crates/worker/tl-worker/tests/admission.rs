//! Admission across concurrent owners, the prefetch window and what a node measures of itself.
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use support::{soon, until};
use tl_types::PeerInfo;
use tl_worker::{AdmissionBudget, AdmissionController, HostCapacity, PrefetchWindow};
use tokio::sync::Notify;

fn ram(bytes: u64) -> AdmissionBudget {
    AdmissionBudget { ram_bytes: bytes, ..Default::default() }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_owners_never_oversubscribe() {
    let admission = AdmissionController::new(ram(100));
    let (used, peak) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let owners: Vec<_> = (0..64)
        .map(|owner: u64| {
            let (admission, used, peak) = (admission.clone(), used.clone(), peak.clone());
            tokio::spawn(async move {
                let need = 7 + owner % 30;
                for _ in 0..50 {
                    let guard = admission.admit(&ram(need)).await.unwrap();
                    peak.fetch_max(used.fetch_add(need, Ordering::SeqCst) + need, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    used.fetch_sub(need, Ordering::SeqCst);
                    drop(guard);
                }
            })
        })
        .collect();
    for owner in owners {
        soon(owner).await.unwrap();
    }
    assert!((1..=100).contains(&peak.load(Ordering::SeqCst)));
    assert_eq!(admission.available(), admission.total());
}

#[tokio::test]
async fn oversubscription_is_refused_or_waits() {
    let admission = AdmissionController::new(ram(10));
    let held = admission.try_admit(&ram(6)).unwrap();
    assert!(admission.try_admit(&ram(5)).is_none());
    assert_eq!((held.held(), admission.available()), (ram(6), ram(4)), "a refusal takes nothing");
    let gpu = AdmissionBudget { gpu_millis: 1, ..ram(1) };
    assert!(admission.admit(&gpu).await.is_err(), "it would never fit");

    let waits = tokio::spawn({
        let admission = admission.clone();
        async move { admission.admit(&ram(5)).await.unwrap().held() }
    });
    // Smaller work passes the one that waits.
    drop(soon(admission.admit(&ram(4))).await.unwrap());
    assert!(!waits.is_finished());
    drop(held);
    assert_eq!(soon(waits).await.unwrap(), ram(5));
}

#[tokio::test]
async fn errors_and_cancellation_release_everything() {
    let admission = AdmissionController::new(ram(10));
    let fails = async {
        let _guard = admission.admit(&ram(10)).await?;
        Err::<(), _>(tl_core::invalid("the unit failed"))
    };
    assert!(fails.await.is_err());
    assert_eq!(admission.available(), ram(10));

    let started = Arc::new(Notify::new());
    let work = tokio::spawn({
        let (admission, started) = (admission.clone(), started.clone());
        async move {
            let _guard = admission.admit(&ram(10)).await.unwrap();
            started.notify_one();
            std::future::pending::<()>().await;
        }
    });
    soon(started.notified()).await;
    assert_eq!(admission.available(), ram(0));
    // One that still waits leaves no trace either.
    let waits = tokio::spawn({
        let admission = admission.clone();
        async move { drop(admission.admit(&ram(1)).await) }
    });
    tokio::task::yield_now().await;
    waits.abort();
    work.abort();
    until("the release", || admission.available() == ram(10)).await;
}

#[tokio::test]
async fn the_prefetch_window_is_bounded_by_units_and_by_memory() {
    let admission = AdmissionController::new(ram(10));
    let window = PrefetchWindow::new(2, admission.clone());
    let (first, _second) = (window.enter().await.unwrap(), window.enter().await.unwrap());
    let third = tokio::spawn({
        let window = window.clone();
        async move { drop(window.enter().await.unwrap()) }
    });
    tokio::task::yield_now().await;
    assert!(!third.is_finished());
    drop(first);
    soon(third).await.unwrap();

    let running = admission.try_admit(&ram(7)).unwrap();
    assert!(window.reserve(4).is_none(), "running work comes first");
    let inputs = window.reserve(3).unwrap();
    assert_eq!(admission.available(), ram(0));
    drop((inputs, running));
    assert_eq!(admission.available(), ram(10));
}

#[test]
fn a_node_advertises_what_it_measured() {
    let host = HostCapacity::sample(&std::env::temp_dir(), Default::default()).unwrap();
    assert!(host.budget.cpu_millis > 0 && host.budget.ram_bytes > 0 && host.resident_bytes > 0);
    let info = host.advertise(PeerInfo { peer_id: "local".into(), ..Default::default() });
    assert_eq!(info.peer_id, "local");
    assert_eq!(info.ram_bytes, host.budget.ram_bytes);
    assert!(info.heartbeat_ms > 0, "peers drop a node without a recent heartbeat");
}
