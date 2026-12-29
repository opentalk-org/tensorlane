//! Actor calls from outside.
use std::sync::Arc;

use tl_core::Error;
use tl_engine::{ActorInvoke, Engine};
use tl_refs::RefKeys;

use crate::faults::{Fault, FaultyRefs, Verb};
use crate::rig::{Rig, caller};
use crate::worker::Calls;

fn call(payload: &str) -> ActorInvoke {
    ActorInvoke {
        actor: "counter".into(),
        lifetime: "main/counter".into(),
        method: "add".into(),
        payload: payload.into(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_calls_advance_one_after_another_and_fence_the_old_owner() {
    let rig = Rig::new();
    let first = rig.engine.invoke_actor(&caller(), call("5")).await.unwrap();
    assert_eq!((first.seq, first.checkpoint.epoch, first.payload), (1, 1, b"5".to_vec()));
    let calls = (0..4).map(|_| {
        let engine = rig.engine.clone();
        tokio::spawn(async move { engine.invoke_actor(&caller(), call("1")).await.unwrap().seq })
    });
    let mut seen = Vec::new();
    for call in calls.collect::<Vec<_>>() {
        seen.push(call.await.unwrap());
    }
    seen.sort_unstable();
    assert_eq!(seen, [2, 3, 4, 5]);
    // A failed call leaves no trace.
    assert!(rig.engine.invoke_actor(&caller(), call("nothing")).await.is_err());

    let other = Rig::reopen(rig.dir.clone(), Calls::default(), |builder| builder);
    let taken = other.engine.invoke_actor(&caller(), call("10")).await.unwrap();
    assert_eq!((taken.seq, taken.checkpoint.epoch, taken.payload), (6, 2, b"19".to_vec()));
    // The first process learns that it lost the actor, and may then claim it again.
    assert_eq!(rig.engine.invoke_actor(&caller(), call("1")).await.unwrap_err(), Error::PlanStale);
    let again = rig.engine.invoke_actor(&caller(), call("1")).await.unwrap();
    assert_eq!((again.seq, again.checkpoint.epoch, again.payload), (7, 3, b"20".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_costs_one_ref_write_whose_answer_may_get_lost() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::default(), refs.clone(), |builder| builder);
    let key = RefKeys::actor("main/counter");
    rig.engine.invoke_actor(&caller(), call("5")).await.unwrap();
    refs.take("");
    rig.engine.invoke_actor(&caller(), call("1")).await.unwrap();
    assert_eq!(refs.take(&key), [Verb::Swap]);

    // The write arrived, so the call counts.
    refs.rule(|verb, _| if verb == Verb::Swap { Fault::Lose } else { Fault::None });
    let reply = rig.engine.invoke_actor(&caller(), call("1")).await.unwrap();
    assert_eq!((reply.seq, reply.payload), (3, b"7".to_vec()));
    // This one never did.
    refs.rule(|verb, _| if verb == Verb::Swap { Fault::Refuse } else { Fault::None });
    assert!(rig.engine.invoke_actor(&caller(), call("1")).await.is_err());
    refs.rule(|_, _| Fault::None);
    let reply = rig.engine.invoke_actor(&caller(), call("1")).await.unwrap();
    assert_eq!((reply.seq, reply.payload), (4, b"8".to_vec()));
}
