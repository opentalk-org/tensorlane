//! Fewer workers are free than an admission was planned for.
use super::*;
use tl_catalog::{Pricing, ProbeResult};
use tl_graph::PersistMode::Ephemeral;
use tl_plan::{PlanRequest, derive_keys, finalize_plan};
use tl_source::InMemoryVfs;

fn plan() -> Result<ExecutionPlan> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "ops.py",
        "def some(x: int) -> list[int]:\n    return [x]\ndef neg(x: int) -> int:\n    return -x\n\
         def total(xs: list[int], ys: list[int]) -> int:\n    return sum(xs) + sum(ys)\n",
    );
    repo.add(
        "main.tlane",
        "from \"ops.py\" import (some, neg, total)\nlet a = [{ z: 1 }, { z: 2 }]\nlet parts = some(a.z)\n\
         temp let live = [...parts pick { value as z }, ...a pick { z }]\nlet mid = neg(live.z)\n\
         let out = total(live.z, mid.value group all)\n",
    );
    let graph = tl_lang::Frontend::new(tl_sql::validate_view).compile(&repo)?;
    let request = PlanRequest::bind(graph, &["main.tlane:out".into()], "main".into(), None, None)?;
    let base = super::forms::support::Base::default();
    let (keys, spec) = derive_keys(&request, &(&base).into())?;
    let probe = ProbeResult { binding: spec.binding, epoch: 3, ..Default::default() };
    finalize_plan(keys, &probe, &Map::new(), &Pricing::default())
}

#[test]
fn a_temporary_producer_keeps_its_reader_when_another_parent_has_to_wait() -> Result<()> {
    // Regression: the whole subscription was dropped, and the producer failed
    // with "temporary output has no live subscriber".
    let plan = plan()?;
    let temporary = |i: &usize| plan.graph.nodes[&plan.stages[*i].node_id].persist == Ephemeral;
    for lost in [false, true] {
        let mut schedule = Schedule::new(&plan);
        let Some(Ready::Execute(mut chain)) =
            schedule.next(&plan, 16, &mut Map::<usize, ()>::new(), |_| Ok(None))?
        else {
            panic!("expected producer admission")
        };
        let mut stream = chain.streams.pop().unwrap();
        assert!(stream.temporary && stream.parents.len() == 2 && stream.eager.len() == 1);
        for earlier in &chain.streams {
            assert!(schedule.can_claim(earlier));
            schedule.claim(&plan, earlier);
        }
        // A stored parent can also be read later, a temporary one cannot.
        let runs = |i: &usize| temporary(i) != lost;
        assert_eq!(stream.narrow(&plan, runs), !lost);
        if lost {
            continue;
        }
        let reader = *stream.consumers.keys().next().unwrap();
        assert!(stream.parents.len() == 1 && temporary(&stream.parents[0]));
        assert!(stream.eager.is_empty() && stream.delayed.len() == 1);
        assert!(schedule.can_claim(&stream));
        schedule.claim(&plan, &stream);
        assert_eq!(schedule.waiting[&reader], 1, "it still waits for the other parent");
    }
    Ok(())
}
