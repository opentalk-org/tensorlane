//! A dependency fingerprint binds the argument order exactly when it has to.
#[path = "../../../../base/tl-graph/tests/support/cogroup.rs"]
mod groups;
use super::support::Base;
use crate::facts::Projection;
use crate::{PlanRequest, derive_keys, finalize_plan};
use tl_core::{Map, Result};
use tl_graph::{OpKind, TargetPort};

#[test]
fn historical_cogroup_proofs_match_only_unchanged_domain_order() -> Result<()> {
    for named in [false, true] {
        let (mut graph, mut id) = groups::cogroup(&[""]);
        if named {
            let mut op = graph.nodes.remove(&id).unwrap();
            let OpKind::Compute { call, .. } = &mut op.kind else { panic!() };
            let mut arg = call.args.remove("pos:1").unwrap();
            let tl_graph::Arg::Input { value, .. } = &mut arg else { panic!() };
            *value = tl_graph::Projection::Slot("kw:payments".into());
            call.args.insert("kw:payments".into(), arg);
            let input = op.inputs.remove("pos:1").unwrap();
            op.inputs.insert("kw:payments".into(), input);
            id = graph.insert(op)?;
        }
        let req = PlanRequest {
            graph,
            targets: vec![TargetPort { node: id.clone(), port: None }],
            ..Default::default()
        };
        let base = Base::default();
        let (keys, spec) = derive_keys(&req, &(&base).into())?;
        let probe = super::sealed::seal(&spec, &base.nodes, 0);
        let result = finalize_plan(keys, &probe, &Map::new(), &Default::default())?;
        let op = &result.graph.nodes[&id];
        let nodes = &result.resolved.nodes;
        let old_order = Projection::fingerprint(
            &id,
            false,
            Projection::slots(op),
            |_, parent, port| {
                let parent = &nodes[parent];
                let table = &parent.tables[port];
                Some(Projection {
                    snapshot: &parent.snapshot_hash,
                    root: table.root.as_ref(),
                    ready: table.ready.as_ref(),
                })
            },
            None,
        )?;
        assert_eq!(nodes[&id].snapshot_hash != old_order, named);
    }
    Ok(())
}
