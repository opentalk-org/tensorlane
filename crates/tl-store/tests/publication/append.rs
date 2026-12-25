use super::*;
use tl_graph::{ComputeShape, InputRef, Runtime};
use tl_store::{Edit, Editable, JobBase};

#[tokio::test]
async fn growth_requires_the_whole_new_block_and_exact_prior_membership() -> Result<()> {
    let (_dir, s) = store();
    let node = source(&s).await?;
    let mut op = job();
    op.kind =
        OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, call: Box::default() };
    op.inputs.insert("row".into(), InputRef { node: node.clone(), port: None, column: None });
    op.inputs.insert("pos:0".into(), InputRef { node: node.clone(), port: None, column: Some(1) });
    let parent = s.history().snapshot("main")?.nodes[&node].tables[""].root.clone().unwrap();
    let initial = s.tables().aligned(&parent, &schema(), &batch(vec![1, 2], vec![13, 14])).await?;
    let proof = s.seal(&op, "parents", Map::from([("".into(), initial)]), 2)?;
    let target = TargetPort { node: node.clone(), port: None };
    s.edit(s.head("main")?, target, Edit::Append(batch(vec![3, 4], vec![5, 6]))).await?;
    let head = s.head("main")?;
    let driver = s.history().snapshot("main")?.nodes[&node].tables[""].clone();
    let key = |n: u64| UnitKey::Chunk(format!("{n:016x}"));
    let destination = || Destination { unit: key(1), ..dest(&op) };
    let select = |i, rows| {
        let index = s.index_changes([(key(i), rows)])?;
        Ok::<_, Error>(index)
    };
    let change = select(1, vec![0, 1])?;
    for case in ["short", "ordinal", "offset", "domain", "valid"] {
        s.begin_run(&head, &git(case), head.expected.clone(), Some(("plan", 0)))?;
        let mut input = driver.clone();
        let delta = match case {
            "short" => select(1, vec![0])?,
            "ordinal" => select(0, vec![0, 1])?,
            "offset" => select(1, vec![1, 2])?,
            "domain" => {
                input.root.as_mut().unwrap().domain = "other".into();
                change.clone()
            }
            _ => change.clone(),
        };
        let step = s.tables().map_step(&delta, None, 1)?;
        let unit = step.change().unit.clone();
        let issued = s.grant_job(
            &head,
            case,
            &op,
            &unit,
            |_| Some(&input),
            Some(JobBase::Selected(Box::new(step), &proof)),
        );
        if matches!(case, "short" | "ordinal") {
            assert!(issued.is_err(), "issued invalid tail {case}");
            continue;
        }
        let (grant, writer) = issued?;
        let initial_io = s.traffic();
        let result = writer.persist(destination(), stream::iter([Ok(batch(vec![3, 4], vec![15, 16]))])).await;
        assert_eq!(s.traffic().gets, initial_io.gets, "old payload read");
        match case {
            "offset" => {
                assert!(
                    matches!(result,Err(Error::Definition(msg)) if msg.contains("row positions")),
                    "noncontiguous tail accepted"
                );
                assert_eq!(s.traffic().puts, initial_io.puts);
            }
            "domain" => assert!(matches!(result, Err(Error::PlanStale)), "wrong tail membership accepted"),
            _ => {
                let mut receipt = claim(&op, result?, writer.coverage(2)?);
                receipt.unit = key(1);
                let root = finish(&s, &op, grant, receipt)?;
                let expected = s
                    .tables()
                    .aligned(
                        driver.root.as_ref().unwrap(),
                        &schema(),
                        &batch(vec![1, 2, 3, 4], vec![13, 14, 15, 16]),
                    )
                    .await?;
                assert_eq!(root, expected, "different from clean evaluation");
            }
        }
    }
    assert_eq!(head, s.head("main")?);
    Ok(())
}

#[tokio::test]
async fn filtered_rows_and_arbitrary_worker_frames_preserve_empty_blocks_and_ids() -> Result<()> {
    use arrow_array::Int64Array;
    use tl_catalog::ResolvedTable;
    let (_dir, s) = store();
    let node = LineageId("parent".into());
    let keys: Vec<i64> = (0..8199).collect();
    let values = |ids: &[i64]| ids.iter().map(|x| x * 17 + 3).collect();
    let parent = s.tables().ingest(&node, &schema(), &batch(keys.clone(), values(&keys))).await?;
    s.history().put_source(&s.head("main")?, &node, &parent)?;
    let remove = |k: &i64| *k < 2048 || (4096..6144).contains(k) || *k == 3165 || *k >= 8192;
    let deleted: Vec<_> = keys.iter().copied().filter(remove).collect();
    let keep: Vec<_> = keys.iter().copied().filter(|k| !remove(k)).collect();
    let changes = batch(deleted.clone(), values(&deleted)).project(&[0]).unwrap();
    s.edit(s.head("main")?, TargetPort { node: node.clone(), port: None }, Edit::DeleteKeys(changes)).await?;
    let driver = s.history().snapshot("main")?.nodes[&node].tables[""].clone();
    let head = s.head("main")?;
    let root = driver.root.as_ref().unwrap();
    assert_eq!(root.blocks, 5);
    let prior = ResolvedTable { ready: None, root: Some(parent), schema: schema() };
    let mut op = job();
    op.kind =
        OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, call: Box::default() };
    op.inputs.insert("row".into(), InputRef { node: node.clone(), port: None, column: None });
    op.inputs.insert("pos:0".into(), InputRef { node, port: None, column: Some(1) });
    let issue = |run: &str| {
        s.begin_run(&head, &git(run), head.expected.clone(), Some(("plan", 0)))?;
        s.grant_job(
            &head,
            run,
            &op,
            &dest(&op).unit,
            |slot| Some(if slot == "row" { &driver } else { &prior }),
            None,
        )
    };
    let expected = batch(keep.clone(), keep.iter().map(|n| n + 1).collect());
    let (guard, failed) = issue("short")?;
    let start = s.traffic();
    let result = failed.persist(dest(&op), stream::iter([Ok(expected.slice(0, keep.len() - 1))])).await;
    assert!(matches!(result, Err(Error::Definition(msg)) if msg.contains("incomplete dense result")));
    assert!(failed.coverage(keep.len() as u64 - 1).is_err());
    drop(guard);
    assert_eq!(s.traffic().puts, start.puts, "premature pack write");
    let (grant, writer) = issue("full")?;
    let mut scan = writer.input("pos:0", &dest(&op).unit)?;
    let mut actual = Vec::new();
    while let Some(frame) = scan.try_next().await? {
        let v = frame.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        actual.extend_from_slice(v.values());
    }
    assert_eq!(actual, values(&keep));
    let before = s.traffic();
    let frames = [expected.slice(0, 127), expected.slice(127, 2100), expected.slice(2227, keep.len() - 2227)];
    let receipt = writer.persist(dest(&op), stream::iter(frames.map(Ok))).await?;
    assert_eq!(s.traffic().gets, before.gets);
    assert_eq!(s.traffic().puts, before.puts + 1);
    let out = finish(&s, &op, grant, claim(&op, receipt, writer.coverage(keep.len() as u64)?))?;
    assert_eq!(out.domain, root.domain);
    assert_eq!(out.blocks, 5);
    for block in 0..5 {
        let positions = s.tables().row_ids(&out.content, block)?;
        assert_eq!(
            positions,
            keep.iter().map(|&k| k as u64).filter(|k| *k / 2048 == block).collect::<Vec<_>>()
        );
    }
    assert_eq!(out, s.tables().aligned(root, &schema(), &expected).await?);
    Ok(())
}

#[tokio::test]
async fn selected_prefix_cannot_publish_or_move_between_runs() -> Result<()> {
    use tl_store::JobResult;
    let (_root, s) = store();
    let node = source(&s).await?;
    let target = TargetPort { node: node.clone(), port: None };
    s.edit(s.head("main")?, target.clone(), Edit::Append(batch(vec![3, 4], vec![5, 6]))).await?;
    let driver = s.history().snapshot("main")?.nodes[&node].tables[""].clone();
    let parent = driver.root.as_ref().unwrap();
    let mut op = job();
    op.kind =
        OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, call: Box::default() };
    op.inputs.insert("row".into(), tl_graph::InputRef { node: node.clone(), port: None, column: None });
    let prior = s.tables().aligned(parent, &schema(), &batch(vec![1, 2, 3, 4], vec![13, 14, 15, 16])).await?;
    let proof = s.seal(&op, "previous", Map::from([("".into(), prior.clone())]), 4)?;
    let key = |n: u64| UnitKey::Chunk(format!("{n:016x}"));
    let index = s.index_changes([(key(0), vec![1]), (key(1), vec![0])])?;
    let head = s.head("main")?;
    for case in ["written", "operation", "partial", "scope", "index", "dependency", "complete"] {
        let git = git(case);
        s.begin_run(&head, &git, head.expected.clone(), Some(("plan", 0)))?;
        let candidate = CommitManifest {
            git,
            branch: head.branch.clone(),
            parent: head.expected.clone(),
            nodes: s.history().snapshot("main")?.nodes,
            targets: vec![target.clone()],
            status: "complete".into(),
            eviction_epoch: head.eviction_epoch,
            ..Default::default()
        };
        let issue = |run: &str, step: tl_table::MapStep| {
            let unit = step.change().unit.clone();
            s.grant_job(
                &head,
                run,
                &op,
                &unit,
                |_| Some(&driver),
                Some(JobBase::Selected(Box::new(step), &proof)),
            )
        };
        let (grant, writer) = issue(case, s.tables().map_step(&index, None, 1)?)?;
        let dst = |n| Destination { unit: key(n), ..dest(&op) };
        let output = writer.persist(dst(0), stream::iter([Ok(batch(vec![2], vec![114]))])).await?;
        if case == "written" {
            assert!(
                matches!(s.publish(head.clone(),candidate).await,Err(Error::Definition(msg)) if msg.contains("outstanding")),
                "published written but unaccepted selection"
            );
            continue;
        }
        let receipt = claim(&op, output, writer.coverage(1)?);
        let receipt = tl_work::UnitReceipt { unit: key(0), ..receipt };
        if case == "operation" {
            let other = OpNode { op_hash: "other".into(), ..op.clone() };
            assert!(
                matches!(s.seal_job(&other, grant, None, |_| Ok(receipt)), Err(Error::PlanStale)),
                "accepted a different operation"
            );
            continue;
        }
        let JobResult::Continue(prefix) = s.seal_job(&op, grant, None, |_| Ok(receipt))? else {
            panic!("certified a partial selection");
        };
        if case == "partial" {
            assert!(
                matches!(s.publish(head.clone(),candidate).await,Err(Error::Definition(msg)) if msg.contains("outstanding")),
                "published prefix before final block"
            );
            continue;
        }
        if case == "index" {
            let other = s.index_changes([(key(0), vec![1]), (key(1), vec![1])])?;
            assert!(
                matches!(s.tables().map_step(&other, Some(prefix), 1), Err(Error::PlanStale)),
                "changed selection index"
            );
            continue;
        }
        let step = s.tables().map_step(&index, Some(prefix), 1)?;
        if case == "scope" {
            assert!(matches!(issue("partial", step), Err(Error::PlanStale)), "crossed runs");
            continue;
        }
        let (grant, writer) = issue(case, step)?;
        let output = writer.persist(dst(1), stream::iter([Ok(batch(vec![3], vec![115]))])).await?;
        let mut receipt = claim(&op, output, writer.coverage(1)?);
        receipt.unit = key(1);
        if case == "dependency" {
            receipt.dependencies = "new".into();
            assert!(
                matches!(s.seal_job(&op, grant, None, |_| Ok(receipt)), Err(Error::PlanStale)),
                "changed dependencies"
            );
            continue;
        }
        let JobResult::Complete(done, changes) = s.seal_job(&op, grant, None, |_| Ok(receipt))? else {
            panic!("missing final certificate");
        };
        let expected =
            s.tables().aligned(parent, &schema(), &batch(vec![1, 2, 3, 4], vec![13, 114, 115, 16])).await?;
        assert_eq!(done.ports[""], expected);
        assert_eq!(done.coverage.scopes, 4);
        assert_eq!(changes[""].previous, prior.content);
        assert_eq!(changes[""].current, expected.content);
        assert_eq!(changes[""].selection, index);
    }
    assert_eq!(s.head("main")?, head);
    Ok(())
}

/// A lease names exactly its logical parent selection. Changes that are
/// outside this bounded range affect later grants only.
#[test]
fn parent_selection_names_only_its_ordered_interval() -> Result<()> {
    let (_dir, s) = store();
    let slice = |extra, first, second| -> Result<_> {
        let block = |n: u64| UnitKey::Chunk(format!("{n:016x}"));
        let mut units = vec![(block(2), vec![first]), (block(second), vec![5, 6])];
        if extra {
            units.push((block(8), vec![0]));
        }
        let index = s.index_changes(units)?;
        let step = s.tables().map_step(&index, None, 2)?;
        assert_eq!(step.parts().len(), 2);
        assert_eq!(step.change().rows, 3);
        Ok((step.change().unit.clone(), step.change().positions.clone()))
    };
    let a = slice(false, 0, 3)?;
    let b = slice(true, 0, 3)?;
    assert_eq!(a, b, "unassigned suffix leaked into the parent selection");
    let other = slice(false, 0, 7)?;
    assert_ne!(a.0, other.0, "changed unit lost its identity");
    assert_ne!(a.0, slice(false, 1, 3)?.0, "changed mask reused the parent unit");
    assert_ne!(a.1, slice(false, 1, 3)?.1, "changed positions lost their identity");
    Ok(())
}
