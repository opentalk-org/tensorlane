use crate::leases::tests::{coordinator, lease, node, run};
use fg_model::ids::{FileId, Key};
use fg_model::part::{ChainRecord, LinkRecord};
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::wire::{Ended, Msg, Outcome, Part};
use fg_store::blobs::{PackWriter, hash, key};

#[tokio::test]
async fn a_rerun_starts_its_stored_chains_where_they_stopped() {
    let (c, _store) = coordinator().await;
    run(&c).await;
    let n = node(&c).await;
    let (stream, l) = lease(&n).await;
    // The lease's part commits a returned chain of two links; link 1's checkpoint is in its pack.
    let (call_key, checkpoint) = (Key([3; 16]), hash(b"state"));
    let mut pack = PackWriter::new(FileId(7777));
    pack.push(key(&checkpoint).unwrap(), fg_deps_dylib::fg_deps::bytes::Bytes::from_static(b"state"));
    let packs = vec![pack.finish(&c.0.store).await.unwrap()];
    let (kind, status, op_key) = (ChainKind::Source, ChainStatus::Returned, Key([7; 16]));
    let chains = vec![ChainRecord { call_key, op_key, block: 5, kind, status, links: 2, seed: 0 }];
    let link = |k: u64, state: Option<String>| LinkRecord {
        call_key,
        k,
        key: Key([k as u8; 16]),
        prev_state: Key([0; 16]),
        state,
        input_digest: Key([9; 16]),
        read_version: 0,
        reads: vec![],
        rows: vec![],
    };
    let links = vec![link(0, None), link(1, Some(checkpoint.clone()))];
    let (generation, table) = (l.generation, l.table);
    let part = Part { generation, table, seq: 1, chains, links: links.clone(), packs, ..Part::default() };
    let publish = n.open(&format!("publish/{}/{}", generation.0, table.0)).await.unwrap();
    publish.send(Msg::Part(Box::new(part))).await.unwrap();
    assert!(matches!(publish.recv().await, Ok(Some(Msg::Ack { seq: 1, .. }))));
    let stored = c.0.catalog.chains(&[call_key]).await.unwrap();
    assert!(stored.len() == 1 && stored[0].table_id == table && stored[0].job == l.job, "{stored:?}");
    let ended = Ended { generation, last: vec![(table, 1)], outcome: Outcome::Done };
    stream.send(Msg::Ended(ended)).await.unwrap();
    c.wait(l.job).await.unwrap();
    // A rerun restarts after the last link, from link 1's state.
    run(&c).await;
    let (_s, again) = lease(&n).await;
    let [start] = &again.state.chains[..] else { panic!("one stored chain: {:?}", again.state.chains) };
    assert_eq!((start.call_key, start.block, start.from, &start.links[..]), (call_key, 5, 2, &links[1..]));
    assert!(start.state_at.iter().all(Option::is_some), "every link's checkpoint is located");
}
