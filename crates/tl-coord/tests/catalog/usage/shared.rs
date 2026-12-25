//! Versions of a table share blocks, or have the very same table. What they
//! share goes with the last of them, and never before it.
use super::*;
use futures::TryStreamExt;
use tl_catalog::TableRoot;

const ROWS: usize = TableRoot::BLOCK_ROWS + 1;

struct Versions {
    _root: tempfile::TempDir,
    store: Store<Local>,
    node: tl_graph::OpNode,
    parent: TableRoot,
}

impl Versions {
    async fn new() -> Result<Self> {
        let (_root, store) = catalog();
        let (request, source, id) = audio::clips();
        let values = data(&[("value", vec!["source"; ROWS]), ("label", vec!["in"; ROWS])]);
        let schema = &request.graph.nodes[&source].outputs[""];
        let parent = store.tables().ingest(&source, schema, &values).await?;
        store.history().put_source(&store.head("main")?, &source, &parent)?;
        Ok(Self { _root, store, node: request.graph.nodes[&id].clone(), parent })
    }

    /// One full block that every version has, then a row of `last`.
    fn values(last: &str) -> RecordBatch {
        let mut values = vec!["same"; ROWS];
        values[ROWS - 1] = last;
        data(&[("value", values)])
    }

    /// Store the version that `code` computes.
    async fn seal(&self, code: &str, last: &str) -> Result<(String, TableRoot)> {
        let schema = &self.node.outputs[""];
        let table = self.store.tables().aligned(&self.parent, schema, &Self::values(last)).await?;
        let ports = Map::from([(String::new(), table.clone())]);
        Ok((self.store.seal(&self.node, code, ports, ROWS as u64)?.execution, table))
    }

    /// Withdraw a version: the announced bytes, and all that went by then.
    fn withdraw(&self, execution: &str) -> Result<(u64, u64)> {
        let head = self.store.head("main")?;
        let (stamp, (_, bytes, held)) = self.store.collector().drop_candidate(execution, "", &head)?;
        assert!(!held);
        self.store.collector().withdraw(execution, "", head.eviction_epoch, Some((&head, stamp)))?;
        Ok((bytes, self.store.retired_bytes()?))
    }

    async fn reads(&self, table: &TableRoot, last: &str) -> bool {
        let schema = &self.node.outputs[""];
        let scan = tl_work::Scan { root: &table.content, projection: &[0], schema };
        let Ok(blocks) = self.store.scan(scan).try_collect::<Vec<_>>().await else { return false };
        let expected = Self::values(last);
        let mut rows = 0;
        for block in blocks {
            assert_eq!(block.column(0), &expected.column(0).slice(rows, block.num_rows()));
            rows += block.num_rows();
        }
        assert_eq!(rows, ROWS);
        true
    }
}

#[tokio::test]
async fn a_shared_block_goes_with_the_last_version_that_has_it() -> Result<()> {
    let v = Versions::new().await?;
    let mut sealed = Vec::new();
    for name in ["a", "b", "c"] {
        sealed.push(v.seal(name, name).await?);
    }
    assert_eq!(sealed[0].1.blocks, 2);
    // Its file has the shared block too, so the file itself stays for now.
    let (first, retired) = v.withdraw(&sealed[0].0)?;
    assert!(first > 0 && retired == 0);
    assert!(!v.reads(&sealed[0].1, "a").await);
    let (second, _) = v.withdraw(&sealed[1].0)?;
    // The block that the first two had is still the third one's.
    assert!(v.reads(&sealed[2].1, "c").await);
    let (rest, retired) = v.withdraw(&sealed[2].0)?;
    assert!(rest > second, "the shared block stayed: {rest} after {second}");
    assert_eq!(retired, first + second + rest);
    // Withdrawn versions are gone rather than served in part, and come back.
    assert!(!v.reads(&sealed[2].1, "c").await);
    let (again, table) = v.seal("a", "a").await?;
    assert_eq!((&again, &table.content), (&sealed[0].0, &sealed[0].1.content));
    assert!(v.reads(&table, "a").await);
    Ok(())
}

#[tokio::test]
async fn a_version_that_came_back_keeps_what_it_shares() -> Result<()> {
    let v = Versions::new().await?;
    let (first, _) = v.seal("a", "a").await?;
    let (second, _) = v.seal("b", "b").await?;
    v.withdraw(&first)?;
    let (again, table) = v.seal("a", "a").await?;
    assert_eq!(again, first);
    let (own, _) = v.withdraw(&second)?;
    assert!(own > 0);
    assert!(v.reads(&table, "a").await, "a live version lost the block it shared with a withdrawn one");
    Ok(())
}

#[tokio::test]
async fn one_table_of_two_versions_goes_with_the_second() -> Result<()> {
    let v = Versions::new().await?;
    let (first, table) = v.seal("a", "x").await?;
    let (second, same) = v.seal("b", "x").await?;
    assert_ne!(first, second);
    assert_eq!(table.content, same.content);
    assert_eq!(v.withdraw(&first)?, (0, 0));
    assert!(v.reads(&table, "x").await);
    let (bytes, retired) = v.withdraw(&second)?;
    assert!(bytes > 0 && retired == bytes);
    assert!(!v.reads(&table, "x").await);
    Ok(())
}

#[tokio::test]
async fn a_live_user_of_a_withdrawn_table_keeps_its_blocks() -> Result<()> {
    let v = Versions::new().await?;
    let (first, table) = v.seal("a", "x").await?;
    let (live, _) = v.seal("b", "x").await?;
    let (other, _) = v.seal("c", "y").await?;
    v.withdraw(&first)?;
    let (own, _) = v.withdraw(&other)?;
    assert!(own > 0);
    assert!(v.reads(&table, "x").await, "the table of {live} lost a block");
    Ok(())
}
