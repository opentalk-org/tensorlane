//! Overlay slices retire by their physical sources.
use crate::overlay::*;
use tl_core::{Map, Result};
use tl_db::encode;
use tl_graph::LineageId;
use tl_owner::Owner;
use tl_run::ArtifactId;

#[test]
fn retirement_pages_follow_slice_sources_instead_of_logical_hashes() -> Result<()> {
    use tl_graph::{Field, TypeSpec};
    let temp = tempfile::tempdir().unwrap();
    let (objects, _) = tl_storage::Local::open(temp.path().join("objects"), 1, 64 << 20)?;
    let owner = Owner::create(temp.path().join("catalog"), objects)?;
    let fields = vec![Field::new("x", TypeSpec::Int), Field::new("y", TypeSpec::Int)];
    let mut table = Table::new(&LineageId("overlay".into()), &fields)?;
    let mut slices = OverlaySlices::default();
    for i in 0..BLOCK_ROWS {
        slices.append(&ArtifactId(format!("{i:064x}")), 0, 1)?;
    }
    let logical = ArtifactId("e".repeat(64));
    let intact = ArtifactId("f".repeat(64));
    let block = Block {
        rows: BLOCK_ROWS as u64,
        columns: vec![logical.clone(), intact.clone()],
        slices: Map::from([(0, slices)]),
        ..Default::default()
    };
    owner.write(|tx, _| {
        table.set_block(tx, 0, &block)?;
        table.root.blocks = 1;
        let (first, next) = table.direct_artifacts(tx, Extents::Block(0))?;
        assert_eq!(first.len(), BLOCK_ROWS);
        assert!(!first.contains(&logical));
        let next = tl_db::decode(&encode(&next.unwrap())?)?;
        let (last, next) = table.direct_artifacts(tx, next)?;
        assert_eq!(last, tl_core::Set::from([intact]));
        assert!(next.is_none());
        Ok(())
    })
}
