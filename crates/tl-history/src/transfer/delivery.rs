//! A transfer contains only the exceptions to canonical order. Verify a
//! permutation of the exact selected port before installing its trace.
use crate::transfer::{Error, Hash, Map, Result, Set, TableRoot, Transaction, invalid};
const WIDTH: u64 = tl_owner::MAX_PAGE as u64;

pub(super) fn export(
    tx: &dyn Transaction,
    trace: Option<&str>,
    remaining: &mut usize,
) -> Result<Vec<(u64, u64)>> {
    let Some(hash) = trace else { return Ok(Vec::new()) };
    let mut moved = Vec::new();
    tl_owner::Tree(hash.into()).visit(tx, &mut |key, id| {
        let page = u64::from_str_radix(key, 16).map_err(|_| Error::PlanStale)?;
        let base = page.checked_mul(WIDTH).ok_or(Error::PlanStale)?;
        for (i, delta) in tl_owner::load_page_bytes(tx, id)?.into_iter().enumerate() {
            if delta != 0 {
                *remaining = remaining
                    .checked_sub(1)
                    .ok_or_else(|| invalid("too many delivery exceptions in push"))?;
                let pos = base.checked_add(i as u64).ok_or(Error::PlanStale)?;
                let target = pos.checked_add_signed(delta as i8 as i64).ok_or(Error::PlanStale)?;
                moved.push((pos, target));
            }
        }
        Ok(())
    })?;
    if moved.is_empty() {
        return Err(Error::PlanStale);
    }
    Ok(moved)
}

pub(super) fn install(
    tx: &dyn Transaction,
    ports: &Map<String, TableRoot>,
    moved: &[(u64, u64)],
) -> Result<Option<Hash>> {
    if moved.is_empty() {
        return Ok(None);
    }
    let rows = ports.get("").filter(|_| ports.len() == 1).ok_or(Error::PlanStale)?.rows;
    let targets = moved.iter().map(|&(_, to)| to).collect::<Set<_>>();
    if moved.iter().map(|&(from, _)| from).ne(targets)
        || moved.iter().any(|&(from, to)| from >= rows || from == to || from.abs_diff(to) > 63)
    {
        return Err(invalid("invalid pushed delivery order"));
    }
    let mut entries = Map::new();
    for group in moved.chunk_by(|a, b| a.0 / WIDTH == b.0 / WIDTH) {
        let page = group[0].0 / WIDTH;
        let mut bytes = vec![0; (rows - page * WIDTH).min(WIDTH) as usize];
        for &(from, to) in group {
            bytes[(from % WIDTH) as usize] = to.wrapping_sub(from) as u8;
        }
        entries.insert(tl_owner::ordinal_key(page), tl_owner::save_page_bytes(tx, &bytes)?);
    }
    let mut trace = tl_owner::Tree::default();
    trace.insert_unique(tx, entries)?;
    Ok(Some(trace.0))
}

#[test]
fn transfer_order_validates_a_permutation_across_pages() -> Result<()> {
    let dir = tempfile::tempdir().map_err(tl_core::runtime)?;
    let (disk, _) = tl_storage::Local::open(dir.path().join("payload"), 2, 128 << 20)?;
    let store = tl_owner::Owner::create(dir.path().join("catalog"), disk)?;
    let ports =
        Map::from([(String::new(), crate::transfer::TableRoot { rows: WIDTH + 2, ..Default::default() })]);
    let changes = [(WIDTH - 1, WIDTH), (WIDTH, WIDTH - 1)];
    store.write(|tx, _| {
        assert!(install(tx, &ports, &changes[..1]).is_err());
        assert!(install(tx, &ports, &[(0, 1), (1, 1)]).is_err());
        assert!(install(tx, &ports, &[(0, 64), (64, 0)]).is_err());
        assert!(install(tx, &ports, &[(WIDTH + 1, WIDTH + 2), (WIDTH + 2, WIDTH + 1)]).is_err());
        let hash = install(tx, &ports, &changes)?;
        let mut budget = 2;
        assert_eq!(export(tx, hash.as_deref(), &mut budget)?, changes);
        assert!(export(tx, hash.as_deref(), &mut budget).is_err());
        Ok(())
    })
}
