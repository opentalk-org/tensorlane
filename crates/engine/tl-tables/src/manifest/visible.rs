//! Which rows of a block are visible. Bitmaps are least significant bit first with live rows set.
use tl_core::{Result, runtime};
use tl_types::VisibilityMask;

/// Number of visible rows in a block of `rows`.
pub(crate) fn live(mask: &VisibilityMask, rows: u64) -> u64 {
    match mask {
        VisibilityMask::Dense => rows,
        VisibilityMask::Bitmap(bits) => bits.iter().map(|byte| u64::from(byte.count_ones())).sum(),
        VisibilityMask::Sparse(live) => live.len() as u64,
    }
}

/// Visible rows in order, or `None` if all are.
pub(crate) fn positions(mask: &VisibilityMask, rows: u64) -> Result<Option<Vec<u64>>> {
    let live: Vec<u64> = match mask {
        VisibilityMask::Dense => return Ok(None),
        VisibilityMask::Sparse(live) => live.iter().map(|&row| row.into()).collect(),
        VisibilityMask::Bitmap(bits) => {
            let set = |(byte, bits): (usize, &u8)| {
                let bits = *bits;
                (0..8).filter(move |bit| bits >> bit & 1 == 1).map(move |bit| byte as u64 * 8 + bit)
            };
            bits.iter().enumerate().flat_map(set).collect()
        }
    };
    match live.last() {
        Some(&last) if last >= rows => Err(runtime("visibility mask is longer than its block")),
        _ => Ok(Some(live)),
    }
}

/// Mask for the rows in `live`, which are sorted: a list below 5% and a bitmap from there on.
pub(crate) fn mask(live: &[u64], rows: u64) -> VisibilityMask {
    if live.len() as u64 == rows {
        return VisibilityMask::Dense;
    }
    if (live.len() as u64) * 20 < rows {
        return VisibilityMask::Sparse(live.iter().map(|&row| row as u16).collect());
    }
    let mut bits = vec![0; (rows as usize).div_ceil(8)];
    for &row in live {
        bits[row as usize / 8] |= 1 << (row % 8);
    }
    VisibilityMask::Bitmap(bits)
}

/// Hide `gone`, which is sorted. Rows that are hidden already stay so.
pub(crate) fn hide(old: &VisibilityMask, rows: u64, gone: &[u64]) -> Result<VisibilityMask> {
    let live = positions(old, rows)?.unwrap_or_else(|| (0..rows).collect());
    let left: Vec<_> = live.into_iter().filter(|row| gone.binary_search(row).is_err()).collect();
    Ok(mask(&left, rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_switch_at_five_percent() {
        let dense = VisibilityMask::Dense;
        let some = hide(&dense, 100, &[0, 9, 99]).unwrap();
        assert!(matches!(&some, VisibilityMask::Bitmap(bits) if bits.len() == 13));
        assert_eq!((live(&some, 100), positions(&some, 100).unwrap().unwrap()[0]), (97, 1));
        let gone: Vec<_> = (0..95).collect();
        assert!(matches!(hide(&dense, 100, &gone).unwrap(), VisibilityMask::Bitmap(_)));
        let few = hide(&some, 100, &gone).unwrap();
        assert_eq!(few, VisibilityMask::Sparse(vec![95, 96, 97, 98]));
        assert_eq!(live(&few, 100), 4);
        assert_eq!(hide(&dense, 3, &[]).unwrap(), VisibilityMask::Dense);
        assert!(positions(&VisibilityMask::Sparse(vec![3]), 3).is_err());
    }
}
