use crate::trace::*;
#[test]
fn resolves_empty_scopes_and_page_boundaries() {
    let n = tl_owner::MAX_PAGE as u64 / 8;
    let scopes = n * 4 + 5;
    let mut probes = 0;
    let mut resolve = |child| {
        parent_at(scopes, child, |page| {
            probes += 1;
            let start = page * n;
            Ok((start..(start + n).min(scopes))
                .flat_map(|i| {
                    let end = if i < n - 1 {
                        0u64
                    } else if i < n {
                        2
                    } else if i < 2 * n {
                        6
                    } else if i < 4 * n + 3 {
                        9
                    } else {
                        10
                    };
                    end.to_le_bytes()
                })
                .collect())
        })
    };
    for (i, pair) in [
        (n - 1, 0),
        (n - 1, 1),
        (n, 0),
        (n, 1),
        (n, 2),
        (n, 3),
        (2 * n, 0),
        (2 * n, 1),
        (2 * n, 2),
        (4 * n + 3, 0),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(resolve(i as u64).unwrap(), pair);
    }
    assert!(resolve(10).is_err());
    assert!(probes <= 44);
    assert!(parent_at(1, 0, |_| Ok(vec![0; 7])).is_err());
    assert!(parent_at(0, 0, |_| panic!()).is_err());
}
