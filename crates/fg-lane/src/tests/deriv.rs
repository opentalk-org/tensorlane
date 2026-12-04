use crate::deriv::{derivation_keys, is_derived_table};
use crate::{check, load_project, lower};
use std::fs;
use std::path::PathBuf;

fn temp_project(py_src: &str, lane_src: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("ops.py"), py_src).unwrap();
    let lane_path = dir.path().join("pipe.tlane");
    fs::write(&lane_path, lane_src).unwrap();
    (dir, lane_path)
}

#[test]
fn renaming_derived_table_preserves_derivation_key_for_self_and_downstream() {
    let py = r#"
from typing import Iterator

def scrape(q: str) -> Iterator[dict]:
    yield {"id": q, "url": f"https://example.com/{q}"}

def score(url: str) -> int:
    return len(url)
"#;
    let lane_a = r#"
from python("./ops.py") import scrape, score

let queries $= [{ id: "1", q: "rust" }]

let raw_sources $= {
  from scrape(queries.q)
  s $= score(raw_sources.url)
}

let filtered $= sql`SELECT _id, id, url, s FROM ${raw_sources} WHERE s > 5`

let final_tbl $= {
  from filtered
  s2 $= score(final_tbl.url)
}
"#;
    let lane_b = r#"
from python("./ops.py") import scrape, score

let queries $= [{ id: "1", q: "rust" }]

let scraped_audio $= {
  from scrape(queries.q)
  s $= score(scraped_audio.url)
}

let filtered_v2 $= sql`SELECT _id, id, url, s FROM ${scraped_audio} WHERE s > 5`

let renamed_final $= {
  from filtered_v2
  s2 $= score(renamed_final.url)
}
"#;

    let (_d1, p1) = temp_project(py, lane_a);
    let r1 = load_project(&p1).unwrap();
    let l1 = lower(&r1, &check(&r1, false).unwrap());
    let dk1 = derivation_keys(&l1);

    let (_d2, p2) = temp_project(py, lane_b);
    let r2 = load_project(&p2).unwrap();
    let l2 = lower(&r2, &check(&r2, false).unwrap());
    let dk2 = derivation_keys(&l2);

    assert!(!is_derived_table(&l1, "queries"));
    assert!(is_derived_table(&l1, "raw_sources"));
    assert!(is_derived_table(&l1, "filtered"));
    assert!(is_derived_table(&l1, "final_tbl"));

    // Root table keeps identity.
    assert_eq!(dk1["queries"], dk2["queries"]);
    // Renamed derived tables and downstream views/tables have IDENTICAL derivation_key!
    assert_eq!(dk1["raw_sources"], dk2["scraped_audio"]);
    assert_eq!(dk1["filtered"], dk2["filtered_v2"]);
    assert_eq!(dk1["final_tbl"], dk2["renamed_final"]);

    // Changing SQL filter changes derivation_key of the view and downstream table.
    let lane_c = lane_b.replace("WHERE s > 5", "WHERE s > 10");
    let (_d3, p3) = temp_project(py, &lane_c);
    let r3 = load_project(&p3).unwrap();
    let l3 = lower(&r3, &check(&r3, false).unwrap());
    let dk3 = derivation_keys(&l3);

    assert_eq!(dk2["scraped_audio"], dk3["scraped_audio"]);
    assert_ne!(dk2["filtered_v2"], dk3["filtered_v2"]);
    assert_ne!(dk2["renamed_final"], dk3["renamed_final"]);
}
