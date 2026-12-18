//! Compile one chain per sensor channel. The optimized test scales the same
//! cold, warm and edit assertions up to a 500-table project.
use super::{Frontend, InMemoryVfs, Map, Result, no_sql};
use crate::SqlLogicalValidator;
use std::fmt::Write;
use tl_core::Set;
use tl_graph::Compilation;

const STAGES: [&str; 5] = ["baseline", "gain", "linearize", "compensate", "encode"];

// Specialize a piecewise-linear calibration curve for 16 bands of a
// 12-bit sensor. Include a reading in every band and one saturated reading.
fn curve(channel: usize, stage: usize, revision: i32) -> String {
    let mut code = String::new();
    let input = match stage {
        1 => {
            code.push_str("from .baseline import baseline\n");
            "baseline(sample)"
        }
        3 => {
            // Adjacent channels share a reference detector for compensation.
            writeln!(code, "from sensor{}.baseline import baseline", channel ^ 1).unwrap();
            "baseline(sample)"
        }
        _ => "sample",
    };
    writeln!(code, "def {}(sample: int) -> int:\n    x = {input}", STAGES[stage]).unwrap();
    let knot = |i: usize| {
        let offset = (137 * channel + 193 * stage + (17 + channel * 3) * i) % 503 % 13;
        (i * 256 + offset) as i32 - 6 + revision
    };
    for band in 0..16 {
        let left = knot(band);
        let rise = knot(band + 1) - left;
        writeln!(code, "    if x < {}:", (band + 1) * 256).unwrap();
        writeln!(code, "        delta = x - {}", band * 256).unwrap();
        writeln!(code, "        return {left} + delta * {rise} // 256").unwrap();
    }
    code.push_str("    return 4095\n");
    code
}

fn pipeline(channel: usize, edit: usize) -> String {
    let mut rows = (0..16).map(|band| 256 * band + 78 + channel).collect::<Vec<_>>();
    rows[0] += edit;
    rows.push(4096);
    format!(
        r#"from "sensor{channel}/gain.py" import gain
from "sensor{channel}/linearize.py" import linearize
from "sensor{channel}/compensate.py" import compensate
from "sensor{channel}/encode.py" import encode
let raw = {rows:?}
let adjusted = gain(raw)
let linear = linearize(adjusted)
let corrected = compensate(linear)
let output = encode(corrected)
"#
    )
}

fn project(channels: usize) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    for channel in 0..channels {
        repo.add(&format!("sensor{channel}.tlane"), pipeline(channel, 0));
        for (stage, name) in STAGES.iter().enumerate() {
            repo.add(&format!("sensor{channel}/{name}.py"), curve(channel, stage, 0));
        }
    }
    let count = |suffix: &str| repo.0.keys().filter(|name| name.ends_with(suffix)).count();
    let python = count(".py");
    let modules = count(".tlane");
    let lines: usize = repo
        .0
        .iter()
        .filter(|(name, _)| name.ends_with(".py"))
        .map(|(_, code)| std::str::from_utf8(code).unwrap().lines().filter(|s| !s.trim().is_empty()).count())
        .sum();
    assert_eq!((modules, python), (channels, channels * 5));
    assert!(lines >= 50 * python);
    eprintln!("compiler_project tlane={modules} python={python} python_loc={lines}");
    repo
}

fn assert_same_graph(actual: &Compilation, clean: &Compilation) {
    assert_eq!(serde_json::to_vec(&actual.graph).unwrap(), serde_json::to_vec(&clean.graph).unwrap());
    let (a, b) = (&actual.names, &clean.names);
    assert_eq!(a.definitions, b.definitions);
    assert_eq!(a.historical, b.historical);
    assert_eq!(a.ops, b.ops);
    assert_eq!(a.tables.len(), b.tables.len());
    for (name, table) in &a.tables {
        let expected = &b.tables[name];
        assert_eq!(table.row, expected.row);
        assert_eq!(table.columns, expected.columns);
        assert_eq!(table.schema, expected.schema);
        assert_eq!(table.temp, expected.temp);
        assert_eq!(table.ephemeral, expected.ephemeral);
    }
}

fn compile(
    frontend: &mut Frontend<impl SqlLogicalValidator>,
    repo: &InMemoryVfs,
    phase: &str,
) -> Result<Compilation> {
    // The timer is external. Only the compilation runs between these markers.
    eprintln!("compiler_trial start {phase}");
    let result = frontend.compile(repo)?;
    eprintln!("compiler_trial stop {phase}");
    let parses = &frontend.cache.parses;
    let count = |suffix: &str| parses.keys().filter(|path| path.ends_with(suffix)).count();
    let python = count(".py");
    let modules = count(".tlane");
    let tables = result.names.tables.len();
    eprintln!("compiler_work phase={phase} tlane={modules} python={python} tables={tables}");
    assert_eq!(tables, 5 * repo.0.keys().filter(|path| path.ends_with(".tlane")).count());
    assert_eq!(result.graph.nodes.len(), tables);
    Ok(result)
}

fn expected_parses(repo: &InMemoryVfs, cold: bool, edited: &str) -> Map<String, usize> {
    // Check exact paths and counts for both pipeline and Python syntax.
    repo.0.keys().filter(|name| cold || name.as_str() == edited).map(|name| (name.clone(), 1)).collect()
}

#[test]
fn cold_warm_and_edited_calibration_dags() -> Result<()> {
    let channels = if cfg!(debug_assertions) { 2 } else { 100 };
    let mut repo = project(channels);
    let mut frontend = Frontend::new(no_sql);
    let mut previous = compile(&mut frontend, &repo, "cold")?;
    assert_eq!(frontend.cache.parses, expected_parses(&repo, true, ""));
    let warm = compile(&mut frontend, &repo, "warm")?;
    assert_same_graph(&warm, &previous);
    assert_eq!(frontend.cache.parses, expected_parses(&repo, false, ""));

    // Each expected change set is derived from the sensor topology, without
    // consulting any compiler dependency traversal or hashing code.
    let tables = ["raw", "adjusted", "linear", "corrected", "output"];
    for (phase, path, source, own, neighbor) in [
        ("entry", "sensor0/linearize.py", curve(0, 2, 1), &tables[2..], &[][..]),
        ("dependency", "sensor0/baseline.py", curve(0, 0, 1), &tables[1..], &tables[3..]),
        ("pipeline", "sensor0.tlane", pipeline(0, 1), &tables[..], &[][..]),
    ] {
        repo.add(path, source);
        let edited = compile(&mut frontend, &repo, phase)?;
        let changed: Set<_> = edited
            .names
            .tables
            .iter()
            .filter(|(name, table)| table.row != previous.names.tables[*name].row)
            .map(|(name, _)| name.clone())
            .collect();
        let expected: Set<_> = own
            .iter()
            .map(|name| format!("sensor0.tlane:{name}"))
            .chain(neighbor.iter().map(|name| format!("sensor1.tlane:{name}")))
            .collect();
        assert_eq!(changed, expected, "wrong invalidation for {path}");
        assert_eq!(frontend.cache.parses, expected_parses(&repo, false, path));
        let mut fresh = Frontend::new(no_sql);
        let clean = compile(&mut fresh, &repo, &format!("clean_{phase}"))?;
        assert_eq!(fresh.cache.parses, expected_parses(&repo, true, ""));
        assert_same_graph(&edited, &clean);
        previous = edited;
    }
    Ok(())
}
