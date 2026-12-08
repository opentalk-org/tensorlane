use super::*;

#[test]
fn formats_sql_select_one_column_per_line_and_is_idempotent() {
    let src = r#"let requests = sql(seed = 42)`
    SELECT mdl._id AS model, ckpt.name AS adapter, concat(mdl._id, '+', tc.case_id) AS _id, vc.speaker
    FROM ${models} mdl
    JOIN ${cases} tc ON array_has(mdl.languages, tc.language)
`
"#;
    let once = format_source(src);
    let twice = format_source(&once);
    assert_eq!(once, twice, "formatter must be idempotent");
    assert!(once.contains("    SELECT\n        mdl._id AS model,\n        ckpt.name AS adapter,\n"));
    assert!(once.contains("        concat(mdl._id, '+', tc.case_id) AS _id,\n        vc.speaker\n"));
    assert!(once.contains("    FROM ${models} mdl\n    JOIN ${cases} tc"));
}

#[test]
fn wraps_long_bracket_lists_idempotently() {
    let src = "let all_takes = {\n    from [...adapter_one, ...adapter_two, ...adapter_three, ...adapter_four, ...adapter_five, ...adapter_six]\n}\n";
    let once = format_source(src);
    let twice = format_source(&once);
    assert_eq!(once, twice, "list wrapping must be idempotent");
    assert!(once.contains("    from [\n        ...adapter_one,\n        ...adapter_two,\n"));
    assert!(once.contains("        ...adapter_six,\n    ]\n"));
    let worker_src = "worker audio8_fast(ops = [synth_audio8_fast, synth_audio8_realistic, synth_audio8_01b], vram = 4GB, ram = 12GB)\n";
    let w1 = format_source(worker_src);
    let w2 = format_source(&w1);
    assert_eq!(w1, w2, "nested worker list wrapping must be idempotent");
}
