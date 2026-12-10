use crate::inspect::inspect_lane_source;

#[test]
fn inspect_extracts_tables_views_values_types_actors_dag_and_tvar() {
    let tlane = r#"
type Article {
    id: str
    body: str
}

let raw $= Article {
    score $= rank_fn(raw.body)
}

let filtered $= {
    from [key = id] raw
    (a, b) $= split_pair(filtered.score)
}

let stats $= summarize(stream(filtered.a))

let summary $= sql`SELECT id, a FROM ${filtered}`

actor scorer = ScorerActor(1)

let threshold = 0.5
"#;
    let tvar = "batch_size = 32\n";
    let rep = inspect_lane_source(tlane, Some(tvar)).expect("inspect succeeds");

    assert!(rep.types.contains_key("Article"));
    assert_eq!(rep.types["Article"].fields.len(), 2);

    let raw = &rep.tables["raw"];
    assert_eq!(raw.kind, "table");
    let raw_cols: Vec<&str> = raw.columns.iter().map(|c| c.name.as_str()).collect();
    assert!(raw_cols.contains(&"id") && raw_cols.contains(&"body") && raw_cols.contains(&"score"));

    let filt = &rep.tables["filtered"];
    assert_eq!(filt.sources, vec!["raw"]);
    let filt_cols: Vec<&str> = filt.columns.iter().map(|c| c.name.as_str()).collect();
    assert!(filt_cols.contains(&"a") && filt_cols.contains(&"b") && filt_cols.contains(&"score"));

    assert_eq!(rep.tables["summary"].kind, "view");
    assert_eq!(rep.tables["summary"].sources, vec!["filtered"]);
    assert!(rep.values.contains_key("stats"));
    assert_eq!(rep.actors.len(), 1);
    assert_eq!(rep.actors[0].name, "scorer");
    assert_eq!(rep.consts["threshold"].source, "tlane");
    assert_eq!(rep.consts["batch_size"].source, "tvar");
    assert!(rep.dag.edges.iter().any(|e| e.from == "raw" && e.to == "filtered" && e.label == "from"));
    assert!(rep.dag.edges.iter().any(|e| e.from == "filtered" && e.to == "summary" && e.label == "sql"));
}
