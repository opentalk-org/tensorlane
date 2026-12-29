//! Virtual system columns, and the reads that decide what to replay.
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, cast::AsArray, types::Int64Type};
use futures::{StreamExt, TryStreamExt, stream};
use std::sync::{Arc, Mutex};
use tl_api::Query;
use tl_core::{Error, Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};
use tl_run::StoreId;
use tl_sql::{
    CatalogView, DataFusion, Engine, InputSchema, Prune, RetryPredicate, RowParents, RowProvenance, View,
};

fn fields() -> Schema {
    vec![Field::new("v", TypeSpec::Int), Field::new("_pos", TypeSpec::Int), Field::new("_id", TypeSpec::Str)]
}

fn page(first: i64, values: &[i64]) -> RecordBatch {
    let positions = first..first + values.len() as i64;
    RecordBatch::try_from_iter([
        ("v", Arc::new(Int64Array::from(values.to_vec())) as ArrayRef),
        ("_pos", Arc::new(Int64Array::from_iter_values(positions.clone()))),
        ("_id", Arc::new(StringArray::from_iter_values(positions.map(|i| format!("r{i}"))))),
    ])
    .unwrap()
}

fn proof(parents: Option<RowParents>) -> RowProvenance {
    let writers = vec![
        (2, "f.tlane:a".into(), Some("j1".into()), Some("c1".into())),
        (3, "f.tlane:b".into(), None, None),
    ];
    RowProvenance { writers, parents }
}

fn text(rows: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let cell = |column: &ArrayRef, i| column.as_string::<i32>().iter().nth(i).unwrap().map(str::to_owned);
    rows.iter()
        .flat_map(|page| {
            (0..page.num_rows())
                .map(|i| page.columns().iter().map(|c| cell(c, i)).collect())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn expected(rows: [[&str; 5]; 3]) -> Vec<Vec<Option<String>>> {
    rows.map(|row| row.map(|cell| (cell != "-").then(|| cell.to_owned())).to_vec()).to_vec()
}

fn cases() -> [(RowParents, Vec<Vec<Option<String>>>); 4] {
    let rows = |parents: [[&'static str; 2]; 3]| {
        let [a, b, c] = parents;
        expected([
            ["f.tlane:a", "j1", "c1", a[0], a[1]],
            ["f.tlane:a", "j1", "c1", b[0], b[1]],
            ["f.tlane:b", "-", "-", c[0], c[1]],
        ])
    };
    let ids = |ids: [&str; 3]| ids.map(str::to_owned).to_vec();
    [
        (RowParents::Independent, rows([["-", "-"]; 3])),
        (RowParents::Inherited, rows([["r0", "-"], ["r1", "-"], ["r2", "-"]])),
        (
            RowParents::Emitted(vec![(1, "p0".into()), (3, "p1".into())]),
            rows([["p0", "0"], ["p1", "0"], ["p1", "1"]]),
        ),
        (RowParents::Union(ids(["x", "y", "x"])), rows([["x", "-"], ["y", "-"], ["x", "-"]])),
    ]
}

const LABELS: &str = "SELECT _source, _job, _call, _parent, _cursor FROM";

#[tokio::test]
async fn stored_tables_render_writers_and_parents_only_by_name() -> Result<()> {
    let db = DataFusion::new(8 << 20, 1)?;
    let views = |parents| -> Result<[CatalogView; 1]> {
        let input = InputSchema::from(fields()).with_provenance(&"t".into(), 3, proof(parents))?;
        Ok([CatalogView {
            store: StoreId("s".into()),
            commit: "c".into(),
            alias: None,
            tables: Map::from([("t".into(), ("t".into(), input))]),
        }])
    };
    let read = |scan: tl_sql::Scan<'_>| {
        let columns = scan.projection.to_vec();
        stream::iter([page(0, &[5, 6]), page(2, &[7])]).map(move |p| Ok(p.project(&columns).unwrap()))
    };
    let query = |text: &str| Query { statement: text.into(), parameters: Default::default() };
    for (parents, wanted) in cases() {
        let views = views(Some(parents.clone()))?;
        let rows =
            db.query(query(&format!("{LABELS} t")), &views, read).await?.try_collect::<Vec<_>>().await?;
        assert_eq!(text(&rows), wanted, "{parents:?}");
        let all = db.query(query("SELECT * FROM t"), &views, read).await?;
        assert_eq!(all.schema().fields().iter().map(|f| f.name()).collect::<Vec<_>>(), ["v"]);
    }
    // Without parent evidence the two parent columns do not exist.
    assert!(db.query(query("SELECT _parent FROM t"), &views(None)?, read).await.is_err());
    let again = InputSchema::from(fields()).with_provenance(&"t".into(), 3, proof(None))?;
    assert!(matches!(again.with_provenance(&"t".into(), 3, proof(None)), Err(Error::PlanStale)));
    Ok(())
}

#[tokio::test]
async fn pipeline_inputs_render_the_same_labels() -> Result<()> {
    for (parents, wanted) in cases() {
        let db = DataFusion::new(8 << 20, 1)?
            .with_provenance(Map::from([("$in0".into(), proof(Some(parents.clone())))]));
        let spec = SqlSpec {
            query: format!(r#"{LABELS} "$in0""#),
            incremental: true,
            computed_filter: false,
            mask: false,
            aligned: false,
            columns: vec![vec!["v".into(), "_pos".into(), "_id".into()]],
            volatile: false,
            provenance: Default::default(),
            system_inputs: Default::default(),
        };
        let input = stream::iter([Ok(page(0, &[5, 6])), Ok(page(2, &[7]))]);
        let rows = db.view(&spec, vec![(fields(), input)])?.try_collect::<Vec<_>>().await?;
        assert_eq!(text(&rows), wanted, "{parents:?}");
    }
    Ok(())
}

/// The evidence for one label can be missing or far larger than a batch may
/// add. That concerns only a query which reads the label.
#[tokio::test]
async fn pipeline_inputs_render_only_the_labels_they_read() -> Result<()> {
    let evidence = Arc::new(RowProvenance {
        writers: vec![(3, "x".repeat(9 << 20), None, None)],
        parents: Some(RowParents::Emitted(vec![(3, "p".into())])),
    });
    let db =
        DataFusion::new(64 << 20, 1)?.with_provenance(Map::from([("$in0".to_owned(), evidence.clone())]));
    assert_eq!(Arc::strong_count(&evidence), 2, "the lineage is shared");
    let run = async |query: &str, first| -> Result<Vec<Vec<Option<String>>>> {
        let spec = SqlSpec {
            query: query.into(),
            incremental: true,
            computed_filter: false,
            mask: false,
            aligned: false,
            columns: vec![vec!["v".into(), "_pos".into(), "_id".into()]],
            volatile: false,
            provenance: Default::default(),
            system_inputs: Default::default(),
        };
        let input = stream::iter([Ok(page(first, &[5, 6, 7]))]);
        let rows = db.view(&spec, vec![(fields(), input)])?.try_collect::<Vec<_>>().await?;
        Ok(text(&rows))
    };
    let cursors = ["0", "1", "2"].map(|n| vec![Some(n.to_owned())]);
    assert_eq!(run(r#"SELECT _cursor FROM "$in0""#, 0).await?, cursors);
    let repeated = r#"WITH t AS (SELECT _cursor, _parent, _id FROM "$in0")
        SELECT a._cursor, b._parent, b._id FROM t a JOIN t b ON a._cursor = b._cursor ORDER BY 1"#;
    let joined = ["0", "1", "2"].map(|n| vec![Some(n.into()), Some("p".into()), Some(format!("r{n}"))]);
    assert_eq!(run(repeated, 0).await?, joined);
    let error = run(r#"SELECT _source FROM "$in0""#, 0).await.unwrap_err();
    assert!(error.to_string().contains("writer labels exceed"), "{error}");
    assert!(run(r#"SELECT _cursor FROM "$in0""#, -1).await.is_err(), "a negative position has no label");
    Ok(())
}

#[test]
fn an_inherited_parent_needs_the_row_id_behind_the_position() -> Result<()> {
    let bind = |names: &[&str], parents| {
        let field = |name: &&str| match *name {
            "_id" | "label" => Field::new(*name, TypeSpec::Str),
            name => Field::new(name, TypeSpec::Int),
        };
        let fields: Schema = names.iter().map(field).collect();
        InputSchema::from(fields).with_provenance(&"t".into(), 3, proof(Some(parents)))
    };
    assert!(bind(&["v", "_pos", "_id"], RowParents::Inherited).is_ok());
    for names in [&["v", "_pos"][..], &["_pos", "label"], &["_id", "_pos", "label"]] {
        let result = bind(names, RowParents::Inherited);
        assert!(matches!(result, Err(Error::PlanStale)), "{names:?}");
        assert!(bind(names, RowParents::Independent).is_ok(), "{names:?}");
    }
    Ok(())
}

#[tokio::test]
async fn decisions_follow_positions_and_read_only_the_named_tables() -> Result<()> {
    let db = DataFusion::new(8 << 20, 2)?;
    let query = r#"SELECT _pos, CASE WHEN (v IN (SELECT v FROM "f.tlane:t")) THEN 2 WHEN (v > 8) THEN 1 ELSE 0 END AS decision FROM "$in0" AS self"#;
    let frames = stream::iter([Ok(page(0, &[9, 4, 1])), Ok(page(3, &[7, 9]))]).boxed();
    let archived = Map::from([("f.tlane:t".into(), ("old".into(), InputSchema::from(fields())))]);
    let roots = Arc::new(Mutex::new(Vec::new()));
    let seen = roots.clone();
    let output = db.predicate(query, fields(), frames, archived, move |scan| {
        seen.lock().unwrap().push(scan.root.clone());
        stream::iter([Ok(page(0, &[7, 4]).project(scan.projection).unwrap())])
    })?;
    let mut decisions = Vec::new();
    for page in output.try_collect::<Vec<_>>().await? {
        let [positions, actions] =
            [0, 1].map(|i| page.column(i).as_primitive::<Int64Type>().values().to_vec());
        decisions.extend(positions.into_iter().zip(actions));
    }
    assert_eq!(decisions, [(0, 1), (1, 2), (2, 0), (3, 2), (4, 1)]);
    assert_eq!(*roots.lock().unwrap(), ["old"]);
    Ok(())
}

#[test]
fn retry_predicates_read_inputs_and_diagnostics_of_failed_rows() -> Result<()> {
    let columns = Map::from([("pos:0".into(), Field::new("v", TypeSpec::Int))]);
    let failures = Map::from([
        (1, ("a".into(), "OSError: disk".into())),
        (4, ("b".into(), "OSError: net".into())),
        (6, ("c".into(), "ValueError".into())),
    ]);
    let predicate =
        RetryPredicate::bind("v > 1 AND message LIKE 'OSError%' AND job = 'j'", "j", &columns, &failures)?;
    let names = ["pos:0".to_owned()];
    let inputs = [page(0, &[1, 5, 9]).project(&[0]).unwrap()];
    assert_eq!(predicate.select("op", &[1, 4, 6], &names, &inputs)?, [false, true, false]);
    // A row without a diagnostic or an unprojected input is never guessed.
    assert!(matches!(predicate.select("op", &[1, 4, 5], &names, &inputs), Err(Error::PlanStale)));
    assert!(matches!(predicate.select("op", &[1, 4, 6], &[], &[]), Err(Error::PlanStale)));
    for changing in ["random() < 0.5", "now() > TIMESTAMP '2024-01-01'", "v > 1 AND current_date IS NOT NULL"]
    {
        assert!(RetryPredicate::bind(changing, "j", &columns, &failures).is_err(), "{changing}");
    }
    Ok(())
}

#[test]
fn blocks_are_skipped_only_on_proof() {
    let known = |column: usize| (column == 0).then_some((3, 7));
    let (inside, outside, unknown) = (Prune::Range(0, 7, 9), Prune::Range(0, 8, 9), Prune::Range(1, 0, 0));
    assert!(!inside.excludes(&known) && outside.excludes(&known) && !unknown.excludes(&known));
    assert!(Prune::All(vec![inside.clone(), outside.clone()]).excludes(&known));
    assert!(!Prune::Any(vec![inside, outside.clone()]).excludes(&known));
    assert!(!Prune::Any(vec![unknown, outside]).excludes(&known));
    assert!(!Prune::Any(Vec::new()).excludes(&known) && !Prune::All(Vec::new()).excludes(&known));
}
