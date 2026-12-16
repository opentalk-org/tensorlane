//! Compile the actual project from docs, supplying the offline lockfiles and
//! dependency source trees deliberately omitted from the published example.
use tl_core::{Error, Result, Set};
use tl_graph::{
    Arg, CallSpec, ComputeShape, DesiredGraph, InputSpec, OpKind, OpNode, PersistMode, Runtime, SqlSpec,
    TypeSpec, lineage,
};
use tl_lang::compile;
use tl_source::{InMemoryVfs, Vfs};

mod support;

fn showcase() -> InMemoryVfs {
    let mut repo = support::example();
    repo.add(
        "tl.lock",
        r#"
[deps.utils]
git = "https://github.com/opentalk-org/utils"
rev = "v1.4.0"
sha = "1111111111111111111111111111111111111111"
[deps.audio_prep]
git = "https://github.com/opentalk-org/audio_prep"
rev = "v2.1.0"
sha = "2222222222222222222222222222222222222222"
"#,
    );
    repo.add(
        "uv.lock",
        r#"
version = 1
[[package]]
name = "my-audio-lib"
version = "1.0.0"
"#,
    );
    repo.add(
        "Cargo.lock",
        r#"
version = 4
[[package]]
name = "dsp"
version = "0.1.0"
dependencies = ["rs-worker"]
[[package]]
name = "rs-worker"
version = "0.1.0"
"#,
    );
    repo.add(
        "@utils/nlp.py",
        r#"
def clean_text(text: str, prefix: str = "") -> str:
    return prefix + " ".join(text.split())
"#,
    );
    repo.add(
        "@pkg/my_audio_lib/ops.py",
        r#"
def extract_f0(pcm_16k: bytes) -> float:
    return sum(a < 128 <= b for a, b in zip(pcm_16k, pcm_16k[1:])) * 16000 / max(1, len(pcm_16k))
"#,
    );
    repo.add("@audio_prep/pipeline.tlane", "let curated_clips = { key id: str, snr_db: float }");
    repo
}

fn assert_dag(graph: &DesiredGraph) {
    let mut ready = Set::new();
    while ready.len() < graph.nodes.len() {
        let start = ready.len();
        for (id, node) in &graph.nodes {
            assert_eq!(id, &node.id);
            assert_eq!(id, &lineage(&node.op_hash, &node.inputs));
            if node.inputs.values().all(|i| ready.contains(&i.node)) {
                ready.insert(id.clone());
            }
        }
        assert!(ready.len() > start, "missing dependency or cycle in outer graph");
    }
}

#[test]
fn lower_complete_showcase() {
    let repo = showcase();
    assert!(matches!(compile(&repo), Err(Error::Schema(s)) if s.contains("logical validator")));
    let tl_lang::Preview { graph, map: src } = tl_lang::analyze(&repo).unwrap();
    assert_dag(&graph);
    let table = |name: &str| &src.tables[&format!("pipeline.tlane:{name}")];
    let row = |name: &str| &graph.nodes[&table(name).row.node];
    let column = |name: &str, col: &str| &graph.nodes[&table(name).columns[col].node];
    assert_ne!(src.tables["review.tlane:prompts"].row, table("prompts").row);
    assert_eq!(table("bge.embeddings").row, src.tables["models/bge.tlane:embeddings"].row);
    assert_eq!(table("prep.curated_clips").row, src.tables["@audio_prep/pipeline.tlane:curated_clips"].row);
    assert!(matches!(row("seed_docs").kind, OpKind::Input(InputSpec::Editable)));
    assert!(table("seed_docs").schema[0].key);
    assert!(matches!(row("raw_audio").kind, OpKind::Input(InputSpec::External { .. })));
    assert!(matches!(row("stop_words").kind, OpKind::Input(InputSpec::Inline(_))));
    assert!(matches!(row("baseline_metrics").kind, OpKind::Input(InputSpec::Version { .. })));
    assert!(matches!(row("all_metrics").kind, OpKind::Union));
    for model in ["bge", "compact"] {
        let metrics = &src.tables[&format!("models/{model}.tlane:metrics")];
        assert!(row("all_metrics").inputs.values().any(|r| r == &metrics.row));
    }
    assert!(matches!(&row("previous_policy").kind,
        OpKind::Input(InputSpec::Version { source, reference })
        if source.port.as_deref().is_some_and(|p| p.ends_with(".CheckpointRecord"))
            && source.node == row("rl").id && reference == "experiments/baseline"));
    assert!(matches!(row("crawled").kind, OpKind::Compute { shape: ComputeShape::Source, .. }));
    assert!(matches!(
        row("audio_clips").kind,
        OpKind::Compute { shape: ComputeShape::Expand1ToN, runtime: Runtime::Rust, .. }
    ));
    assert!(matches!(row("total_words").kind, OpKind::Compute { shape: ComputeShape::Reduce, .. }));
    assert!(matches!(row("sft_batches").kind, OpKind::Compute { shape: ComputeShape::ManyToMany, .. }));
    assert!(matches!(
        column("audio_clips", "snr_db").kind,
        OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, .. }
    ));
    assert_eq!(column("audio_clips", "pcm_16k").persist, PersistMode::Ephemeral);
    assert_eq!(column("audio_clips", "pcm").persist, PersistMode::Auto);
    assert_eq!(column("audio_clips", "embedding").hints["disk_cache"], "off");
    assert_eq!(call(row("audio_clips")).key.as_deref(), Some("id"));
    assert_eq!(call(row("words")).key.as_deref(), Some("none"));
    assert!(matches!(&call(column("audio_clips","qc_score")).args["kw:cfg"],
        Arg::Record(name, fields) if name == "ClipConfig" && fields.len() == 3));
    assert!(matches!(&call(row("account_positions")).args["pos:0"], Arg::Stream(_, opts)
        if opts["by"] == "true" && opts["resume"] == "\"state\"" && opts["follow"] == "true"));
    assert!(matches!(&call(row("sft_batches")).args["pos:0"], Arg::Stream(_, opts)
        if opts["count"] == "1024" && opts["ranks"] == "4"));
    let transcribe = column("audio_clips", "transcript");
    assert_eq!(transcribe.id, column("audio_clips", "cer").id);
    assert_eq!(transcribe.hints["concurrency"], "32");
    assert_eq!(transcribe.hints["retries"], "3");
    assert!(matches!(&transcribe.kind,OpKind::Compute {call,..} if matches!(
        &call.args["kw:api_key"],Arg::Secret(k) if k == "OPENAI_API_KEY"
    )));
    let bge = column("bge.embeddings", "vec");
    assert_eq!(bge.hints["batch_size"], "16");
    assert_eq!(bge.hints["disk_cache"], "pin");
    assert_eq!(bge.hints["concurrency"], "4");
    let compact = column("models.compact.embeddings", "vec");
    assert!(graph.actors[&compact.actors[0]].deterministic);
    assert_eq!(compact.hints["batch_size"], "32");
    assert_eq!(compact.hints["timeout"], "3600.0");
    assert_eq!(column("docs", "tokens").inputs["kw:vocab"], table("vocab").columns["table"]);
    assert_eq!(table("sft_metrics").row.node, table("base_ckpts").row.node);
    assert_eq!(table("sft_metrics").row.port.as_deref(), Some("MetricRecord"));
    assert_eq!(table("base_ckpts").row.port.as_deref(), Some("CheckpointRecord"));
    assert!(table("enriched_prompts").columns.contains_key("prefixed"));
    assert_eq!(row("rl").hints["keep_checkpoints"], "5");
    let OpKind::Loop { body, max_iters, stop_cond, .. } = &row("rl").kind else { panic!("missing loop") };
    assert_eq!(*max_iters, Some(200));
    assert!(stop_cond.is_some());
    let actor = graph.actors.values().find(|a| a.call.symbol == "RewardScorer").unwrap();
    assert!(!actor.deterministic);
    assert_eq!(actor.hints["replicas"], "2");
    assert!(body.nodes.values().any(|n| !n.actors.is_empty() && n.hints["retries"] == "4"));
    assert!(body.nodes.values().any(|n| matches!(&n.kind, OpKind::Compute { call, .. }
        if call.symbol == "grpo_step" && n.hints["timeout"] == "7200.0")));
    assert!(body.nodes.values().any(|n| matches!(n.kind, OpKind::Input(InputSpec::Feedback(_)))));
}

#[test]
fn stale_codegen_and_manifest_drift_are_blocking() {
    let repo = showcase();
    for file in ["ops/_types.py", "ops/dsp/src/types.rs"] {
        let mut stale = repo.clone();
        stale.add(file, format!("{}\n", stale.text(file).unwrap()));
        let err = compile(&stale).unwrap_err().to_string();
        assert!(err.contains(file) && err.contains("codegen"), "{err}");
    }
    let mut drift = repo.clone();
    drift.add("tl.lock", repo.text("tl.lock").unwrap().replace("v1.4.0", "v1.3.0"));
    let err = compile(&drift).unwrap_err().to_string();
    assert!(err.contains("lock"), "{err}");
}

fn call(node: &OpNode) -> &CallSpec {
    let OpKind::Compute { call, .. } = &node.kind else { panic!("expected compute node") };
    call
}

fn sql(node: &OpNode) -> &SqlSpec {
    let OpKind::Sql(spec) = &node.kind else { panic!("expected SQL node") };
    spec
}

#[test]
fn showcase_queries() -> Result<()> {
    let tl_lang::Preview { graph, map } = tl_lang::analyze(&showcase())?;
    let node = |file: &str, name: &str| &graph.nodes[&map.tables[&format!("{file}.tlane:{name}")].row.node];
    let pipeline = |name| node("pipeline", name);
    let report = |name| node("reports", name);
    assert_eq!(pipeline("high_snr_clips").outputs[""].last().unwrap().ty, TypeSpec::Int);
    assert_eq!(pipeline("enriched_prompts").outputs[""][3].ty, TypeSpec::List(Box::new(TypeSpec::Float)));
    assert_eq!(pipeline("metric_delta").outputs[""][3].ty, TypeSpec::Float);
    assert_eq!(sql(pipeline("live_totals")).columns[0], ["account", "qty", "fee_cents"]);
    for name in ["high_snr_clips", "enriched_prompts", "metric_delta", "live_totals"] {
        assert!(sql(pipeline(name)).incremental, "{name}");
    }
    for name in ["rated", "coverage", "ranked", "labels", "audit_count"] {
        assert!(sql(report(name)).incremental, "{name}");
    }
    for name in ["changes", "missing", "distribution"] {
        assert!(!sql(report(name)).incremental, "{name}");
    }
    let columns = |name| report(name).outputs[""].iter().map(|f| f.name.as_str()).collect::<Vec<_>>();
    assert_eq!(
        columns("provenance"),
        ["_id", "_pos", "_job", "_parent", "_call", "_cursor", "_source", "id"]
    );
    assert_eq!(columns("entries"), ["id", "score", "note"]);
    assert_eq!(columns("rated"), ["id", "text", "tokens", "score", "note"]);
    assert!(sql(report("audit_count")).columns[0].is_empty());
    assert_eq!(report("coverage").inputs["$in2"], map.tables["review.tlane:selected"].row);
    let defaults = report("defaults");
    assert!(defaults.inputs.is_empty());
    for text in ["'reviewer''s copy'", "true", "NULL", "-0.25", "65536", "0.5", "2 AS min_words"] {
        assert!(sql(defaults).query.contains(text), "{text} in {}", sql(defaults).query);
    }
    Ok(())
}

#[test]
fn showcase_review_compiles_without_an_external_sql_validator() -> Result<()> {
    // The local example has no imports from external repos and uses only simple SQL.
    let mut repo = support::example();
    for file in ["tl.toml", "pipeline.tlane", "reports.tlane"] {
        repo.0.remove(file);
    }
    let (graph, src) = compile(&repo)?;
    assert_dag(&graph);
    let table = |name: &str| &src.tables[&format!("review.tlane:{name}")];
    let row = |name| &graph.nodes[&table(name).row.node];
    let column = |name, col: &str| &graph.nodes[&table(name).columns[col].node];
    assert!(matches!(row("prompts").kind, OpKind::Compute { shape: ComputeShape::Source, .. }));
    assert!(matches!(&row("corrections").kind, OpKind::Input(InputSpec::Inline(rows)) if rows.is_empty()));
    assert_eq!(table("measured").columns["first_word"].port.as_deref(), Some("1"));
    assert_eq!(table("measured").schema[3].ty, TypeSpec::Nullable(Box::new(TypeSpec::Str)));
    assert!(sql(row("selected")).mask);
    let tokens = column("selected", "tokens");
    assert_eq!(tokens.inputs["pos:0"], table("measured").columns["text"]);
    assert_eq!(tokens.inputs["row"], table("selected").row);
    assert!(matches!(&call(tokens).args["kw:vocab"], Arg::List(items) if items.len() == 3));
    assert!(table("words").ephemeral);
    assert_eq!(row("words").persist, PersistMode::Ephemeral);
    assert_eq!(call(row("words")).key.as_deref(), Some("word"));
    assert!(matches!(
        row("inventory").kind,
        OpKind::Compute { shape: ComputeShape::ManyToMany, runtime: Runtime::Rust, .. }
    ));
    assert_eq!(table("vocabulary").row.port.as_deref(), Some("WordRow"));
    assert_eq!(table("totals").row.port.as_deref(), Some("WordCount"));
    assert_eq!(table("sample").schema[0].ty, TypeSpec::List(Box::new(TypeSpec::Named("WordRow".into()))));
    assert_eq!(table("scores").schema[1].ty, TypeSpec::Float);
    assert_eq!(table("scores").schema[2].ty, TypeSpec::Nullable(Box::new(TypeSpec::Str)));
    assert_eq!(table("annotations").schema[2].ty, TypeSpec::Tensor(vec![]));
    assert_eq!(
        table("annotations").schema[3].ty,
        TypeSpec::Tensor(vec!["f32".into(), "2".into(), "2".into()])
    );
    let OpKind::Loop { max_iters, stop_cond, bindings, .. } = &row("ramp").kind else { panic!() };
    assert!(max_iters.is_none() && stop_cond.is_some());
    assert_eq!(bindings.feedback.len(), 1);
    assert_eq!(table("ramp").row, table("ramp.history").row);
    assert!(!src.tables.contains_key("review.tlane:ramp.peak"));
    let OpKind::Loop { max_iters, stop_cond, .. } = &row("trials").kind else { panic!() };
    assert_eq!(*max_iters, Some(3));
    assert!(stop_cond.is_none());
    assert_ne!(table("trials.history").row, table("trials.peak").row);
    assert!(!src.tables.contains_key("review.tlane:trials.next_size"));
    assert!(matches!(&row("prior_peak").kind, OpKind::Input(InputSpec::Version { source, .. })
        if *source == table("trials.peak").row.target()));
    let vec = column("vectors", "vec");
    assert_eq!(vec.hints["batch_size"], "5");
    assert_eq!(vec.hints["timeout"], "1.25");
    assert_eq!(vec.hints["memory"], (32 * 1024 * 1024 - 65536).to_string());
    assert!(matches!(&row("checks").kind, OpKind::Input(InputSpec::Inline(rows))
        if rows.len() == 2 && rows.iter().all(|row| row == &["true"])));
    Ok(())
}
