//! Compile the actual project from docs, supplying the offline lockfiles and
//! dependency source trees deliberately omitted from the published example.
use tl_core::*;
use tl_lang::compile;

fn showcase() -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    macro_rules! files {
        ($($path:literal),+ $(,)?) => {$(
            repo.add($path,include_str!(concat!("../../../docs/example/",$path)));
        )+};
    }
    files!(
        "tl.toml",
        "pipeline.tlane",
        "types.tlane",
        "models/bge.tlane",
        "ops/train.py",
        "ops/_types.py",
        "ops/dsp/Cargo.toml",
        "ops/dsp/src/lib.rs",
        "ops/dsp/src/types.rs",
        "data/raw_audio.jsonl",
        "data/prompts.jsonl",
    );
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
    let mut repo = showcase();
    // Distinct names may coincide in separate files, including unrelated graphs.
    repo.add("other.tlane", "let prompts = [\"independent\"]");
    assert!(matches!(compile(&repo), Err(Error::Schema(s)) if s.contains("logical validator")));
    let tl_lang::Preview { graph, map: src } = tl_lang::analyze(&repo).unwrap();
    assert_dag(&graph);
    let table = |name: &str| &src.tables[&format!("pipeline.tlane:{name}")];
    let row = |name: &str| &graph.nodes[&table(name).row.node];
    let column = |name: &str, col: &str| &graph.nodes[&table(name).columns[col].node];
    assert_ne!(src.tables["other.tlane:prompts"].row, table("prompts").row);
    assert_eq!(table("bge.embeddings").row, src.tables["models/bge.tlane:embeddings"].row);
    assert_eq!(table("prep.curated_clips").row, src.tables["@audio_prep/pipeline.tlane:curated_clips"].row);
    assert!(matches!(row("seed_docs").kind, OpKind::Input(InputSpec::Editable)));
    assert!(table("seed_docs").schema[0].key);
    assert!(matches!(row("raw_audio").kind, OpKind::Input(InputSpec::External { .. })));
    assert!(matches!(row("stop_words").kind, OpKind::Input(InputSpec::Inline(_))));
    assert!(matches!(row("baseline_metrics").kind, OpKind::Input(InputSpec::Version { .. })));
    assert!(matches!(row("all_metrics").kind, OpKind::Union));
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
    let transcribe = column("audio_clips", "transcript");
    assert_eq!(transcribe.id, column("audio_clips", "cer").id);
    assert_eq!(transcribe.hints["concurrency"], "32");
    assert_eq!(transcribe.hints["retries"], "3");
    assert!(matches!(&transcribe.kind,OpKind::Compute {call,..} if matches!(
        &call.args["kw:api_key"],Arg::Secret(k) if k == "OPENAI_API_KEY"
    )));
    assert_eq!(column("bge.embeddings", "vec").hints["batch_size"], "16");
    assert_eq!(column("docs", "tokens").inputs["kw:vocab"], table("vocab").columns["table"]);
    assert_eq!(table("sft_metrics").row.node, table("base_ckpts").row.node);
    assert_eq!(table("sft_metrics").row.port.as_deref(), Some("MetricRecord"));
    assert_eq!(table("base_ckpts").row.port.as_deref(), Some("CheckpointRecord"));
    for name in ["high_snr_clips", "enriched_prompts", "metric_delta", "live_totals"] {
        assert!(matches!(row(name).kind, OpKind::Sql(_)));
    }
    assert!(table("enriched_prompts").columns.contains_key("prefixed"));
    assert_eq!(row("rl").hints["keep_checkpoints"], "5");
    let OpKind::Loop { body, max_iters, stop_cond, .. } = &row("rl").kind else { panic!("missing loop") };
    assert_eq!(*max_iters, Some(200));
    assert!(stop_cond.is_some());
    let actor = graph.actors.values().find(|a| a.call.symbol == "RewardScorer").unwrap();
    assert!(!actor.deterministic);
    assert_eq!(actor.hints["replicas"], "2");
    assert!(body.nodes.values().any(|n| !n.actors.is_empty()));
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
