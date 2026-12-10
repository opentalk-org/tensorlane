use crate::check::check;
use crate::lower::{lower, lower_with_vars};
use crate::resolve::load_project;
use crate::tvar::{TableSeed, load_tvar_file};
use fg_logic::ir::{Name, Node, Param, Target};
use tempfile::tempdir;

#[test]
fn strict_tlane_vs_trun_separation() {
    let dir = tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def upper(x: str) -> str:\n    return x.upper()\n").unwrap();

    // 1. .tlane containing deploy keywords must emit exact diagnostics
    let bad_tlane = dir.path().join("bad.tlane");
    std::fs::write(
        &bad_tlane,
        r#"
project("p")
vars ./dev.tvar
from python("./ops.py") import upper
let docs $= { id: str, text: str, u $= upper(docs.text) }
tune upper(retries = 2)
storage docs(doc = "d")
worker cpu(ops = [upper])
run dev(docs)
"#,
    )
    .unwrap();
    let res = load_project(&bad_tlane).unwrap();
    let errs = check(&res, true).unwrap_err();
    for kw in ["project", "vars", "tune", "storage", "worker", "run"] {
        let expected = format!("'{kw}' is only allowed in .trun files, not .tlane");
        assert!(errs.iter().any(|d| d.message == expected), "missing `{expected}` in {errs:?}");
    }

    // 2. .trun containing topology keywords must emit diagnostics
    let bad_trun = dir.path().join("bad.trun");
    std::fs::write(
        &bad_trun,
        r#"
from python("./ops.py") import upper
let x $= { id: str }
op u = upper()
actor a = upper()
fn f(t) { return t }
"#,
    )
    .unwrap();
    let res2 = load_project(&bad_trun).unwrap();
    let errs2 = check(&res2, false).unwrap_err();
    for kw in ["from python", "let", "op", "actor", "fn"] {
        let expected = format!("'{kw}' is only allowed in .tlane files, not .trun");
        assert!(errs2.iter().any(|d| d.message == expected), "missing `{expected}` in {errs2:?}");
    }
}

#[test]
fn op_and_actor_declarations_bind_init_and_call_signatures() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("models.py"),
        r#"
class VerbatimTranscriber:
    def __init__(self, model: str, spec: str = "default"):
        self.model = model
    def __call__(self, audio_bytes: bytes, lang: str = "en") -> str:
        return "hi"

class RewardScorer:
    def __init__(self, length_weight: float, keyword_weight: float):
        self.lw = length_weight
    def __call__(self, response_text: str) -> float:
        return 1.0
"#,
    )
    .unwrap();

    let topo = dir.path().join("pipe.tlane");
    std::fs::write(
        &topo,
        r#"
from python("./models.py") import VerbatimTranscriber, RewardScorer

op nemotron_verbatim = VerbatimTranscriber(model = "nemotron-v1", spec = "verbatim")
actor reward_actor = RewardScorer(length_weight = 0.35, keyword_weight = 0.65)

let clips $= {
  id: str
  audio: bytes
  transcript $= nemotron_verbatim(clips.audio)
  reward $= reward_actor(clips.transcript)
}
"#,
    )
    .unwrap();
    let run_file = dir.path().join("dev.trun");
    std::fs::write(
        &run_file,
        r#"
import ./pipe.tlane
tune nemotron_verbatim(retries = 3)
run dev(clips)
"#,
    )
    .unwrap();

    let res = load_project(&run_file).unwrap();
    let rep = check(&res, true).unwrap_or_else(|e| panic!("check failed: {e:?}"));
    assert!(rep.ops.contains_key("nemotron_verbatim"));
    assert!(rep.actors.contains("reward_actor"));
    assert!(rep.ops.contains_key("reward_actor"));

    let low = lower(&res, &rep);

    // `nemotron_verbatim` call gets abs entry, op.init, tune, and __call__ positional param `audio_bytes`
    let Node::Column { op, params, .. } =
        &low.graph.nodes[&Name::Column { table: "dev.pipe.clips".into(), column: "transcript".into() }]
    else {
        panic!("clips.transcript");
    };
    assert!(
        op.entry.starts_with('/') && op.entry.ends_with("models.py:VerbatimTranscriber"),
        "entry={}",
        op.entry
    );
    assert!(op.init.contains_key("model") && op.init.contains_key("spec"), "init={:?}", op.init);
    assert_eq!(op.exec.retries, 3);
    assert!(params.contains_key("audio_bytes"), "params={params:?}");

    // `reward_actor` emits Node::Actor AND calls bind `response_text` with `RewardScorer` entry + init
    let Node::Actor { op: act_op, params: act_init, .. } =
        &low.graph.nodes[&Name::Actor("reward_actor".into())]
    else {
        panic!("Actor(reward_actor)");
    };
    assert!(act_op.entry.ends_with("models.py:RewardScorer"));
    assert!(act_init.contains_key("length_weight") && act_init.contains_key("keyword_weight"));

    let Node::Column { op: rew_op, params: rew_p, .. } =
        &low.graph.nodes[&Name::Column { table: "dev.pipe.clips".into(), column: "reward".into() }]
    else {
        panic!("clips.reward");
    };
    assert!(rew_op.entry.ends_with("models.py:RewardScorer"));
    assert!(rew_op.init.contains_key("length_weight") && rew_op.init.contains_key("keyword_weight"));
    assert!(rew_p.contains_key("response_text"), "rew_p={rew_p:?}");

    // Unknown callee in `op` fails check
    let bad_op = dir.path().join("bad_op.tlane");
    std::fs::write(&bad_op, "op broken = MissingClass(x = 1)\n").unwrap();
    let errs = check(&load_project(&bad_op).unwrap(), false).unwrap_err();
    assert!(errs.iter().any(|d| d.message.contains("unknown op callee 'MissingClass'")), "{errs:?}");
}

#[test]
fn spread_union_shorthand_and_inline_data_tables() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("rl.py"),
        r#"
@dataclass
class MetricRecord:
    step: int
    loss: float

@dataclass
class CheckpointRecord:
    ckpt_id: str

@dataclass
class PromptRow:
    id: str
    prompt: str
    difficulty: float

def run_sft(rows: Iterator[PromptRow]) -> Iterator[MetricRecord]:
    yield MetricRecord(step=1, loss=0.5)

def run_grpo(rows: Iterator[PromptRow]) -> Iterator[MetricRecord]:
    yield MetricRecord(step=2, loss=0.3)

def collate_rl(rows: Iterator[PromptRow], batch_size: int = 4) -> Iterator[MetricRecord]:
    yield MetricRecord(step=3, loss=0.2)

def double_loss(loss: float) -> float:
    return loss * 2.0
"#,
    )
    .unwrap();

    let topo = dir.path().join("train_rl.tlane");
    std::fs::write(
        &topo,
        r#"
from python("./rl.py") import MetricRecord, CheckpointRecord, run_sft, run_grpo, collate_rl, double_loss

type PromptRow {
  id: str
  prompt: str
  difficulty: float
}
type MetricRecord {
  step: int
  loss: float
}
type CheckpointRecord {
  ckpt_id: str
  step: int
}

// Inline data table (schema inferred from JSON-style records)
let rl_prompts $= [
  { id: "p_01", prompt: "explain grpo", difficulty: 0.45 },
  { id: "p_02", prompt: "write rust", difficulty: 0.80 },
]

// Schema + inline rows
let languages $= { code: str, name: str } = [
  { code: "en", name: "English" },
]

let sft_split = run_sft(stream(rl_prompts))
let grpo_split = run_grpo(stream(rl_prompts))

// Single-from shorthand
let sft_ckpts $= sft_split[CheckpointRecord]
let sft_metrics $= sft_split[MetricRecord]

// Spread union shorthand (no braces)
let metrics $~= [...sft_split[MetricRecord], ...grpo_split[MetricRecord]]

// Spread union inside table block with trailing comma + computed column
let enriched_metrics $= {
  from [
    ...grpo_split[MetricRecord],
    ...sft_metrics,
  ],
  loss2 $= double_loss(enriched_metrics.loss)
}

// Stored generator op shorthand
let rl_batches $= collate_rl(stream(rl_prompts), batch_size = 4)
"#,
    )
    .unwrap();

    let res = load_project(&topo).unwrap();
    let rep = check(&res, true).unwrap_or_else(|e| panic!("check failed: {e:?}"));
    assert!(rep.tables["rl_prompts"].columns.contains_key("prompt"));
    assert_eq!(rep.tables["rl_prompts"].columns["difficulty"], "float");
    assert_eq!(rep.tables["languages"].columns["code"], "str");
    assert!(rep.tables["sft_ckpts"].columns.contains_key("ckpt_id"));
    assert!(rep.tables["metrics"].columns.contains_key("loss"));
    assert!(rep.tables["enriched_metrics"].columns.contains_key("loss2"));

    let low = lower(&res, &rep);

    // Inline data tables emit TableInit.inline_rows + Lowered.seeds
    let rl_init =
        low.tables.iter().find(|t| t.name == "train_rl.train_rl.rl_prompts").expect("rl_prompts TableInit");
    assert_eq!(rl_init.inline_rows.len(), 2);
    assert_eq!(rl_init.inline_rows[0]["id"], "p_01");
    assert!(
        matches!(low.seeds.get("train_rl.train_rl.rl_prompts"), Some(TableSeed::Inline(rows)) if rows.len() == 2)
    );

    let lang_init =
        low.tables.iter().find(|t| t.name == "train_rl.train_rl.languages").expect("languages TableInit");
    assert_eq!(lang_init.fields, vec![("code".into(), "str".into()), ("name".into(), "str".into())]);
    assert_eq!(lang_init.inline_rows.len(), 1);
    assert_eq!(lang_init.inline_rows[0]["code"], "en");

    // Shorthand writers + spread unions
    assert!(low.graph.targets.contains(&Target::Table("train_rl.train_rl.sft_ckpts".into())));
    assert!(low.graph.targets.contains(&Target::Table("train_rl.train_rl.metrics".into())));
    assert!(low.graph.targets.contains(&Target::Table("train_rl.train_rl.rl_batches".into())));
    let metric_writers: Vec<_> = low
        .graph
        .nodes
        .keys()
        .filter(|n| matches!(n, Name::Writer { table, .. } if table == "train_rl.train_rl.metrics"))
        .collect();
    assert_eq!(metric_writers.len(), 2, "expected 2 writers for metrics: {metric_writers:?}");
    let enriched_writers: Vec<_> = low
        .graph
        .nodes
        .keys()
        .filter(|n| matches!(n, Name::Writer { table, .. } if table == "train_rl.train_rl.enriched_metrics"))
        .collect();
    assert_eq!(enriched_writers.len(), 2);
}

#[test]
fn tvar_file_loading_seeds_and_scalar_substitution() {
    let dir = tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def search(q: str, token: str) -> str:\n    return q\n")
        .unwrap();
    std::fs::write(dir.path().join("gold_eval.jsonl"), "{\"id\":\"g1\"}\n").unwrap();
    std::fs::write(dir.path().join("gold_eval.parquet"), b"PAR1").unwrap();

    let tvar_path = dir.path().join("dev.tvar");
    std::fs::write(
        &tvar_path,
        r#"
// Scalar vars & secrets
gpu_count = 0
store_uri = "s3://dev/bucket"
hf_token  = secret("HF_TOKEN")

// Table seeds: inline rows, JSONL, or Parquet
seed_queries = [
  { id: "q_01", query: "distributed training", language: "en", max_clips: 3 },
]
gold_eval = from_jsonl("./gold_eval.jsonl")
big_eval  = from_parquet("./gold_eval.parquet")
"#,
    )
    .unwrap();

    // Direct load_tvar_file API
    let parsed_vars = load_tvar_file(&tvar_path).unwrap();
    assert!(parsed_vars.scalars.contains_key("gpu_count"));
    assert!(parsed_vars.scalars.contains_key("hf_token"));
    assert!(matches!(parsed_vars.tables.get("seed_queries"), Some(TableSeed::Inline(r)) if r.len() == 1));
    assert!(
        matches!(parsed_vars.tables.get("gold_eval"), Some(TableSeed::Jsonl(p)) if p.ends_with("gold_eval.jsonl"))
    );
    assert!(
        matches!(parsed_vars.tables.get("big_eval"), Some(TableSeed::Parquet(p)) if p.ends_with("gold_eval.parquet"))
    );

    // Full .trun + .tlane + vars ./dev.tvar + CLI override via lower_with_vars
    std::fs::write(
        dir.path().join("pipe.tlane"),
        r#"
from python("./ops.py") import search
let seed_queries $= { id: str, query: str, out $= search(seed_queries.query, token = hf_token) }
"#,
    )
    .unwrap();
    let trun = dir.path().join("dev.trun");
    std::fs::write(
        &trun,
        r#"
import ./pipe.tlane
vars ./dev.tvar
project("demo", store = store_uri)
worker gpu_pool(ops = [search], count = env("GPU_COUNT", default = 4))
run dev(seed_queries)
"#,
    )
    .unwrap();

    let res = load_project(&trun).unwrap();
    let rep = check(&res, true).unwrap_or_else(|e| panic!("check failed: {e:?}"));
    let low = lower(&res, &rep);

    assert_eq!(low.default_store.as_deref(), Some("s3://dev/bucket"));
    assert_eq!(low.workers[0].count, 0, "gpu_count=0 from .tvar should override env default=4");
    assert!(matches!(low.seeds.get("demo.pipe.seed_queries"), Some(TableSeed::Inline(r)) if r.len() == 1));
    assert!(matches!(low.seeds.get("gold_eval"), Some(TableSeed::Jsonl(_))));
    assert!(matches!(low.seeds.get("big_eval"), Some(TableSeed::Parquet(_))));

    let Node::Column { params, .. } =
        &low.graph.nodes[&Name::Column { table: "demo.pipe.seed_queries".into(), column: "out".into() }]
    else {
        panic!("seed_queries.out");
    };
    assert_eq!(params.get("token"), Some(&Param::Secret("HF_TOKEN".into())));

    // CLI --var-file override via lower_with_vars
    let cli_tvar = dir.path().join("prod.tvar");
    std::fs::write(&cli_tvar, "gpu_count = 8\n").unwrap();
    let extra = load_tvar_file(&cli_tvar).unwrap();
    let low_prod = lower_with_vars(&res, &rep, &extra);
    assert_eq!(low_prod.workers[0].count, 8);
}

#[test]
fn op_decl_rejects_def_factories_and_op_as_arg() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        r#"
def raw_synth(text: str) -> str:
    return text

def synth_factory(fn_synth, model: dict):
    return fn_synth

class Wrapper:
    def __init__(self, fn_synth):
        self.fn = fn_synth
    def __call__(self, text: str) -> str:
        return text

def apply_op(text: str, fn_synth) -> str:
    return text
"#,
    )
    .unwrap();
    let lane = dir.path().join("bad.tlane");
    std::fs::write(
        &lane,
        r#"
from python("./ops.py") import raw_synth, synth_factory, Wrapper, apply_op
op from_factory = synth_factory(fn_synth = raw_synth, model = {})
op from_wrapper = Wrapper(fn_synth = raw_synth)
let t $= {
    text: str
    out $= apply_op(t.text, raw_synth)
}
"#,
    )
    .unwrap();
    let res = load_project(&lane).unwrap();
    let errs = check(&res, false).unwrap_err();
    let msgs: Vec<&str> = errs.iter().map(|d| d.message.as_str()).collect();
    assert!(
        msgs.iter().any(
            |m| m.contains("must instantiate a stateful Python class, not call function 'synth_factory'")
        ),
        "expected factory rejection, got: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("cannot pass Python op 'raw_synth' as an argument to 'from_wrapper'")),
        "expected op-as-arg rejection in op init, got: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("cannot pass Python op 'raw_synth' as an argument to 'apply_op'")),
        "expected op-as-arg rejection in column call, got: {msgs:?}"
    );
}

#[test]
fn catch_all_worker_captures_unassigned_ops() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        "def gpu_op(x: str) -> str:\n    return x\ndef cpu_a(x: str) -> str:\n    return x\ndef cpu_b(x: str) -> str:\n    return x\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pipe.tlane"),
        "from python(\"./ops.py\") import gpu_op, cpu_a, cpu_b\nlet t $= {\n    x: str\n    a $= gpu_op(t.x)\n    b $= cpu_a(t.a)\n    c $= cpu_b(t.b)\n}\n",
    )
    .unwrap();
    let trun = dir.path().join("run.trun");
    std::fs::write(
        &trun,
        "import ./pipe.tlane\nworker gpu(ops = [gpu_op], vram = 8GB)\nworker cpu(count = 4)\nrun all(t)\n",
    )
    .unwrap();
    let res = load_project(&trun).unwrap();
    let rep = check(&res, true).unwrap();
    let low = lower(&res, &rep);
    let cpu = low.workers.iter().find(|w| w.name == "cpu").unwrap();
    let ops: Vec<&str> = cpu.ops.iter().map(|l| l.op.as_str()).collect();
    assert_eq!(ops, vec!["cpu_a", "cpu_b"]);

    // Duplicate catch-all worker is rejected.
    let bad = dir.path().join("bad.trun");
    std::fs::write(&bad, "import ./pipe.tlane\nworker w1(count = 2)\nworker w2(ops = \"*\", count = 2)\n")
        .unwrap();
    let errs = check(&load_project(&bad).unwrap(), true).unwrap_err();
    assert!(errs.iter().any(|d| d.message.contains("duplicate catch-all worker")), "{errs:?}");
}

#[test]
fn inline_call_in_op_init_lowers_to_shared_cached_value_node_across_files() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("assets.py"),
        "from pathlib import Path\n\ndef asset(uri: str, files: list[str] | None = None) -> Path:\n    return Path(uri)\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("model.py"),
        "from pathlib import Path\n\nclass Synth:\n    def __init__(self, model_dir: Path, shared_dir: Path) -> None:\n        self.model_dir = model_dir\n        self.shared_dir = shared_dir\n    def __call__(self, text: str) -> bytes:\n        return text.encode()\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("adapters")).unwrap();
    std::fs::write(
        dir.path().join("adapters/a.tlane"),
        "from python(\"../assets.py\") import asset\n\
         from python(\"../model.py\") import Synth\n\
         op synth = Synth(\n\
           model_dir = asset(\"hf://org/model-a@sha1\", files = [\"*.bin\"]),\n\
           shared_dir = asset(\"hf://org/shared-vocoder@sha0\", files = [\"voc.bin\"]),\n\
         )\n\
         let out $= {\n  text: str\n  audio $= synth(out.text)\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("adapters/b.tlane"),
        "from python(\"../assets.py\") import asset as fetch_asset\n\
         from python(\"../model.py\") import Synth\n\
         op synth = Synth(\n\
           model_dir = fetch_asset(\"hf://org/model-b@sha2\", files = [\"*.bin\"]),\n\
           shared_dir = fetch_asset(\"hf://org/shared-vocoder@sha0\", files = [\"voc.bin\"]),\n\
         )\n\
         let out $= {\n  text: str\n  audio $= synth(out.text)\n}\n",
    )
    .unwrap();
    let entry = dir.path().join("main.tlane");
    std::fs::write(&entry, "import ./adapters/* as adapters\nlet all_out $= { from [...adapters.*.out] }\n")
        .unwrap();

    let res = load_project(&entry).unwrap();
    let rep = check(&res, true).unwrap_or_else(|e| panic!("check failed: {e:?}"));
    let low = lower(&res, &rep);

    let val_nodes: Vec<_> = low
        .graph
        .nodes
        .iter()
        .filter_map(|(k, v)| match (k, v) {
            (Name::Value(n), Node::Value { .. }) => Some(n.clone()),
            _ => None,
        })
        .collect();
    // 3 distinct assets total (model-a, model-b, shared-vocoder), NOT 4 — shared-vocoder is deduplicated!
    assert_eq!(val_nodes.len(), 3, "expected 3 shared inline Node::Value nodes, got {val_nodes:?}");
    for vn in &val_nodes {
        assert!(
            !low.graph.targets.contains(&fg_logic::ir::Target::Value(vn.clone())),
            "inline asset node {vn} must be cached like ~= (not a top-level Target::Value)"
        );
    }

    let audio_ops: Vec<_> = low
        .graph
        .nodes
        .iter()
        .filter_map(|(k, v)| match (k, v) {
            (Name::Column { column, .. }, Node::Column { op, .. }) if column == "audio" => Some(op),
            _ => None,
        })
        .collect();
    assert_eq!(audio_ops.len(), 2);
    let shared_0 = match audio_ops[0].init.get("shared_dir") {
        Some(fg_logic::ir::Param::Value { value, .. }) => value.clone(),
        other => panic!("expected Param::Value for shared_dir, got {other:?}"),
    };
    let shared_1 = match audio_ops[1].init.get("shared_dir") {
        Some(fg_logic::ir::Param::Value { value, .. }) => value.clone(),
        other => panic!("expected Param::Value for shared_dir, got {other:?}"),
    };
    assert_eq!(shared_0, shared_1, "two files inlining identical asset must share one Node::Value key");
    let model_0 = match audio_ops[0].init.get("model_dir") {
        Some(fg_logic::ir::Param::Value { value, .. }) => value.clone(),
        other => panic!("expected Param::Value for model_dir, got {other:?}"),
    };
    let model_1 = match audio_ops[1].init.get("model_dir") {
        Some(fg_logic::ir::Param::Value { value, .. }) => value.clone(),
        other => panic!("expected Param::Value for model_dir, got {other:?}"),
    };
    assert_ne!(model_0, model_1, "different asset URIs must produce distinct Node::Value keys");
}

#[test]
fn unlowerable_call_in_op_args_is_check_error() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        "from typing import Iterator\n\n\
         def gen(x: str) -> Iterator[str]:\n    yield x\n\n\
         class Cls:\n    def __init__(self, a: str) -> None:\n        self.a = a\n    def __call__(self, x: str) -> str:\n        return x\n",
    )
    .unwrap();
    let bad = dir.path().join("bad.tlane");
    std::fs::write(
        &bad,
        "from python(\"./ops.py\") import Cls, gen\n\
         op c1 = Cls(a = unknown_fn(\"x\"))\n\
         op c2 = Cls(a = gen(\"x\"))\n\
         let t $= {\n  x: str\n  y $= c1(t.x)\n  z $= c2(t.x)\n}\n",
    )
    .unwrap();
    let errs = check(&load_project(&bad).unwrap(), true).unwrap_err();
    let msgs: Vec<&str> = errs.iter().map(|d| d.message.as_str()).collect();
    assert!(
        msgs.iter().any(|m| m.contains("unknown_fn") && m.contains("cannot be lowered")),
        "expected unknown call error, got {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.contains("generator/actor op 'gen'")),
        "expected generator inline call error, got {msgs:?}"
    );
}

#[test]
fn from_store_seed_parses_and_lowers() {
    let dir = tempdir().unwrap();
    let tvar_path = dir.path().join("prod.tvar");
    std::fs::write(&tvar_path, "clips = from_store(\"clips\")\n").unwrap();

    let parsed = load_tvar_file(&tvar_path).unwrap();
    assert_eq!(parsed.tables.get("clips"), Some(&TableSeed::Store("clips".into())));

    std::fs::write(dir.path().join("pipe.tlane"), "let clips $= { id: str, text: str }\n").unwrap();
    let trun = dir.path().join("prod.trun");
    std::fs::write(&trun, "import ./pipe.tlane\nvars ./prod.tvar\nproject(\"demo\")\nrun prod(clips)\n")
        .unwrap();

    let res = load_project(&trun).unwrap();
    let rep = check(&res, true).unwrap_or_else(|e| panic!("check failed: {e:?}"));
    let low = lower(&res, &rep);
    assert_eq!(low.seeds.get("clips"), Some(&TableSeed::Store("clips".into())));
    assert_eq!(low.table_names.get("clips").map(String::as_str), Some("clips"));
}
