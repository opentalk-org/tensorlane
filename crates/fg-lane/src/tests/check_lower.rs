use crate::check::check;
use crate::lower::{PlanStatus, lower, plan_diff};
use crate::pyast::{PyRecordKind, PySymbol, op_key, parse_python, resolve_py_source};
use crate::resolve::load_project;
use fg_logic::ir::{Name, Node, Param, Store, Target};
use fg_logic::keys;
use fg_model::ids::Key;
use std::path::Path;
use tempfile::tempdir;

#[test]
fn pyast_extracts_sync_async_generator_class_and_dataclass() {
    let src = r#"
SCALE = 2.0

def helper(v: float) -> float:
    return v * SCALE

def sync_op(x: int, y: str = "a") -> float:
    """Sync docstring."""
    # yield in comment should be ignored
    msg = "yield in string"
    def inner():
        yield 1
    return helper(float(x))

async def async_fetch(url: str) -> bytes:
    """Async docstring."""
    return b"ok"

def gen_chunks(text: str) -> Iterator[dict]:
    for part in text.split():
        yield {"chunk": part}

@dataclass
class Metric:
    """A metric record."""
    latency: float
    user_id: str = "anon"

class Embedder:
    """Stateful embedder."""
    def __init__(self, model: str, fp16: bool = True):
        self.model = model
    def __call__(self, text: str) -> list[float]:
        return [0.0]
"#;
    let m = parse_python(src);
    let PySymbol::Func(f) = &m.symbols["sync_op"] else { panic!("sync_op func") };
    assert!(!f.is_async && !f.is_generator);
    assert_eq!(f.return_type.as_deref(), Some("float"));
    assert_eq!(f.doc.as_deref(), Some("Sync docstring."));
    assert_eq!(f.params.len(), 2);
    assert!(!f.params[0].has_default && f.params[1].has_default);

    let PySymbol::Func(af) = &m.symbols["async_fetch"] else { panic!("async_fetch") };
    assert!(af.is_async && !af.is_generator);
    assert_eq!(af.return_type.as_deref(), Some("bytes"));

    let PySymbol::Func(gf) = &m.symbols["gen_chunks"] else { panic!("gen_chunks") };
    assert!(!gf.is_async && gf.is_generator);

    let PySymbol::Class(dc) = &m.symbols["Metric"] else { panic!("Metric") };
    assert_eq!(dc.kind, PyRecordKind::Dataclass);
    assert_eq!(dc.fields.len(), 2);
    assert_eq!(dc.fields[0].name, "latency");

    let PySymbol::Class(emb) = &m.symbols["Embedder"] else { panic!("Embedder") };
    assert_eq!(emb.kind, PyRecordKind::Class);
    assert_eq!(emb.init.as_ref().unwrap().params.len(), 2);
    assert_eq!(emb.call.as_ref().unwrap().return_type.as_deref(), Some("list[float]"));

    // op_key is deterministic, ignores comments, and tracks reached helpers/globals
    let k1 = op_key(&m, "sync_op").unwrap();
    let m_comment =
        parse_python(&src.replace("return helper(float(x))", "# extra comment\n    return helper(float(x))"));
    let k2 = op_key(&m_comment, "sync_op").unwrap();
    assert_eq!(k1, k2);

    let m_global = parse_python(&src.replace("SCALE = 2.0", "SCALE = 3.0"));
    assert_ne!(k1, op_key(&m_global, "sync_op").unwrap());

    // Bad github spec rejected offline
    assert!(resolve_py_source("github:bad-spec", Path::new(".")).is_err());
}

#[test]
fn check_valid_strict_shape_and_tune_errors() {
    let dir = tempdir().unwrap();
    let py = dir.path().join("ops.py");
    std::fs::write(
        &py,
        r#"
@dataclass
class Metric:
    latency: float

def untyped_op(x):
    return x

def scalar_op(x: str) -> str:
    return x.upper()

def gen_op(x: str) -> Iterator[Metric]:
    yield Metric(latency=1.0)

def agg_op(rows: Iterator[dict]) -> dict:
    return {}

def pair_op(x: str) -> tuple[str, str]:
    return (x, "en")
"#,
    )
    .unwrap();

    // 1. Valid pipeline passes non-strict check
    let lane_ok = dir.path().join("ok.lane");
    std::fs::write(
        &lane_ok,
        r#"
from python("./ops.py") import untyped_op, scalar_op, gen_op, agg_op, pair_op, Metric
let src $= { id: str text: str }
let items $= {
    from gen_op(src.text)
    (a, b) $= pair_op(items.latency)
    u $= untyped_op(items.a)
}
let total $= agg_op(stream(items))
tune scalar_op(batch = Batch(max_items = 32, cost = "audio.duration_s"))
"#,
    )
    .unwrap();
    let res = load_project(&lane_ok).unwrap();
    let rep = check(&res, false).unwrap();
    assert!(rep.ops.contains_key("scalar_op"));
    assert!(rep.records.contains_key("Metric"));

    // 2. Strict mode catches untyped_op
    let errs = check(&res, true).unwrap_err();
    assert!(errs.iter().any(|d| d.message.contains("untyped_op") && d.message.contains("return type")));

    // 3. Shape mismatch + stream missing + unknown tune target + bad Batch cost
    let lane_bad = dir.path().join("bad.lane");
    std::fs::write(
        &lane_bad,
        r#"
from python("./ops.py") import scalar_op, gen_op, agg_op
let src $= { id: str text: str }
let t $= {
    from scalar_op(src.text)
    bad_col $= gen_op(t.text)
}
let bad_val $= agg_op(src)
tune ghost_op(batch = Batch(cost = "not valid!"))
"#,
    )
    .unwrap();
    let res_bad = load_project(&lane_bad).unwrap();
    let errs = check(&res_bad, false).unwrap_err();
    assert!(errs.iter().any(|d| d.message.contains("generator op")), "{errs:?}");
    assert!(errs.iter().any(|d| d.message.contains("cannot call generator")), "{errs:?}");
    assert!(errs.iter().any(|d| d.message.contains("stream(...)")), "{errs:?}");
    assert!(errs.iter().any(|d| d.message.contains("unknown tune target 'ghost_op'")), "{errs:?}");
    assert!(errs.iter().any(|d| d.message.contains("invalid Batch cost")), "{errs:?}");
}

#[test]
fn lower_ephemeral_unpack_sql_tag_writer_worker_and_plan_diff() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("media.py"),
        "def download(url: str) -> bytes:\n    return b''\ndef transcribe(audio: bytes) -> tuple[str, str]:\n    return ('hi', 'en')\n",
    )
    .unwrap();
    let lane = dir.path().join("main.lane");
    std::fs::write(
        &lane,
        r#"
project("demo", store = env("FG_DEMO_STORE_UNUSED", default = "s3://demo/store"))
from python("./media.py") import download, transcribe

let raw_a $= { id: str url: str }
let raw_b $= { id: str url: str }

let videos *= {
    from raw_a
    from raw_b
    audio = download(videos.url)
    (text, lang) $= transcribe(videos.audio)
}

let diff_view $= sql`
    SELECT * FROM ${videos@"v1-baseline"}
    UNION ALL
    SELECT * FROM ${videos}
`

worker gpu_pool(
    ops = [transcribe],
    env = "docker://ghcr.io/org/ml@sha256:abc",
    gpu = 1,
    cpu = 4,
    memory = 24GB,
    count = 2,
    hosts = ["gpu-*"],
)

run branch_a(raw_a, tag = "v2-release", limit = 50, follow = true)
"#,
    )
    .unwrap();
    let res = load_project(&lane).unwrap();
    let rep = check(&res, true).unwrap();
    let lowered = lower(&res, &rep);

    assert_eq!(lowered.project.as_deref(), Some("demo"));
    assert_eq!(lowered.default_store.as_deref(), Some("s3://demo/store"));
    assert_eq!(lowered.tags, vec!["v2-release"]);

    // Ephemeral `audio` got `_`-prefixed name and Store::Unstored
    let eph = lowered
        .graph
        .nodes
        .iter()
        .find(|(n, node)| {
            matches!(n, Name::Column { table, column } if table == "videos" && column.starts_with('_'))
                && matches!(node, Node::Column { op, store: Store::Unstored, .. } if op.name == "download")
        })
        .expect("ephemeral download column");
    let Name::Column { column: eph_col, .. } = eph.0 else { unreachable!() };
    assert_eq!(eph_col.len(), 13); // '_' + 12 hex chars

    // Multi-column unpack `(text, lang) $= transcribe(videos.audio)` -> unstored parent + stored projections
    let text_node = &lowered.graph.nodes[&Name::Column { table: "videos".into(), column: "text".into() }];
    let Node::Column { params, store: Store::Stored, .. } = text_node else { panic!("text stored col") };
    let Param::Column { column: parent_col, fields } = &params["in"] else { panic!("field projection") };
    assert!(parent_col.starts_with('_'));
    assert_eq!(fields, &vec!["text".to_string()]);
    assert!(matches!(
        lowered.graph.nodes.get(&Name::Column { table: "videos".into(), column: parent_col.clone() }),
        Some(Node::Column { store: Store::Unstored, .. })
    ));

    // SQL `videos@"v1-baseline"` rewritten to `"videos@v1-baseline"`
    let Node::View { sql, .. } = &lowered.graph.nodes[&Name::View("diff_view".into())] else {
        panic!("diff_view")
    };
    assert!(sql.contains("\"videos@v1-baseline\""), "sql was: {sql}");

    // WorkerDef
    assert_eq!(lowered.workers.len(), 1);
    assert_eq!(lowered.workers[0].name, "gpu_pool");
    assert_eq!(lowered.workers[0].gpu, 1.0);
    assert_eq!(lowered.workers[0].memory, "24GB");
    assert_eq!(lowered.workers[0].count, 2);

    // RunSpec: Target::Writer for multi-writer branch + RunOptions.tag/limit/follow
    let run = &lowered.runs["branch_a"];
    assert!(run.targets.contains(&Target::Writer { table: "videos".into(), source: "raw_a".into() }));
    assert_eq!(run.options.tag.as_deref(), Some("v2-release"));
    assert_eq!(run.options.limit, Some(50));
    assert!(run.options.follow);

    // plan_diff: New -> Cached -> StaleOp
    let cold = plan_diff(&lowered, None, &[], &[]);
    assert_eq!(cold.cached, 0);
    assert!(cold.new_nodes > 0);

    let Node::Column { op: dl_op, params: dl_p, constants: dl_c, .. } = eph.1 else { unreachable!() };
    let dl_rk = keys::recipe_key(&dl_op.op_key, &dl_c.0, &keys::binding(dl_p.values()));
    let warm = plan_diff(
        &lowered,
        None,
        &[("download".into(), dl_op.op_key)],
        &[("videos".into(), eph_col.clone(), dl_rk)],
    );
    let eph_entry = warm.entries.iter().find(|e| e.node == format!("videos.{eph_col}")).unwrap();
    assert_eq!(eph_entry.status, PlanStatus::Cached);

    let stale = plan_diff(&lowered, None, &[("download".into(), Key([9u8; 16]))], &[]);
    let stale_entry = stale.entries.iter().find(|e| e.node == format!("videos.{eph_col}")).unwrap();
    assert_eq!(stale_entry.status, PlanStatus::StaleOp);
}

#[test]
fn check_and_lower_real_p1_small_order_proto_lane() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().parent().unwrap();
    let lane_path = root.join("examples/pipelines/round1/p1_small_order_proto.lane");
    let resolved = load_project(&lane_path).unwrap();
    let report = check(&resolved, true).unwrap_or_else(|ds| panic!("strict check failed: {ds:?}"));
    let lowered = lower(&resolved, &report);

    assert_eq!(lowered.tables.len(), 1);
    assert_eq!(lowered.tables[0].name, "orders");
    assert!(lowered.tables[0].options.create_only);
    assert!(
        lowered.graph.nodes.contains_key(&Name::Column { table: "orders".into(), column: "norm".into() })
    );
    assert!(
        lowered.graph.nodes.contains_key(&Name::Column { table: "orders".into(), column: "risk".into() })
    );
    assert!(
        lowered.graph.nodes.contains_key(&Name::Column { table: "orders".into(), column: "diag".into() })
    );
    assert!(lowered.graph.nodes.contains_key(&Name::Value("summary".into())));
    assert!(lowered.runs.contains_key("cold_run"));
    assert!(lowered.runs.contains_key("single_use_diag"));

    // Verify `tune normalize_order(batch = Batch(max_items = 64))` was applied
    let Node::Column { op, .. } =
        &lowered.graph.nodes[&Name::Column { table: "orders".into(), column: "norm".into() }]
    else {
        panic!("norm column")
    };
    assert_eq!(op.exec.batch.as_ref().unwrap().max_items, 64);

    // Verify plan_diff scoped to `single_use_diag`
    let diag_plan = plan_diff(&lowered, Some("single_use_diag"), &[], &[]);
    assert!(diag_plan.entries.iter().any(|e| e.node == "orders.diag"));
    assert!(diag_plan.entries.iter().any(|e| e.node == "orders.risk"));
    assert!(!diag_plan.entries.iter().any(|e| e.node == "summary"));
}
