use crate::check::{check, check_partial};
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
    SELECT prev.url, cur.text FROM ${videos@"v1-baseline"} prev
    JOIN ${videos} cur ON prev.url = cur.url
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

    let vid = "demo.main.videos";
    let eph = lowered
        .graph
        .nodes
        .iter()
        .find(|(n, node)| {
            matches!(n, Name::Column { table, column } if table == vid && column.starts_with('_'))
                && matches!(node, Node::Column { op, store: Store::Unstored, .. } if op.name == "download")
        })
        .expect("ephemeral download column");
    let Name::Column { column: eph_col, .. } = eph.0 else { unreachable!() };
    assert_eq!(eph_col.len(), 13); // '_' + 12 hex chars

    // Multi-column unpack `(text, lang) $= transcribe(videos.audio)` -> unstored parent + stored projections
    let text_node = &lowered.graph.nodes[&Name::Column { table: vid.into(), column: "text".into() }];
    let Node::Column { params, store: Store::Stored, .. } = text_node else { panic!("text stored col") };
    let Param::Column { column: parent_col, .. } = &params["value"] else { panic!("field projection") };
    assert!(parent_col.starts_with('_'));
    assert!(matches!(params.get("field"), Some(Param::Constant { .. })));
    assert!(matches!(
        lowered.graph.nodes.get(&Name::Column { table: vid.into(), column: parent_col.clone() }),
        Some(Node::Column { store: Store::Unstored, .. })
    ));

    // SQL `videos@"v1-baseline"` rewritten to `"demo.main.videos@v1-baseline"`
    let Node::View { sql, .. } = &lowered.graph.nodes[&Name::View("demo.main.diff_view".into())] else {
        panic!("diff_view")
    };
    assert!(sql.contains("\"demo.main.videos@v1-baseline\""), "sql was: {sql}");

    // WorkerDef
    assert_eq!(lowered.workers.len(), 1);
    assert_eq!(lowered.workers[0].name, "gpu_pool");
    assert_eq!(lowered.workers[0].gpu, 1.0);
    assert_eq!(lowered.workers[0].memory, "24GB");
    assert_eq!(lowered.workers[0].count, 2);

    // RunSpec: Target::Writer for multi-writer branch + RunOptions.tag/limit/follow
    let run = &lowered.runs["branch_a"];
    assert!(run.targets.contains(&Target::Writer { table: vid.into(), source: "demo.main.raw_a".into() }));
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
        &[(vid.into(), eph_col.clone(), dl_rk)],
    );
    let eph_entry = warm.entries.iter().find(|e| e.node == format!("{vid}.{eph_col}")).unwrap();
    assert_eq!(eph_entry.status, PlanStatus::Cached);

    let stale = plan_diff(&lowered, None, &[("download".into(), Key([9u8; 16]))], &[]);
    let stale_entry = stale.entries.iter().find(|e| e.node == format!("{vid}.{eph_col}")).unwrap();
    assert_eq!(stale_entry.status, PlanStatus::StaleOp);
}

#[test]
fn check_and_lower_real_p1_small_order_proto_lane() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().parent().unwrap();
    let lane_path = root.join("examples/pipelines/round1/p1_small_order_proto.trun");
    let resolved = load_project(&lane_path).unwrap();
    let (report, diags) = check_partial(&resolved, true);
    let non_trun: Vec<_> = diags.iter().filter(|d| !d.message.contains("only allowed in .trun")).collect();
    assert!(non_trun.is_empty(), "strict check failed: {non_trun:?}");
    let lowered = lower(&resolved, &report);

    let ord = "p1_small_order_proto.p1_small_order_proto.orders";
    assert_eq!(lowered.tables.len(), 1);
    assert_eq!(lowered.tables[0].name, ord);
    assert!(lowered.tables[0].options.create_only);
    assert!(lowered.graph.nodes.contains_key(&Name::Column { table: ord.into(), column: "norm".into() }));
    assert!(lowered.graph.nodes.contains_key(&Name::Column { table: ord.into(), column: "risk".into() }));
    assert!(lowered.graph.nodes.contains_key(&Name::Column { table: ord.into(), column: "diag".into() }));
    assert!(lowered.graph.nodes.contains_key(&Name::Value("summary".into())));
    assert!(lowered.runs.contains_key("cold_run"));
    assert!(lowered.runs.contains_key("single_use_diag"));

    // Verify `tune normalize_order(batch = Batch(max_items = 64))` was applied
    let Node::Column { op, .. } =
        &lowered.graph.nodes[&Name::Column { table: ord.into(), column: "norm".into() }]
    else {
        panic!("norm column")
    };
    assert_eq!(op.exec.batch.as_ref().unwrap().max_items, 64);

    // Verify plan_diff scoped to `single_use_diag`
    let diag_plan = plan_diff(&lowered, Some("single_use_diag"), &[], &[]);
    assert!(diag_plan.entries.iter().any(|e| e.node == format!("{ord}.diag")));
    assert!(diag_plan.entries.iter().any(|e| e.node == format!("{ord}.risk")));
    assert!(!diag_plan.entries.iter().any(|e| e.node == "summary"));
}

#[test]
fn lower_round2_round3_fixes_abs_entry_hex_const_whole_row_and_over() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().parent().unwrap();

    // 1. pipeline2_earth_obs: abs .py entry, 1->N over=Some("parcels"), whole-row Param::Map, by="region"
    let p2 = root.join("examples/pipelines/round2/pipeline2_earth_obs.tlane");
    let res2 = load_project(&p2).unwrap();
    let (rep2, d2) = check_partial(&res2, false);
    assert!(d2.iter().all(|d| d.message.contains("only allowed in .trun")), "{d2:?}");
    let low2 = lower(&res2, &rep2);

    let parcels = "pipeline2_earth_obs.pipeline2_earth_obs.parcels";
    let Node::Column { op, .. } =
        &low2.graph.nodes[&Name::Column { table: parcels.into(), column: "header".into() }]
    else {
        panic!("parcels.header");
    };
    assert!(op.entry.starts_with('/') && op.entry.contains("pipeline2_earth_obs.py:"), "entry={}", op.entry);

    let alerts_rows = low2
        .graph
        .nodes
        .values()
        .find_map(|n| match n {
            Node::Rows { op, over, .. } if op.name == "generate_crop_alerts" => Some(over.clone()),
            _ => None,
        })
        .expect("generate_crop_alerts Rows node");
    assert_eq!(alerts_rows.as_deref(), Some(parcels));

    let digest_rows = low2
        .graph
        .nodes
        .values()
        .find_map(|n| match n {
            Node::Rows { op, over, by, .. } if op.name == "build_region_digest" => {
                Some((over.clone(), by.clone()))
            }
            _ => None,
        })
        .expect("build_region_digest Rows node");
    assert_eq!(digest_rows, (None, Some("region".into())));

    let Node::Column { params: urg_p, .. } =
        &low2.graph.nodes[&Name::Column { table: "pipeline2_earth_obs.pipeline2_earth_obs.alerts".into(), column: "urgency".into() }]
    else {
        panic!("alerts.urgency");
    };
    let Param::Map(row_map) = urg_p.values().next().unwrap() else {
        panic!("expected Param::Map for whole-row arg, got {urg_p:?}");
    };
    assert!(
        row_map.contains_key("severity")
            && !row_map.contains_key("urgency")
            && !row_map.contains_key("payload")
    );

    // 2. pipeline2_checkpoint_blobs_gc: const let bindings lowered to hex Arrow IPC Param::Constant
    let p_ckpt = root.join("examples/pipelines/round3/pipeline2_checkpoint_blobs_gc.tlane");
    let res_c = load_project(&p_ckpt).unwrap();
    let (rep_c, dc) = check_partial(&res_c, false);
    assert!(dc.iter().all(|d| d.message.contains("only allowed in .trun")), "{dc:?}");
    let low_c = lower(&res_c, &rep_c);
    let Node::Column { params: ver_p, .. } =
        &low_c.graph.nodes[&Name::Column { table: "pipeline2_checkpoint_blobs_gc.pipeline2_checkpoint_blobs_gc.ckpts".into(), column: "verified".into() }]
    else {
        panic!("ckpts.verified");
    };
    let Some(Param::Constant { value: hex_val, .. }) = ver_p.get("log_path") else {
        panic!("expected Param::Constant for log_path, got {ver_p:?}");
    };
    assert!(!hex_val.is_empty() && hex_val.len() % 2 == 0 && hex_val.chars().all(|c| c.is_ascii_hexdigit()));
    let bytes: Vec<u8> =
        (0..hex_val.len()).step_by(2).map(|i| u8::from_str_radix(&hex_val[i..i + 2], 16).unwrap()).collect();
    let mut rdr = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    let batch = rdr.next().unwrap().unwrap();
    assert_eq!((batch.num_rows(), batch.num_columns()), (1, 1));

    // 3. pipeline1_active_learning_loop: Rows("evals") has over == None (not Some("log_path"))
    let p_rl = root.join("examples/pipelines/round3/pipeline1_active_learning_loop.tlane");
    let res_rl = load_project(&p_rl).unwrap();
    let (rep_rl, drl) = check_partial(&res_rl, false);
    assert!(drl.iter().all(|d| d.message.contains("only allowed in .trun")), "{drl:?}");
    let low_rl = lower(&res_rl, &rep_rl);
    let Node::Rows { over, .. } = &low_rl.graph.nodes[&Name::Rows("pipeline1_active_learning_loop.pipeline1_active_learning_loop.evals".into())] else {
        panic!("Rows(evals)");
    };
    assert_eq!(over, &None);
}

#[test]
fn typed_split_emits_fg_type_filter_view_and_writer() {
    let tmp = tempdir().unwrap();
    let py = tmp.path().join("ops.py");
    std::fs::write(
        &py,
        r#"
from dataclasses import dataclass
from typing import Iterator

@dataclass
class Metric:
    step: int
    loss: float

@dataclass
class Alert:
    code: str
    score: float

def run_stream(xs) -> Iterator[Metric | Alert]:
    yield Metric(1, 0.5)
"#,
    )
    .unwrap();
    let lane = tmp.path().join("pipe.tlane");
    std::fs::write(
        &lane,
        r#"
from python("./ops.py") import (Metric, Alert, run_stream)
let src $= { id: str }
let raw $= run_stream(stream(src))
let metrics $= { from raw[Metric] }
let alerts $= raw[Alert]
let merged $= [...raw[Metric], ...raw[Alert]]
"#,
    )
    .unwrap();
    let res = load_project(&lane).unwrap();
    let rep = check(&res, false).unwrap();
    let low = lower(&res, &rep);

    let filter_sqls = |tbl: &str| -> Vec<String> {
        low.graph
            .nodes
            .keys()
            .filter_map(|n| match n {
                Name::Writer { table, source } if table == tbl => {
                    match low.graph.nodes.get(&Name::View(source.clone())) {
                        Some(Node::View { sql, .. }) => Some(sql.clone()),
                        _ => None,
                    }
                }
                _ => None,
            })
            .collect()
    };

    let m_sqls = filter_sqls("pipe.pipe.metrics");
    assert_eq!(m_sqls.len(), 1);
    assert!(m_sqls[0].starts_with("SELECT _id, \"step\", \"loss\" FROM \"pipe.pipe.raw\" WHERE __fg_type = 'Metric'"));
    assert!(m_sqls[0].contains("__fg_type LIKE '%:Metric'"));

    let a_sqls = filter_sqls("pipe.pipe.alerts");
    assert_eq!(a_sqls.len(), 1);
    assert!(a_sqls[0].starts_with("SELECT _id, \"code\", \"score\" FROM \"pipe.pipe.raw\" WHERE __fg_type = 'Alert'"));

    let merged_sqls = filter_sqls("pipe.pipe.merged");
    assert_eq!(merged_sqls.len(), 2);
    assert!(merged_sqls.iter().any(|s| s.contains("__fg_type = 'Metric'")));
    assert!(merged_sqls.iter().any(|s| s.contains("__fg_type = 'Alert'")));
}

#[test]
fn plan_diff_matches_stored_op_key_and_tables_and_resolves_relative_store() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def inc(x: int) -> int:\n    return x + 1\n").unwrap();
    let tlane = dir.path().join("pipe.tlane");
    std::fs::write(
        &tlane,
        r#"
from python("./ops.py") import inc
let items $= {
  id: str
  x: int
  y $= inc(items.x)
}
let view_items $= sql`SELECT * FROM ${items}`
let copy $= { from items }
"#,
    )
    .unwrap();
    let trun = dir.path().join("dev.trun");
    std::fs::write(
        &trun,
        r#"
import ./pipe.tlane
project("demo", store = "./.fg_store")
"#,
    )
    .unwrap();
    let res = load_project(&trun).unwrap();
    let rep = check(&res, false).unwrap();
    let low = lower(&res, &rep);

    // Bug 2: relative store resolves against dev.trun's parent directory, not CWD.
    let expected = std::fs::canonicalize(dir.path()).unwrap().join(".fg_store");
    assert_eq!(low.default_store.as_deref(), Some(expected.to_string_lossy().as_ref()));

    // Bug 1: fg.recipes stores op.op_key (not recipe_key), and fg.tables marks views/writers cached.
    let Node::Column { op, .. } =
        &low.graph.nodes[&Name::Column { table: "demo.pipe.items".into(), column: "y".into() }]
    else {
        panic!("expected items.y");
    };
    let warm = plan_diff(
        &low,
        None,
        &[],
        &[
            ("demo.pipe.items".into(), "y".into(), op.op_key),
            ("demo.pipe.view_items".into(), String::new(), Key::default()),
            ("demo.pipe.copy".into(), String::new(), Key::default()),
        ],
    );
    assert_eq!(warm.stale, 0, "matching op_key must not report stale(recipe): {:?}", warm.entries);
    assert_eq!(warm.new_nodes, 0, "materialized view and writer must be cached: {:?}", warm.entries);
    assert_eq!(warm.cached, warm.entries.len());

    let stale = plan_diff(&low, None, &[], &[("demo.pipe.items".into(), "y".into(), Key([7u8; 16]))]);
    let y = stale.entries.iter().find(|e| e.node == "demo.pipe.items.y").unwrap();
    assert_eq!(y.status, PlanStatus::StaleRecipe);
}
