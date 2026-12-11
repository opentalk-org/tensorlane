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
type Metric { latency: float, step: int }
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

let videos $~= {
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
    vram = 16GB,
    cpu = 4,
    ram = 24GB,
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
    let lane_path = root.join("examples/pipelines/finance/p1_small_order_proto.trun");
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
    let p2 = root.join("examples/pipelines/geospatial_robotics/pipeline2_earth_obs.tlane");
    let res2 = load_project(&p2).unwrap();
    let (rep2, d2) = check_partial(&res2, false);
    assert!(
        d2.iter()
            .all(|d| d.message.contains("only allowed in .trun")
                || d.message.contains("cannot pass whole table")),
        "{d2:?}"
    );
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

    let Node::Column { params: urg_p, .. } = &low2.graph.nodes[&Name::Column {
        table: "pipeline2_earth_obs.pipeline2_earth_obs.alerts".into(),
        column: "urgency".into(),
    }] else {
        panic!("alerts.urgency");
    };
    assert!(
        urg_p.contains_key("severity") && !urg_p.contains_key("urgency") && !urg_p.contains_key("payload"),
        "expected minimal-input params for alerts.urgency, got {urg_p:?}"
    );

    // 2. pipeline2_checkpoint_blobs_gc: const let bindings lowered to hex Arrow IPC Param::Constant
    let p_ckpt = root.join("examples/pipelines/ml/pipeline2_checkpoint_blobs_gc.tlane");
    let res_c = load_project(&p_ckpt).unwrap();
    let (rep_c, dc) = check_partial(&res_c, false);
    assert!(dc.iter().all(|d| d.message.contains("only allowed in .trun")), "{dc:?}");
    let low_c = lower(&res_c, &rep_c);
    let Node::Column { params: ver_p, .. } = &low_c.graph.nodes[&Name::Column {
        table: "pipeline2_checkpoint_blobs_gc.pipeline2_checkpoint_blobs_gc.ckpts".into(),
        column: "verified".into(),
    }] else {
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
    let p_rl = root.join("examples/pipelines/ml/pipeline1_active_learning_loop.tlane");
    let res_rl = load_project(&p_rl).unwrap();
    let (rep_rl, drl) = check_partial(&res_rl, false);
    assert!(drl.iter().all(|d| d.message.contains("only allowed in .trun")), "{drl:?}");
    let low_rl = lower(&res_rl, &rep_rl);
    let Node::Rows { over, .. } = &low_rl.graph.nodes
        [&Name::Rows("pipeline1_active_learning_loop.pipeline1_active_learning_loop.evals".into())]
    else {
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
type Metric { step: int, loss: float }
type Alert { code: str, score: float }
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
    assert!(
        m_sqls[0]
            .starts_with("SELECT _id, \"step\", \"loss\" FROM \"pipe.pipe.raw\" WHERE __fg_type = 'Metric'")
    );
    assert!(m_sqls[0].contains("__fg_type LIKE '%:Metric'"));

    let a_sqls = filter_sqls("pipe.pipe.alerts");
    assert_eq!(a_sqls.len(), 1);
    assert!(
        a_sqls[0]
            .starts_with("SELECT _id, \"code\", \"score\" FROM \"pipe.pipe.raw\" WHERE __fg_type = 'Alert'")
    );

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

#[test]
fn sql_view_key_is_ast_canonical() {
    use crate::plan::sql_view_key;

    let a = "SELECT id, score FROM items WHERE score > 0.5";
    let b = "
        -- leading comment
        select
            id,   /* inline comment */
            score
        from items
        where score > 0.5 -- trailing comment
    ";
    let c = "SELECT id, score FROM items WHERE score > 0.8";

    assert_eq!(sql_view_key(a, "{}"), sql_view_key(b, ""));
    assert_ne!(sql_view_key(a, "{}"), sql_view_key(c, "{}"));

    // Unexpanded template falls back to whitespace-collapsed canonicalization.
    let tpl1 = "SELECT * FROM ${items}   WHERE   x = 1";
    let tpl2 = "SELECT *\nFROM ${items}\nWHERE x = 1";
    assert_eq!(sql_view_key(tpl1, "{}"), sql_view_key(tpl2, "{}"));
}

#[test]
fn pyast_inheritance_yield_accuracy_and_type_aliases() {
    let src = r#"
from typing import Iterator, TypeAlias, TypedDict

SCALE = 2.0
TAG = "v1"
type UserId = str
Scores = dict[UserId, float]
MaybeScores: TypeAlias = Scores | None
type CycleNode = list[CycleNode]

class BaseActor:
    def __init__(self, model: str):
        self.model = model

    def __call__(self, text: UserId) -> Scores:
        return {text: 1.0}

class ChildActor(BaseActor):
    def __init__(self, model: str, scale: float = 1.0):
        super().__init__(model)

class OverrideActor(BaseActor):
    def __call__(self, text: str) -> int:
        return len(text)

@dataclass
class BaseRec:
    id: UserId
    score: float

@dataclass
class ChildRec(BaseRec):
    label: str

class BaseTD(TypedDict):
    id: str

class ChildTD(BaseTD):
    name: str

@trace
def dec_gen(text: str) -> Iterator[str]:
    yield from text.split()

class StreamActor:
    @trace
    def __call__(self, text: str) -> Iterator[str]:
        yield text

def gen_triple(x: str) -> Iterator[str]:
    yield """hello
world"""

def not_a_gen_single_doc(x: int) -> int:
    """Does not "yield" anything."""
    # yield 1
    s = "yield from x"
    t = 'yield'
    return x  # yield

def not_a_gen_multi_doc(x: int) -> int:
    """
    Mentions yield
    and yield from in docstring.
    """
    '''Also yield in single-triple docstring.'''
    return x

def aliased_fn(uid: UserId, prev: MaybeScores, node: CycleNode) -> list[Scores]:
    return []
"#;
    let m = parse_python(src);

    // 1. Inherited __call__ and record fields
    let PySymbol::Class(child) = &m.symbols["ChildActor"] else { panic!("ChildActor") };
    assert_eq!(child.init.as_ref().unwrap().params.len(), 2);
    let inherited_call = child.call.as_ref().expect("ChildActor must inherit __call__");
    assert_eq!(inherited_call.params[0].annotation.as_deref(), Some("str"));
    assert_eq!(inherited_call.return_type.as_deref(), Some("dict[str, float]"));

    let PySymbol::Class(over) = &m.symbols["OverrideActor"] else { panic!("OverrideActor") };
    assert_eq!(over.call.as_ref().unwrap().return_type.as_deref(), Some("int"));

    let PySymbol::Class(crec) = &m.symbols["ChildRec"] else { panic!("ChildRec") };
    assert_eq!(crec.kind, PyRecordKind::Dataclass);
    let crec_fields: Vec<(&str, &str)> =
        crec.fields.iter().map(|f| (f.name.as_str(), f.annotation.as_str())).collect();
    assert_eq!(crec_fields, vec![("id", "str"), ("score", "float"), ("label", "str")]);

    let PySymbol::Class(ctd) = &m.symbols["ChildTD"] else { panic!("ChildTD") };
    assert_eq!(ctd.kind, PyRecordKind::TypedDict);
    let ctd_names: Vec<&str> = ctd.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(ctd_names, vec!["id", "name"]);

    // 2. has_yield accuracy
    assert!(m.symbols["dec_gen"].is_generator());
    assert!(m.symbols["StreamActor"].is_generator());
    assert!(m.symbols["gen_triple"].is_generator());
    assert!(!m.symbols["not_a_gen_single_doc"].is_generator());
    assert!(!m.symbols["not_a_gen_multi_doc"].is_generator());

    // 3. Type aliases substituted in params & return types
    let PySymbol::Func(afn) = &m.symbols["aliased_fn"] else { panic!("aliased_fn") };
    assert_eq!(afn.params[0].annotation.as_deref(), Some("str"));
    assert_eq!(afn.params[1].annotation.as_deref(), Some("dict[str, float] | None"));
    assert_eq!(afn.params[2].annotation.as_deref(), Some("list[CycleNode]"));
    assert_eq!(afn.return_type.as_deref(), Some("list[dict[str, float]]"));
}

#[test]
fn fallback_stores_and_snapshot_spec_parsing() {
    use crate::deploy::parse_fallback_spec;

    assert_eq!(parse_fallback_spec("s3://org-prod@2026-12-05"), ("s3://org-prod", Some("2026-12-05")));
    assert_eq!(parse_fallback_spec("s3://org-prod/sub@v2"), ("s3://org-prod/sub", Some("v2")));
    assert_eq!(parse_fallback_spec("s3://org-prod"), ("s3://org-prod", None));
    assert_eq!(parse_fallback_spec("s3://user@host/bucket"), ("s3://user@host/bucket", None));

    let dir = tempdir().unwrap();
    let lane = dir.path().join("pipe.tlane");
    let trun = dir.path().join("pipe.trun");
    std::fs::write(&lane, "let items $= [{ id = \"1\", x = 10 }]\n").unwrap();
    std::fs::write(
        &trun,
        r#"
import ./pipe.tlane
project("demo", store = "./dev_store", fallback = ["s3://org-prod@2026-12-05", "./local_fb@snap1"])
storage items(fallback = ["s3://extra-fb@v3", "s3://org-prod@2026-12-05"])
"#,
    )
    .unwrap();

    let resolved = load_project(&trun).unwrap();
    let report = check(&resolved, false).unwrap();
    let lowered = lower(&resolved, &report);

    let expected_local =
        format!("{}@snap1", std::fs::canonicalize(dir.path()).unwrap().join("local_fb").display());
    assert_eq!(
        lowered.fallback_stores,
        vec!["s3://org-prod@2026-12-05".to_string(), expected_local, "s3://extra-fb@v3".to_string(),]
    );
}

#[test]
fn let_alias_chain_is_zero_cost_compile_time_alias() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        r#"
def fn1(x: str) -> str:
    return x + "!"

def fn2(y: str) -> str:
    return y + "?"
"#,
    )
    .unwrap();
    let lane = dir.path().join("alias.tlane");
    std::fs::write(
        &lane,
        r#"
from python("./ops.py") import fn1, fn2
let a = fn1("xd")
let b = a
let c = b
let d $= fn2(c)
"#,
    )
    .unwrap();
    let resolved = load_project(&lane).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower(&resolved, &report);

    // Only `a` and `d` exist in the lowered graph; `b` and `c` emit zero nodes.
    assert_eq!(
        lowered.graph.nodes.len(),
        2,
        "expected only a and d, got {:?}",
        lowered.graph.nodes.keys().collect::<Vec<_>>()
    );
    let a_name = lowered
        .graph
        .nodes
        .iter()
        .find_map(|(n, node)| match (n, node) {
            (Name::Value(v), Node::Value { op, .. }) if op.name == "fn1" => Some(v.clone()),
            _ => None,
        })
        .expect("node a");
    let d_node = lowered.graph.nodes.get(&Name::Value("d".into())).expect("node d");
    let Node::Value { params, .. } = d_node else { panic!("expected Value node for d") };
    assert_eq!(params.get("y"), Some(&Param::Value { value: a_name, fields: vec![] }));
}

#[test]
fn cached_tier_persists_cells_without_becoming_top_level_target() {
    let dir = tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def f(x: str) -> str:\n    return x\n").unwrap();
    let lane = dir.path().join("tiers.tlane");
    std::fs::write(
        &lane,
        r#"
from python("./ops.py") import f
let t $= {
    id: str
    eph = f(t.id)
    cached ~= f(t.id)
    stored $= f(t.id)
}
"#,
    )
    .unwrap();
    let resolved = load_project(&lane).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower(&resolved, &report);
    let tbl = lowered.table_names["t"].clone();

    let eph_col =
        lowered.graph.nodes.values().find(|n| matches!(n, Node::Column { store: Store::Unstored, .. }));
    assert!(eph_col.is_some(), "= column must be Store::Unstored");

    let cached = lowered
        .graph
        .nodes
        .get(&Name::Column { table: tbl.clone(), column: "cached".into() })
        .expect("cached column");
    assert!(
        matches!(cached, Node::Column { store: Store::Stored, .. }),
        "~= must persist cells (Store::Stored)"
    );
    assert!(
        !lowered.graph.targets.contains(&Target::Column { table: tbl.clone(), column: "cached".into() }),
        "~= must NOT be a top-level target"
    );

    let stored = lowered
        .graph
        .nodes
        .get(&Name::Column { table: tbl.clone(), column: "stored".into() })
        .expect("stored column");
    assert!(matches!(stored, Node::Column { store: Store::Stored, .. }));
    assert!(lowered.graph.targets.contains(&Target::Column { table: tbl, column: "stored".into() }));
}

#[test]
fn version_at_lowering_and_derived_table_options() {
    let tmp = tempdir().unwrap();
    let lane = tmp.path().join("pipe.tlane");
    std::fs::write(
        &lane,
        r#"
let raw $= { id: str, text: str }
let pinned $~= {
  from raw@"v1"
}
"#,
    )
    .unwrap();
    let trun = tmp.path().join("run.trun");
    std::fs::write(
        &trun,
        r#"
import ./pipe
storage pinned(store = "s3://bucket/pinned")
"#,
    )
    .unwrap();
    let resolved = load_project(&trun).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower(&resolved, &report);

    let raw_g = &lowered.table_names["raw"];
    let pinned_g = &lowered.table_names["pinned"];
    let expected_writer = Name::Writer { table: pinned_g.clone(), source: format!("{raw_g}@v1") };
    assert!(
        lowered.graph.nodes.contains_key(&expected_writer),
        "expected VersionAt writer {expected_writer:?}, got {:?}",
        lowered.graph.nodes.keys().collect::<Vec<_>>()
    );
    let opts = lowered.table_options.get(pinned_g).expect("derived table_options must be populated");
    assert_eq!(opts.disk_cache, Some(true));
    assert_eq!(opts.store.as_deref(), Some("s3://bucket/pinned"));
    assert!(!opts.create_only);
    assert!(lowered.table_options.get(raw_g).is_some_and(|o| o.create_only));
}

#[test]
fn unused_tlane_imports_ephemeral_lets_and_cross_file_row_tracking() {
    let tmp = tempdir().unwrap();
    std::fs::write(
        tmp.path().join("helpers.py"),
        r#"
def read_two(r) -> str:
    return f"{r.a}:{r.b}"
"#,
    )
    .unwrap();
    std::fs::write(
        tmp.path().join("ops.py"),
        r#"
from helpers import read_two

def use_row(row) -> str:
    return read_two(row)

def unused_helper(x: str) -> str:
    return x
"#,
    )
    .unwrap();
    let lane = tmp.path().join("pipe.tlane");
    std::fs::write(
        &lane,
        r#"
from python("./ops.py") import use_row, unused_helper

let unused_tmp = 42
let _ok_tmp = 1
let wide $= {
  id: str, a: str, b: str, c: str, d: str, e: str, f: str, g: str, h: str
  out $= use_row(wide)
}
"#,
    )
    .unwrap();
    let resolved = load_project(&lane).unwrap();
    let (report, diags) = check_partial(&resolved, false);
    assert!(
        diags.iter().any(|d| d.message.contains("cannot pass whole table 'wide' to 'use_row'")),
        "expected hard whole-table rejection, got {diags:?}"
    );
    let msgs: Vec<&str> = report.warnings.iter().map(|w| w.message.as_str()).collect();
    assert!(msgs.iter().any(|m| m.contains("unused python import 'unused_helper'")), "warnings: {msgs:?}");
    assert!(msgs.iter().any(|m| m.contains("unused ephemeral binding 'unused_tmp'")), "warnings: {msgs:?}");
    assert!(!msgs.iter().any(|m| m.contains("_ok_tmp")), "warnings: {msgs:?}");

    // Ephemeral binding in an imported file or referenced inside an uncalled `fn` body must NOT warn.
    let base_file = tmp.path().join("base.tlane");
    std::fs::write(&base_file, "let shared_req = 123\nlet other_imported = 456\n").unwrap();
    let lib_file = tmp.path().join("lib_fns.tlane");
    std::fs::write(
        &lib_file,
        "import ./base.tlane\nlet local_for_fn = 789\nfn helper(x) {\n  let out = sql`SELECT * FROM ${shared_req} WHERE a = ${local_for_fn}`\n  return out\n}\n",
    )
    .unwrap();
    let lib_rep = check(&load_project(&lib_file).unwrap(), true).expect("library fn file must check");
    assert!(
        lib_rep.warnings.is_empty(),
        "imported or fn-referenced ephemeral bindings must not warn, got {:?}",
        lib_rep.warnings
    );
    // Checking the imported library module directly (like VS Code LSP opening `base.tlane`)
    // must also NOT warn on its exported top-level bindings.
    let base_rep = check(&load_project(&base_file).unwrap(), true).expect("imported base file must check");
    assert!(
        base_rep.warnings.is_empty(),
        "imported library module opened directly must not warn, got {:?}",
        base_rep.warnings
    );
}

#[test]
fn storage_disk_and_cache_overrides() {
    let tmp = tempdir().unwrap();
    std::fs::write(tmp.path().join("ops.py"), "def f(x: str) -> str:\n    return x\n").unwrap();
    let lane = tmp.path().join("pipe.tlane");
    std::fs::write(
        &lane,
        r#"
from python("./ops.py") import f
let t $= {
    id: str
    c $= f(t.id)
    e = f(t.id)
}
"#,
    )
    .unwrap();
    let trun = tmp.path().join("run.trun");
    std::fs::write(
        &trun,
        r#"
import ./pipe
storage t(disk = true)
storage t.c(cache = false)
storage t.e(cache = true)
"#,
    )
    .unwrap();
    let resolved = load_project(&trun).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower(&resolved, &report);

    let tbl = &lowered.table_names["t"];
    assert_eq!(lowered.table_options[tbl].disk_cache, Some(true));

    let c_node =
        lowered.graph.nodes.get(&Name::Column { table: tbl.clone(), column: "c".into() }).expect("c column");
    assert!(
        matches!(c_node, Node::Column { store: Store::Unstored, .. }),
        "storage t.c(cache = false) must override $= to Store::Unstored"
    );
    assert!(
        !lowered.graph.targets.contains(&Target::Column { table: tbl.clone(), column: "c".into() }),
        "storage t.c(cache = false) must omit Target::Column"
    );

    let e_node = lowered
        .graph
        .nodes
        .iter()
        .find_map(|(k, v)| match (k, v) {
            (Name::Column { table, column }, n @ Node::Column { .. }) if table == tbl && column != "c" => {
                Some(n)
            }
            _ => None,
        })
        .expect("e column");
    assert!(
        matches!(e_node, Node::Column { store: Store::Stored, .. }),
        "storage t.e(cache = true) must override = to Store::Stored"
    );
}

#[test]
fn worker_rejects_removed_env_gpu_and_memory_args() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def f(x: int) -> int:\n    return x\n").unwrap();
    let trun = dir.path().join("p.trun");
    std::fs::write(
        &trun,
        "from python(\"./ops.py\") import f\n\
         let t = {\n  x: int\n  y $= f(t.x)\n}\n\
         worker bad(ops = [f], env = \"./old\", gpu = 1, memory = 4GB)\n\
         run r(t)\n",
    )
    .unwrap();
    let resolved = load_project(&trun).unwrap();
    let (_, diags) = check_partial(&resolved, true);
    let msgs: Vec<&str> = diags.iter().map(|d| d.message.as_str()).collect();
    assert!(msgs.iter().any(|m| m.contains("'env =' is removed")), "expected env error, got {msgs:?}");
    assert!(msgs.iter().any(|m| m.contains("vram = <size>")), "expected gpu error, got {msgs:?}");
    assert!(msgs.iter().any(|m| m.contains("ram = <size>")), "expected memory error, got {msgs:?}");
}

#[test]
fn transitive_cross_root_one_to_one_rejected_and_same_root_allowed() {
    let dir = tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def combine(a: str, b: str) -> str:\n    return a + b\n")
        .unwrap();

    let bad = dir.path().join("bad.tlane");
    std::fs::write(
        &bad,
        r#"
from python("./ops.py") import combine
let a $= { id: str, x: str }
let b $= { id: str, y: str }
let va $= sql`SELECT _id, x FROM ${a}`
let vb $= sql`SELECT _id, y FROM ${b}`
let derived $= {
    from va
    z $= combine(derived.x, vb.y)
}
"#,
    )
    .unwrap();
    let errs = check(&load_project(&bad).unwrap(), true).unwrap_err();
    assert!(
        errs.iter().any(|d| d.message.contains("share one root group lineage")),
        "expected cross-root 1->1 rejection, got {errs:?}"
    );

    let ok = dir.path().join("ok.tlane");
    std::fs::write(
        &ok,
        r#"
from python("./ops.py") import combine
let a $= { id: str, x: str }
let va $= sql`SELECT _id, x FROM ${a}`
let derived $= {
    from va
    z $= combine(derived.x, a.x)
}
"#,
    )
    .unwrap();
    check(&load_project(&ok).unwrap(), true).unwrap_or_else(|e| panic!("same-root check failed: {e:?}"));
}

#[test]
fn tune_cache_mode_accepts_value_and_group_and_rejects_invalid() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        "def f(x: str) -> str:\n    return x\ndef g(x: str) -> str:\n    return x\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pipe.tlane"),
        "from python(\"./ops.py\") import f, g\nlet t $= {\n  x: str\n  a $= f(t.x)\n  b $= g(t.a)\n}\n",
    )
    .unwrap();

    let ok_trun = dir.path().join("ok.trun");
    std::fs::write(
        &ok_trun,
        "import ./pipe.tlane\ntune f(cache = \"value\")\ntune g(cache = \"group\")\nrun r(t)\n",
    )
    .unwrap();
    let res = load_project(&ok_trun).unwrap();
    let rep = check(&res, true).unwrap_or_else(|e| panic!("valid tune cache failed: {e:?}"));
    let low = lower(&res, &rep);
    assert_eq!(low.op_cache_modes.get("f"), Some(&fg_model::edge::CacheMode::Value));
    assert_eq!(low.op_cache_modes.get("g"), Some(&fg_model::edge::CacheMode::Group));

    let bad_trun = dir.path().join("bad.trun");
    std::fs::write(&bad_trun, "import ./pipe.tlane\ntune f(cache = \"bad\")\nrun r(t)\n").unwrap();
    let errs = check(&load_project(&bad_trun).unwrap(), true).unwrap_err();
    assert!(
        errs.iter().any(|d| d.message.contains("invalid tune cache mode 'bad'")),
        "expected invalid cache mode error, got {errs:?}"
    );
}

#[test]
fn nested_field_cross_root_and_group_by_lineage_break_rejected() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        "def combine(x: float, y: float) -> float:\n    return x + y\n",
    )
    .unwrap();

    // 1. Nested field `a.score.x` vs `b.y` must be caught as cross-root
    let nested = dir.path().join("nested.tlane");
    std::fs::write(
        &nested,
        r#"
from python("./ops.py") import combine
type Score { x: float, y: float }
let a $= { id: str, score: Score }
let b $= { id: str, y: float }
let derived $= {
    from b
    z $= combine(a.score.x, derived.y)
}
"#,
    )
    .unwrap();
    let errs = check(&load_project(&nested).unwrap(), true).unwrap_err();
    assert!(
        errs.iter().any(|d| d.message.contains("share one root group lineage")),
        "expected nested field cross-root rejection, got {errs:?}"
    );

    // 2. SQL view with GROUP BY breaks root lineage (cannot 1->1 combine with source root `a`)
    let grouped = dir.path().join("grouped.tlane");
    std::fs::write(
        &grouped,
        r#"
from python("./ops.py") import combine
let a $= { id: str, grp: str, v: float }
let agg $= sql`SELECT grp, AVG(v) AS avg_v FROM ${a} GROUP BY grp`
let derived $= {
    from agg
    z $= combine(derived.avg_v, a.v)
}
"#,
    )
    .unwrap();
    let errs2 = check(&load_project(&grouped).unwrap(), true).unwrap_err();
    assert!(
        errs2.iter().any(|d| d.message.contains("share one root group lineage")),
        "expected GROUP BY lineage break rejection, got {errs2:?}"
    );
}

#[test]
fn with_recursive_cte_rejected_at_check_time() {
    let dir = tempdir().unwrap();
    let rec = dir.path().join("rec.tlane");
    std::fs::write(
        &rec,
        r#"
let a $= { id: str, n: int }
let v $= sql`
    with recursive cnt(x) AS (
        SELECT 1
        UNION ALL
        SELECT x + 1 FROM cnt WHERE x < 5
    )
    SELECT x FROM cnt
`
"#,
    )
    .unwrap();
    let errs = check(&load_project(&rec).unwrap(), false).unwrap_err();
    assert!(
        errs.iter().any(|d| d.message.contains("WITH RECURSIVE")),
        "expected WITH RECURSIVE error, got {errs:?}"
    );
}

#[test]
fn lowered_edge_hashes_deterministic_and_sensitive_to_op_changes() {
    let dir = tempdir().unwrap();
    let py = dir.path().join("ops.py");
    let lane = dir.path().join("pipe.tlane");
    std::fs::write(
        &py,
        "def inc(x: int) -> int:\n    return x + 1\ndef agg(xs: Iterator[int]) -> int:\n    return 0\n",
    )
    .unwrap();
    std::fs::write(
        &lane,
        "from python(\"./ops.py\") import inc, agg\nlet t $= {\n  x: int\n  y $= inc(t.x)\n}\nlet total $= agg(stream(t))\n",
    )
    .unwrap();

    let lower_once = || {
        let res = load_project(&lane).unwrap();
        let rep = check(&res, false).unwrap();
        lower(&res, &rep)
    };
    let low1 = lower_once();
    let low2 = lower_once();
    let col_key = format!("{}.y", low1.table_names["t"]);
    assert!(low1.edge_hashes.contains_key(&col_key));
    assert_eq!(low1.edge_hashes, low2.edge_hashes);
    assert!(low1.edge_hashes.contains_key("total"));

    std::fs::write(
        &py,
        "def inc(x: int) -> int:\n    return x + 2\ndef agg(xs: Iterator[int]) -> int:\n    return 0\n",
    )
    .unwrap();
    let low3 = lower_once();
    assert_ne!(low1.edge_hashes.get(&col_key), low3.edge_hashes.get(&col_key));
}

#[test]
fn union_adding_new_root_source_preserves_downstream_edge_hash() {
    let dir = tempfile::tempdir().unwrap();
    let py = dir.path().join("ops.py");
    let lane = dir.path().join("p.tlane");
    std::fs::write(&py, "def inc(x: int) -> int:\n    return x + 1\n").unwrap();
    std::fs::write(
        &lane,
        "from python(\"./ops.py\") import inc\n\
         let s1 $= { x: int, z: int }\n\
         let s2 $= { x: int, z: int }\n\
         let combined $= {\n  from [...s1, ...s2]\n  y $= inc(combined.x)\n  w $= inc(combined.z)\n}\n",
    )
    .unwrap();
    let lower_once = || {
        let res = load_project(&lane).unwrap();
        let rep = check(&res, false).unwrap();
        lower(&res, &rep)
    };
    let low2 = lower_once();
    let k2 = low2.edge_hashes[&format!("{}.y", low2.table_names["combined"])];
    let kw2 = low2.edge_hashes[&format!("{}.w", low2.table_names["combined"])];
    assert_ne!(k2, kw2, "distinct root columns in a union must have distinct edge_hashes");

    std::fs::write(
        &lane,
        "from python(\"./ops.py\") import inc\n\
         let s1 $= { x: int, z: int }\n\
         let s2 $= { x: int, z: int }\n\
         let s3 $= { x: int, z: int }\n\
         let combined $= {\n  from [...s1, ...s2, ...s3]\n  y $= inc(combined.x)\n  w $= inc(combined.z)\n}\n",
    )
    .unwrap();
    let low3 = lower_once();
    let k3 = low3.edge_hashes[&format!("{}.y", low3.table_names["combined"])];
    let kw3 = low3.edge_hashes[&format!("{}.w", low3.table_names["combined"])];
    assert_eq!(k2, k3, "adding a 3rd root source to a union must preserve downstream column edge_hash");
    assert_eq!(kw2, kw3);
    assert_ne!(k3, kw3);
}

#[test]
fn keep_with_unconditional_refresh_rejected_by_check() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def inc(x: int) -> int:\n    return x + 1\n").unwrap();
    let lane = dir.path().join("p.tlane");
    std::fs::write(
        &lane,
        "from python(\"./ops.py\") import inc\n\
         let t $= { x: int, y $= inc(t.x) }\n\
         run r(t, keep=[inc], refresh=[inc])\n",
    )
    .unwrap();
    let res = load_project(&lane).unwrap();
    let err = check(&res, false).unwrap_err();
    let msgs: Vec<_> = err.iter().map(|d| d.message.as_str()).collect();
    assert!(
        msgs.iter().any(|m| m.contains("cannot be in both keep and unconditional refresh")),
        "expected keep+refresh contradiction diag, got {msgs:?}"
    );
}
