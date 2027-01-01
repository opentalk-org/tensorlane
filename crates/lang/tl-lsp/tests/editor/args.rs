//! Constant arguments of calls in `tensorlane/graph`.
use super::{at, fixtures};
use serde_json::{Value, json};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const OPS: &str = r#"from ._types import Config
from tensorlane import Tensor, f32
def train_sft(batches: list[int], steps: int = 1, lr: float = 0.1, name: str | None = None) -> float: return lr
def vad_segment(audio: int, speaker: str, min_duration_s: float) -> int: return audio
def label(x: int, token: str) -> str: return token
def total(xs: list[int], scale: float = 1.0) -> int: return sum(xs)
def configured(x: int, config: Config) -> int: return x
def paired(pair: tuple[int, int]) -> int: return pair[0]
def blend(x: int, weights: Tensor[f32, 2, 2]) -> int: return x
def many(x: int, a: int, b: int, c: int, d: int, e: int, f: int, g: int, h: int, i: int, j: int) -> int: return x
class Scorer:
    def __init__(self, weight: float, token: str, sizes: list[int], bias: float = 0.0) -> None: self.weight = weight
    def __call__(self, x: int, power: int = 1) -> float: return x * self.weight
"#;
const HEAD: &str = "from \"ops/calls.py\" import train_sft, vad_segment, label, total, configured, paired, blend, many, Scorer\ntype Config { size: int, name: str }\nlet rows = [{ x: 1, who: \"a\" }, { x: 2, who: \"b\" }]\n";

fn project(body: &str) -> InMemoryVfs {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", format!("{HEAD}{body}"));
    fs.add("ops/calls.py", OPS);
    for (path, text) in tl_lang::generate(&fs).unwrap() {
        fs.add(&path, text);
    }
    fs
}

fn request(fs: &InMemoryVfs, method: &str, params: &Value) -> Value {
    tl_lsp::Editor::default()
        .request(&mut Frontend::new(fixtures::no_sql), fs, "main.tlane", method, params)
        .unwrap()
}

fn graph(body: &str) -> Value {
    request(&project(body), "tensorlane/graph", &at(0, 0))
}

fn call<'a>(nodes: &'a Value, name: &str) -> &'a Value {
    let found = nodes.as_array().unwrap().iter().filter(|n| n["name"] == name).collect::<Vec<_>>();
    let [node] = found[..] else { panic!("one {name}: {nodes}") };
    node
}

/// The `[name, value]` pairs of a field. Absent when there are none.
fn pairs(node: &Value, field: &str) -> Vec<[String; 2]> {
    let Some(args) = node.get(field) else { return vec![] };
    let args = args.as_array().unwrap();
    assert!(!args.is_empty(), "{node}");
    args.iter().map(|a| ["name", "value"].map(|k| a[k].as_str().unwrap().to_owned())).collect()
}

fn args(body: &str, name: &str) -> Vec<[String; 2]> {
    pairs(call(&graph(body)["nodes"], name), "args")
}

#[test]
fn keyword_literals_follow_the_signature_and_leave_tables_out() {
    let graph = graph("let model = train_sft(rows.x, name = \"small\", lr = 0.15, steps = 12 group all)\n");
    let node = call(&graph["nodes"], "train_sft");
    assert_eq!(pairs(node, "args"), [["steps", "12"], ["lr", "0.15"], ["name", "\"small\""]]);
    assert_eq!(node["inputs"][1]["column"], "x", "{node}");
    assert_eq!(node["keys"], json!([]));
    assert!(node.get("constructor").is_none());
    assert_eq!(
        args("let model = train_sft(rows.x, name = none group all)\n", "train_sft"),
        [["name", "null"]]
    );
}

#[test]
fn a_call_without_constants_has_no_args() {
    let graph = graph("let sum = total(rows.x group all)\n");
    let node = call(&graph["nodes"], "total");
    assert!(node.get("args").is_none() && node.get("constructor").is_none(), "{node}");
}

#[test]
fn a_scalar_passed_through_a_fn_has_its_parameter_and_value() {
    let passed = "fn segment(src, min_duration) {\n  return vad_segment(src.x, src.who, min_duration)\n}\nlet out = segment(rows, 0.4)\n";
    let local = "fn segment(src) {\n  let min_duration = 0.4\n  return vad_segment(src.x, src.who, min_duration)\n}\nlet out = segment(rows)\n";
    for body in [passed, local] {
        assert_eq!(args(body, "vad_segment"), [["min_duration_s", "0.4"]], "{body}");
    }
    let text = "fn tag(src, token) { return label(src.x, token) }\nlet out = tag(rows, \"hi\")\n";
    assert_eq!(args(text, "label"), [["token", "\"hi\""]]);
}

#[test]
fn a_named_scalar_stays_an_input() {
    let graph = graph("let limit = 0.4\nlet out = vad_segment(rows.x, rows.who, limit)\n");
    let node = call(&graph["nodes"], "vad_segment");
    assert!(node.get("args").is_none(), "{node}");
    let limit =
        &graph["tables"].as_array().unwrap().iter().find(|t| t["name"] == "main.tlane:limit").unwrap();
    assert!(node["inputs"].as_array().unwrap().iter().any(|i| i["id"] == limit["row"]["node"]));
}

#[test]
fn a_one_row_table_of_a_collection_parameter_is_no_scalar() {
    let body = "fn sum(xs) { return total(xs.value, scale = 2.0 group all) }\nlet out = sum([7])\n";
    assert_eq!(args(body, "total"), [["scale", "2.0"]]);
}

#[test]
fn a_loop_body_shows_the_scalars_of_its_calls() {
    let graph = graph(
        "fn step(xs, scale) { return total(xs.value, scale = scale group all) }\nlet start = [1]\nlet out = loop(max_iters = 2) {\n  let state = [...start, ...next]\n  let next = step(state, 0.5)\n  return next\n}\n",
    );
    let body = &call(&graph["nodes"], "Loop")["body"]["nodes"];
    assert_eq!(pairs(call(body, "total"), "args"), [["scale", "0.5"]]);
}

#[test]
fn a_scalar_that_a_loop_names_stays_an_input_of_its_calls() {
    let looped = |limit: &str, scale: &str| {
        format!(
            "loop(max_iters = 2) {{\n  let state = [...start, ...next]\n{limit}  let next = step(state, {scale})\n  return next\n}}"
        )
    };
    // The literals of both loops are equal, and only the first names its own.
    let graph = graph(&format!(
        "fn step(xs, scale) {{ return total(xs.value, scale = scale group all) }}\nlet start = [1]\nlet one = {}\nlet two = {}\n",
        looped("  let limit = 0.4\n", "limit"),
        looped("", "0.4"),
    ));
    let call_of = |table: &str| {
        let owns =
            |n: &&Value| n["tables"].as_array().unwrap().contains(&json!(format!("main.tlane:{table}")));
        let node = graph["nodes"].as_array().unwrap().iter().find(owns).unwrap();
        (&node["body"], call(&node["body"]["nodes"], "total"))
    };
    let (body, named) = call_of("one");
    assert!(named.get("args").is_none(), "{named}");
    let limit = body["tables"].as_array().unwrap().iter().find(|t| t["local"] == "limit").unwrap();
    assert!(named["inputs"].as_array().unwrap().iter().any(|i| i["id"] == limit["row"]["node"]), "{named}");
    assert_eq!(pairs(call_of("two").1, "args"), [["scale", "0.4"]]);
}

#[test]
fn an_operation_lookup_has_no_argument_values() {
    let fs = project("op scorer = Scorer(0.625, \"t\", [1])\nlet out = scorer(rows.x, power = 7)\n");
    let graph = request(&fs, "tensorlane/graph", &at(0, 0));
    let node = call(&graph["nodes"], "Scorer");
    assert!(node.get("args").is_some() && node.get("constructor").is_some(), "{node}");
    let found = request(&fs, "tensorlane/operation", &json!({"node": node["id"]}));
    assert_eq!(found["name"], "Scorer");
    assert!(found.get("args").is_none() && found.get("constructor").is_none(), "{found}");
    assert!(!found.to_string().contains("0.625"), "{found}");
}

#[test]
fn a_secret_shows_only_its_name() {
    let named = "let api_key = secret(\"API_KEY\")\nlet out = label(rows.x, api_key)\n";
    let passed =
        "fn tag(src, token) { return label(src.x, token) }\nlet out = tag(rows, secret(\"API_KEY\"))\n";
    for body in ["let out = label(rows.x, token = secret(\"API_KEY\"))\n", named, passed] {
        assert_eq!(args(body, "label"), [["token", "secret(\"API_KEY\")"]], "{body}");
    }
}

#[test]
fn a_class_has_constructor_and_call_arguments() {
    for kind in ["op", "actor"] {
        let graph = graph(&format!(
            "{kind} scorer = Scorer(0.5, bias = 1.0, sizes = [1, 2], token = secret(\"API_KEY\"))\nlet out = scorer(rows.x, power = 2)\n"
        ));
        let node = call(&graph["nodes"], "Scorer");
        let constructor =
            [["weight", "0.5"], ["token", "secret(\"API_KEY\")"], ["sizes", "[1, 2]"], ["bias", "1.0"]];
        assert_eq!(pairs(node, "constructor"), constructor);
        assert_eq!(pairs(node, "args"), [["power", "2"]]);
    }
}

#[test]
fn containers_show_when_all_their_parts_are_constants() {
    let constant = "let out = configured(rows.x, { size: 3, name: \"a\" })\n";
    assert_eq!(args(constant, "configured"), [["config", "{ name: \"a\", size: 3 }"]]);
    assert!(args("let out = configured(rows.x, { size: 3, name: rows.who })\n", "configured").is_empty());
    assert!(args("let out = paired((rows.x, rows.x))\n", "paired").is_empty());
    let tensor = "let out = blend(rows.x, [[1.0, 2.0], [3.0, 4.0]])\n";
    assert_eq!(args(tensor, "blend"), [["weights", "tensor[f32, 2, 2] [1.0,2.0,3.0,4.0]"]]);
}

#[test]
fn positional_arguments_are_in_numeric_order() {
    let found = args("let out = many(rows.x, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)\n", "many");
    let names = found.iter().map(|[name, _]| name.as_str()).collect::<String>();
    assert_eq!(names, "abcdefghij");
    assert_eq!(found[9], ["j", "10"]);
}

#[test]
fn a_long_value_is_cut() {
    let long = "é".repeat(5_000);
    let sizes = vec!["1234"; 5_000].join(", ");
    let graph = graph(&format!(
        "op scorer = Scorer(0.5, \"t\", [{sizes}])\nlet out = scorer(rows.x)\nlet tagged = label(rows.x, \"{long}\")\n"
    ));
    let [[_, text]] = &pairs(call(&graph["nodes"], "label"), "args")[..] else { panic!("{graph}") };
    assert_eq!(*text, format!("\"{}…", "é".repeat(119)));
    let constructor = pairs(call(&graph["nodes"], "Scorer"), "constructor");
    assert_eq!(constructor[2][1].chars().count(), 121);
    assert!(constructor[2][1].starts_with("[1234, 1234") && constructor[2][1].ends_with('…'));
}
