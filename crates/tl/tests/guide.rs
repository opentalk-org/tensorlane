//! Compile fenced language-guide fragments with their surrounding declarations.
//! The signatures and schemas below supply the context described by the guide.
use tl_graph::{CallSpec, Compilation, InputOrder, InvocationScope, OpKind, OpNode, OutputDelivery};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const GUIDE: &str = include_str!("../../../docs/language.md");

fn example(language: &str, marker: &str) -> &'static str {
    let hits: Vec<_> = GUIDE
        .split(&format!("\x60\x60\x60{language}\n"))
        .skip(1)
        .filter_map(|s| s.split_once("\x60\x60\x60").map(|(body, _)| body))
        .filter(|s| s.contains(marker))
        .collect();
    assert_eq!(hits.len(), 1, "expected exactly one {marker} example");
    hits[0]
}

fn guide(repo: &mut InMemoryVfs, source: &str) -> Compilation {
    repo.add("entry.tlane", source);
    for (name, body) in tl_lang::generate(repo).unwrap() {
        repo.add(&name, body);
    }
    let before = Frontend::new(tl_sql::validate_view).compile(repo).unwrap();
    let formatted = tl_syntax::format(source).unwrap();
    assert_eq!(tl_syntax::format(&formatted).unwrap(), formatted);
    repo.add("entry.tlane", formatted);
    let after = Frontend::new(tl_sql::validate_view).compile(repo).unwrap();
    assert!(before.graph.nodes.keys().eq(after.graph.nodes.keys()));
    assert!(before.graph.actors.keys().eq(after.graph.actors.keys()));
    assert!(before.names.tables.keys().eq(after.names.tables.keys()));
    before
}

fn contextual(prefix: &str, marker: &str, body: &str) -> Compilation {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/__init__.py", "");
    repo.add("ops/guide.py", body);
    guide(&mut repo, &format!("{prefix}\n{}", example("tlane", marker)))
}

fn node<'a>(c: &'a Compilation, name: &str) -> &'a OpNode {
    &c.graph.nodes[&c.names.tables[&format!("entry.tlane:{name}")].row.node]
}

fn call<'a>(c: &'a Compilation, name: &str) -> &'a CallSpec {
    let OpKind::Compute { call, .. } = &node(c, name).kind else { panic!("expected compute") };
    call
}

#[test]
fn language_guide_blends_explicit_and_unaliased_imports() {
    let mut repo = InMemoryVfs::default();
    repo.add("types.tlane", example("tlane", "type Order {"));
    repo.add("models/bge.tlane", "let embeddings=[1,2]");
    repo.add("@audio_prep/pipeline.tlane", "let inputs=[3,4]");
    repo.add("tl.toml", "[deps]\naudio_prep={git='https://github.com/opentalk-org/audio_prep',rev='v2'}\n");
    repo.add("tl.lock", "[deps.audio_prep]\ngit='https://github.com/opentalk-org/audio_prep'\nrev='v2'\nsha='abcdef0123456789abcdef0123456789abcdef01'\n");
    repo.add("uv.lock", "version=1\n[[package]]\nname='my-audio-lib'\nversion='2.1.1'\n");
    repo.add("@pkg/my_audio_lib/ops.pyi", "def extract_f0(audio:bytes)->float: ...");
    repo.add("ops/review.py", example("python", "def reconcile("));
    repo.add(
        "ops/dsp/src/lib.rs",
        "pub fn inventory(input: String)->i64 { input.split_whitespace().count() as i64 }",
    );
    let source = format!(
        "{}\nexternal orders:Order let text=[\"one two\",\"three\"] let counts=index_words(text) let projected=bge.embeddings let samples=prep.inputs",
        example("tlane", "from pkg")
    );
    let c = guide(&mut repo, &source);
    assert_eq!(call(&c, "counts").symbol, "inventory");
    assert_eq!(node(&c, "projected").id, node(&c, "bge.embeddings").id);
    assert_eq!(node(&c, "samples").id, node(&c, "prep.inputs").id);
}

#[test]
fn language_guide_configuration_and_external_data() {
    let c = contextual(
        r#"from "ops/guide.py" import TrainOp, RewardScorer
           type PromptRow { text:str }
           type RawAudio { data:bytes }"#,
        "let lr:",
        r#"
class TrainOp:
    def __init__(self, lr:float)->None: self.lr=lr
    def __call__(self, gradient:float)->float: return gradient*self.lr
class RewardScorer:
    def __init__(self, length_weight:float, keyword_weight:float)->None:
        self.weights=(length_weight,keyword_weight)
    def __call__(self, text:str)->float:
        return len(text)*self.weights[0]+text.count('goal')*self.weights[1]
"#,
    );
    assert_eq!(c.graph.actors.len(), 1);
    assert_eq!(node(&c, "prompts").outputs[""][0].name, "text");
    assert_eq!(node(&c, "audio").outputs[""][0].name, "data");
    assert!(!c.names.tables.contains_key("entry.tlane:token"));
}

#[test]
fn language_guide_grouped_keys_and_keyword_parameter() {
    let c = contextual(
        r#"from "ops/guide.py" import sessionize
           type Session { session_id:int }
           external events:{time:int user:str day:int}"#,
        "scale = 2 group by",
        "from ._types import Session\ndef sessionize(times:list[int], *, scale:int)->list[Session]: return [Session(t*scale) for t in set(times)]",
    );
    let op = call(&c, "sessions");
    assert_eq!(op.scope, InvocationScope::Keyed { keys: 2 });
    assert_eq!(op.key, ["session_id"]);
}

#[test]
fn language_guide_three_domain_cogroup() {
    let c = contextual(
        r#"from "ops/guide.py" import reconcile_three
           external a:{x:int id:str day:int}
           external b:{y:int uid:str date:int}
           external c:{z:int customer:str day:int}"#,
        "let daily",
        "def reconcile_three(x:list[int],y:list[int],z:list[int])->int: return sum(x)-sum(y)-sum(z)",
    );
    assert_eq!(call(&c, "daily").scope, InvocationScope::Keyed { keys: 2 });
    let fields = &node(&c, "daily").outputs[""];
    assert_eq!(fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["id", "day", "value"]);
}

#[test]
fn language_guide_list_outputs_and_cells() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/__init__.py", "");
    repo.add("ops/guide.py", example("python", "def stream_tokens("));
    let source = format!(
        r#"from "ops/guide.py" import tokens, stream_tokens, embed
           {}
           external docs:{{text:str}}
           let words=tokens(docs.text)
           let incremental=stream_tokens(docs.text)
           let embedding=embed(docs.text)"#,
        example("tlane", "type Embedding")
    );
    let c = guide(&mut repo, &source);
    assert_eq!(call(&c, "words").output, OutputDelivery::List);
    assert_eq!(call(&c, "incremental").output, OutputDelivery::Iterator);
    assert_eq!(call(&c, "embedding").output, OutputDelivery::Single);
    assert_eq!(node(&c, "embedding").outputs[""][0].name, "vector");
}

#[test]
fn language_guide_result_keys() {
    let c = contextual(
        r#"from "ops/guide.py" import split, sessionize, build_edges
           type Word { position:int text:str } type Session { session_id:int }
           type Event { user:str sequence:int }
           type Vertex { id:int } type Child { owner:int child:int }
           type Edge { src:int dst:int }
           external docs:{text:str} external events:Event external a:Vertex external b:Child"#,
        "let words = split",
        r#"from ._types import Word, Session, Event, Vertex, Child, Edge
def split(text:str)->list[Word]: return [Word(i,t) for i,t in enumerate(text.split())]
def sessionize(events:list[Event])->list[Session]: return [Session(k) for k in set(e.sequence for e in events)]
def build_edges(a:list[Vertex],b:list[Child])->list[Edge]:
    return [Edge(x.id,y.child) for x in a for y in b]"#,
    );
    assert_eq!(call(&c, "words").key, ["position"]);
    assert_eq!(call(&c, "sessions").key, ["session_id"]);
    assert_eq!(call(&c, "edges").key, ["src", "dst"]);
}

#[test]
fn language_guide_vector_tuning() {
    let c = contextual(
        r#"from "ops/guide.py" import tokens external docs:{text:str}"#,
        "@batch<=10",
        example("python", "def tokens(texts:"),
    );
    assert_eq!(call(&c, "words").scope, InvocationScope::Row);
    let hints = &node(&c, "words").hints;
    assert_eq!(hints["batch"], "16");
    assert_eq!(hints["replicas"], "8");
    assert_eq!(hints["concurrency"], "4");
}

#[test]
fn language_guide_ready_order() {
    let c = contextual(
        r#"from "ops/guide.py" import transcribe, serve external audios:{value:bytes}"#,
        "let transcripts",
        "from typing import Iterator\ndef transcribe(audio:bytes)->str: return audio.decode()\ndef serve(words:Iterator[str])->int: return sum(len(t) for t in words)",
    );
    assert_eq!(call(&c, "responses").order, InputOrder::Ready);
    assert_eq!(call(&c, "responses").scope, InvocationScope::Global);
}

#[test]
fn language_guide_feedback_and_retention() {
    let c = contextual(
        r#"from "ops/guide.py" import largest, scale"#,
        "let ramp",
        "def largest(rows:list[int])->int: return max(rows)\ndef scale(x:int, factor:int)->int: return x*factor",
    );
    let node = node(&c, "ramp");
    let OpKind::Loop { max_iters, stop_cond, .. } = &node.kind else { panic!("expected loop") };
    assert_eq!(*max_iters, Some(8));
    assert!(stop_cond.is_some());
    assert_eq!(node.hints["keep_checkpoints"], "5");
}
