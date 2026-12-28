//! Compile fenced language-guide examples with their surrounding declarations.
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

fn node<'a>(c: &'a Compilation, name: &str) -> &'a OpNode {
    &c.graph.nodes[&c.names.tables[&format!("entry.tlane:{name}")].row.node]
}

fn call<'a>(c: &'a Compilation, name: &str) -> &'a CallSpec {
    let OpKind::Compute { call, .. } = &node(c, name).kind else { panic!("expected compute") };
    call
}

#[test]
fn language_guide_modules_and_globs() {
    let mut repo = InMemoryVfs::default();
    repo.add("types.tlane", example("tlane", "// types.tlane"));
    repo.add("models/small.tlane", example("tlane", "// models/small.tlane"));
    repo.add("models/large.tlane", example("tlane", "// models/large.tlane"));
    let c = guide(&mut repo, example("tlane", "// main.tlane"));
    assert_eq!(node(&c, "baseline").id, c.graph.nodes[&c.names.tables["models/small.tlane:scores"].row.node].id);
    assert!(c.names.tables.contains_key("entry.tlane:all_scores"));
}

#[test]
fn language_guide_types_inputs_and_components() {
    let mut repo = InMemoryVfs::default();
    let types = example("tlane", "external live_orders: Order");
    let c = guide(&mut repo, types);
    assert_eq!(node(&c, "archived").outputs[""][0].name, "id");
    assert_eq!(node(&c, "history").outputs[""][0].name, "id");
    assert!(!c.names.tables.contains_key("entry.tlane:api_key"));

    let mut comp_repo = InMemoryVfs::default();
    comp_repo.add("ops/__init__.py", "");
    comp_repo.add("ops/components.py", example("python", "# ops/components.py"));
    let comp = guide(&mut comp_repo, example("tlane", "fn with_tax("));
    assert_eq!(comp.graph.actors.len(), 1);
    assert!(comp.names.tables.contains_key("entry.tlane:eu_billed"));
    assert!(comp.names.tables.contains_key("entry.tlane:step2"));
}

#[test]
fn language_guide_grouped_keys_and_keyword_parameter() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/__init__.py", "");
    repo.add("ops/stats.py", example("python", "# ops/stats.py"));
    let c = guide(&mut repo, example("tlane", "let grand_total = total("));
    assert_eq!(call(&c, "grand_total").scope, InvocationScope::Global);
    assert_eq!(call(&c, "by_user").scope, InvocationScope::Keyed { keys: 1 });
    assert_eq!(call(&c, "by_user_day").scope, InvocationScope::Keyed { keys: 2 });
}

#[test]
fn language_guide_three_domain_cogroup() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/__init__.py", "");
    repo.add("ops/reconcile.py", example("python", "# ops/reconcile.py"));
    let orders_prefix = "let orders = [{ user_id: \"ada\", day: 1, amount: 40.0 }]\n";
    let source = format!("{orders_prefix}{}", example("tlane", "let net_all = balance("));
    let c = guide(&mut repo, &source);
    assert_eq!(call(&c, "daily").scope, InvocationScope::Keyed { keys: 2 });
    let fields = &node(&c, "daily").outputs[""];
    assert_eq!(fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["user_id", "day", "value"]);
}

#[test]
fn language_guide_list_outputs_and_cells() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/__init__.py", "");
    repo.add("ops/text.py", example("python", "# ops/text.py"));
    let c = guide(&mut repo, example("tlane", "type Embedding { vector: list[float] }"));
    assert_eq!(call(&c, "tokens").output, OutputDelivery::List);
    assert_eq!(call(&c, "streamed").output, OutputDelivery::Iterator);
    assert_eq!(call(&c, "embeddings").output, OutputDelivery::Single);
    assert_eq!(node(&c, "embeddings").outputs[""][0].name, "vector");
}

#[test]
fn language_guide_streaming_order_and_keys() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/__init__.py", "");
    repo.add("ops/stream.py", example("python", "# ops/stream.py"));
    let c = guide(&mut repo, example("tlane", "let char_count = total_chars("));
    assert_eq!(call(&c, "char_count").order, InputOrder::Ready);
    assert_eq!(call(&c, "char_count").scope, InvocationScope::Global);
    assert_eq!(call(&c, "chunks").key, ["section_id"]);
}

#[test]
fn language_guide_windows_batches_and_ranks() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/__init__.py", "");
    repo.add("ops/batches.py", example("python", "# ops/batches.py"));
    let c = guide(&mut repo, example("tlane", "let vec_doubled = batch_double("));
    assert_eq!(call(&c, "vec_doubled").scope, InvocationScope::Row);
    assert!(c.names.tables.contains_key("entry.tlane:shards"));
}

#[test]
fn language_guide_feedback_and_tuning() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/__init__.py", "");
    repo.add("ops/iterate.py", example("python", "# ops/iterate.py"));
    repo.add("ops/ops_tune.py", example("python", "# ops/ops_tune.py"));
    let source = format!(
        "{}\n{}",
        example("tlane", "let ramp = loop("),
        example("tlane", "tune batch_double {"),
    );
    let c = guide(&mut repo, &source);
    let loop_node = node(&c, "ramp");
    let OpKind::Loop { max_iters, stop_cond, .. } = &loop_node.kind else { panic!("expected loop") };
    assert_eq!(*max_iters, Some(6));
    assert!(stop_cond.is_some());
    assert_eq!(loop_node.hints["keep_checkpoints"], "3");
    let hints = &node(&c, "doubled").hints;
    assert_eq!(hints["batch"], "16");
    assert_eq!(hints["replicas"], "2");
    assert_eq!(hints["concurrency"], "4");
}
