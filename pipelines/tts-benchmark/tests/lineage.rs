//! Exercise real compiler lineage and projection boundaries, without a store.
use std::collections::BTreeSet;
use tl_graph::{Compilation, NodeId};
use tl_repo::WorkingTree;
use tl_source::{InMemoryVfs, Vfs};

fn ancestors(source: &Compilation, target: &str) -> BTreeSet<NodeId> {
    let mut pending: Vec<_> = source.names.target(target).unwrap().map(|r| r.node.clone()).collect();
    let mut seen = BTreeSet::new();
    while let Some(node) = pending.pop() {
        if seen.insert(node.clone()) {
            pending.extend(source.graph.nodes[&node].inputs.values().map(|r| r.node.clone()));
        }
    }
    seen
}

#[test]
fn scoring_and_model_dependencies() {
    let cwd = std::env::current_dir().unwrap().join("pipelines/tts-benchmark");
    let tree = WorkingTree::discover(&cwd).unwrap();
    let path = |name: &str| name.to_owned();
    let mut compiler = tl_lang::Frontend::new(tl_sql::validate_view);
    let original = compiler.compile(&tree).unwrap();
    let audio = "graph/synthesis.tlane:clips.audio";
    let asr = "graph/accuracy.tlane:transcripts.hypothesis";
    let label = "graph/accuracy.tlane:corrections";
    let wer = "graph/accuracy.tlane:wer";
    let mos = "graph/evaluation.tlane:features.utmos";
    let board = "graph/leaderboard.tlane:leaderboard";
    let speed = "graph/performance.tlane:measurements";
    let comparison = "graph/report.tlane:comparison";
    let id = |c: &Compilation, name: &str| c.names.target(&path(name)).unwrap().next().unwrap().node.clone();
    for (consumer, dependency, expected) in [
        (asr, audio, true),
        (asr, label, false),
        (mos, label, false),
        (wer, label, true),
        (wer, asr, true),
        (wer, mos, false),
        (board, mos, true),
        (board, speed, false),
        (comparison, speed, true),
        (board, "graph/listening.tlane:votes", false),
        ("graph/speakers.tlane:references.ref_vector", audio, false),
    ] {
        let dependencies = ancestors(&original, &path(consumer));
        assert_eq!(dependencies.contains(&id(&original, dependency)), expected, "{consumer} <- {dependency}");
    }
    // Test edits never write to the checkout or change the list of visible files.
    let mut snapshot = InMemoryVfs::default();
    for name in tree.paths() {
        snapshot.add(&name, tree.read(&name).unwrap());
    }
    let mut edit = |file: &str, from: &str, to: &str| {
        let file = path(file);
        let text = snapshot.text(&file).unwrap();
        assert!(text.contains(from));
        snapshot.add(&file, text.replace(from, to));
        let result = compiler.compile(&snapshot).unwrap();
        snapshot.add(&file, text);
        result
    };
    let packed = edit("graph/accuracy.tlane", "@batch<=32", "@batch<=7");
    let revised = edit("graph/accuracy.tlane", "541d1f99", "12345678");
    let rescore = edit("models/speech/analysis/mos.py", "506474f2", "12345678");
    let voice = edit("models/speech/tts/piper.py", "en_US-lessac-medium", "example");
    let piper = "graph/synthesis.tlane:piper_clips.audio";
    let kokoro = "graph/synthesis.tlane:kokoro_clips.audio";
    for target in [audio, asr, wer, mos, board, piper, kokoro] {
        let changed = |c: &Compilation| id(&original, target) != id(c, target);
        assert!(!changed(&packed), "{target} changed with vector width");
        assert_eq!(changed(&revised), [asr, wer, board].contains(&target), "ASR revision effect on {target}");
        assert_eq!(changed(&rescore), [mos, board].contains(&target), "MOS source effect on {target}");
        assert_eq!(changed(&voice), target != kokoro, "Piper source effect on {target}");
    }
    println!("Verified dependencies and edit boundaries for {} nodes", original.graph.nodes.len());
}
