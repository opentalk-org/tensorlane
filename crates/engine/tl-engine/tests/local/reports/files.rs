//! Plans of many files that are made together.
use tl_api::PlanSummary;
use tl_core::{Error, Map, Set};
use tl_engine::{Engine, RunSubmission, resolve_target};
use tl_graph::Compilation;
use tl_run::{GcPolicy, Scope};
use tl_source::InMemoryVfs;
use tl_types::{RunStatus, TargetKey};

use crate::rig::{OPS, Rig, caller, submission, target};

const FILES: [(&str, &str); 6] = [
    ("a.tlane", "external numbers: { x: int }\nstore let a = double(numbers.x)\nlet kept = [7]\n"),
    (
        "alias.tlane",
        "import \"a.tlane\" as up\nlet same = up.a\ntemp let t = inc(up.a.value)\nlet out = double(t.value)\n",
    ),
    ("apart.tlane", "let own = [1, 2]\nlet twice = double(own.value)\nlet (low, high) = ends(twice.value)\n"),
    (
        "half.tlane",
        "import \"apart.tlane\" as up\nlet one = inc(up.low.value)\nop adder = Adder(by = 1)\nlet more = adder(up.own.value)\n",
    ),
    (
        "loop.tlane",
        "let start = [5]\nlet out = loop(max_iters = 3) {\n  let state = [...start, ...next]\n  let current = total(state.value group all)\n  let next = double(current.value)\n  return current\n}\n",
    ),
    ("shared.tlane", "import \"half.tlane\" as up\nlet again = up.adder(up.one.value)\n"),
];
const MORE: &str = "
def ends(x: int) -> tuple[int, int]: return x, x + 1
class Adder:
    def __init__(self, by: int) -> None: self.by = by
    def __call__(self, x: int) -> int: return x + self.by
";

fn compiled(rig: &Rig, change: impl Fn(&str, &str) -> String) -> Compilation {
    let files = FILES.map(|(path, text)| (path, change(path, text)));
    modules(rig, &change("ops.py", &format!("{OPS}{MORE}")), &files)
}

fn modules(rig: &Rig, ops: &str, files: &[(&str, String)]) -> Compilation {
    let mut vfs = InMemoryVfs::default();
    vfs.add("ops.py", ops);
    for (path, text) in files {
        vfs.add(path, format!("from \"ops.py\" import double, inc, total, ends, Adder\n{text}"));
    }
    let id = "0123456789abcdef".repeat(4);
    vfs.add("tl.lock", format!("[roots.\"a.tlane:numbers\"]\nid = \"{id}\"\nschema = \"{id}\"\n"));
    for (path, types) in tl_lang::generate(&vfs).unwrap() {
        vfs.add(&path, types);
    }
    rig.engine.compile(&vfs).unwrap()
}

fn targets(source: &Compilation, file: &str) -> Vec<TargetKey> {
    let found = resolve_target(&source.names, file).unwrap().into_iter().map(|(_, target)| target);
    found.collect::<Set<_>>().into_iter().collect()
}

/// The plans of files that were made together. Each is in every detail the one that the file has alone.
async fn together<'a>(rig: &Rig, source: &Compilation, files: &[&'a str]) -> Map<&'a str, PlanSummary> {
    let found = rig.engine.plan_files(&caller(), source, "main", files).await.unwrap();
    let mut known = Map::new();
    for (file, found) in files.iter().zip(found) {
        let alone = rig.engine.plan(&caller(), source, "main", &targets(source, file), None).await;
        if let Some(found) = found {
            assert_eq!(found, alone.unwrap().summary, "{file}");
            known.insert(*file, found);
        }
    }
    known
}

async fn all(rig: &Rig, source: &Compilation, when: &str) -> Map<&'static str, PlanSummary> {
    let known = together(rig, source, &FILES.map(|(file, _)| file)).await;
    assert_eq!(known.len(), FILES.len(), "{when}: {:?}", known.keys());
    known
}

#[tokio::test(flavor = "multi_thread")]
async fn each_file_has_the_plan_that_it_has_alone() {
    let rig = Rig::new();
    let source = compiled(&rig, |_, text| text.into());
    all(&rig, &source, "nothing ran yet").await;
    rig.append(&target(&source, "numbers"), 1..=5).await;
    all(&rig, &source, "there are rows").await;
    ran(&rig, &source).await;
    all(&rig, &source, "nothing is left to do").await;
    rig.append(&target(&source, "numbers"), 6..=9).await;
    let measured = all(&rig, &source, "rows were added").await;
    assert!(measured["a.tlane"].est_worker_s.is_some(), "what the run measured counts");
    let changed = compiled(&rig, |_, text| text.replace("return x * 2", "return x + x"));
    all(&rig, &changed, "code that most files call was changed").await;
    let literal = compiled(&rig, |_, text| text.replace("[1, 2]", "[1, 3]"));
    all(&rig, &literal, "one file was changed").await;
    for table in ["a.tlane:a", "apart.tlane:twice"] {
        rig.engine.withdraw(&caller(), "main", table, false, &GcPolicy::default()).await.unwrap();
        all(&rig, &source, table).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn files_read_versions_of_their_own() {
    let rig = Rig::new();
    let source = compiled(&rig, |_, text| text.into());
    rig.append(&target(&source, "numbers"), 1..=5).await;
    ran(&rig, &source).await;
    let source = compiled(&rig, |path, text| match path {
        "apart.tlane" => format!("{text}let old = twice@main\nlet late = inc(old.value)\n"),
        "loop.tlane" => format!("{text}let old = out@main\nlet late = inc(old.value)\n"),
        _ => text.into(),
    });
    all(&rig, &source, "some read what the branch has").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_input_that_another_file_needs_is_not_work_of_a_cached_one() {
    let rig = Rig::new();
    let files = [
        ("a.tlane", "external numbers: { x: int }\nlet raw = [1, 2]\nlet kept = double(raw.value)\n".into()),
        ("b.tlane", "import \"a.tlane\" as up\nlet more = inc(up.raw.value)\n".into()),
    ];
    let source = modules(&rig, &format!("{OPS}{MORE}"), &files);
    let kept = target(&source, "kept");
    let run = RunSubmission { targets: vec![kept], ..submission(None) };
    assert_eq!(rig.engine.run(run, &source).await.unwrap().status, RunStatus::Succeeded);
    let known = together(&rig, &source, &["a.tlane", "b.tlane"]).await;
    assert!(known["b.tlane"].stages.iter().any(|stage| stage.name == "b.tlane:more"), "{known:?}");
    assert!(known["a.tlane"].stages.iter().all(|stage| stage.name == "a.tlane:numbers"), "{known:?}");
    assert_ne!(known["a.tlane"].plan_hash, known["b.tlane"].plan_hash);
}

/// Everything that the worker of the tests can compute, which has no functions with several results.
async fn ran(rig: &Rig, source: &Compilation) {
    rig.calls.set("Adder", |x| Ok(vec![x + 1]));
    let files = ["a.tlane", "alias.tlane", "apart.tlane", "half.tlane", "loop.tlane"];
    let targets = files.iter().flat_map(|file| resolve_target(&source.names, file).unwrap());
    let targets = targets.filter(|(name, _)| !["low", "high", "one"].iter().any(|end| name.ends_with(end)));
    let run = RunSubmission { targets: targets.map(|(_, target)| target).collect(), ..submission(None) };
    let done = rig.engine.run(run, source).await.unwrap();
    assert_eq!(done.status, RunStatus::Succeeded, "{done:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn files_that_have_no_plan_leave_the_others_theirs() {
    let rig = Rig::new();
    let source = compiled(&rig, |path, text| match path {
        "alias.tlane" => {
            format!("{text}let old = numbers@gone\nlet numbers = [1]\nlet late = inc(old.value)\n")
        }
        "half.tlane" => format!("{text}let wide = more extend {{ temp raw = inc(wide.value) }}\n"),
        _ => text.into(),
    });
    let known = together(&rig, &source, &FILES.map(|(file, _)| file)).await;
    assert!(!known.contains_key("alias.tlane"), "it reads a version that is not there");
    assert!(
        ["a.tlane", "apart.tlane", "loop.tlane"].iter().all(|file| known.contains_key(file)),
        "{known:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limited_caller_learns_of_each_file_what_its_own_plan_says() {
    let rig = Rig::new();
    let files = [
        ("a.tlane", "external numbers: { x: int }\nlet raw = [1, 2]\n".into()),
        (
            "b.tlane",
            "import \"a.tlane\" as up\nlet extra = up.raw extend { more = inc(up.raw.value) }\n".into(),
        ),
    ];
    let source = modules(&rig, &format!("{OPS}{MORE}"), &files);
    let mut limited = caller();
    let tables = Some(Set::from(["b.tlane:extra".to_owned()]));
    limited.scope = std::sync::Arc::new(Scope { tables, ..(*Scope::everything()).clone() });
    // The rows of `raw` are also those of `extra`, which this caller may see. That says nothing about the file.
    let found = rig.engine.plan_files(&limited, &source, "main", &["a.tlane", "b.tlane"]).await.unwrap();
    assert_eq!(found, [None, None]);
    let alone = async |name| {
        rig.engine
            .plan(&limited, &source, "main", &targets(&source, name), None)
            .await
            .map(|plan| plan.summary)
    };
    assert!(matches!(alone("a.tlane").await, Err(Error::PermissionDenied(_))));
    assert_eq!(alone("b.tlane:extra").await.unwrap().targets.len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_name_that_is_wrong_is_no_plan_of_everything() {
    let rig = Rig::new();
    let source = compiled(&rig, |_, text| text.into());
    let known = together(&rig, &source, &["apart.tlane"]).await;
    assert_eq!(known.len(), 1);
    let found = rig.engine.plan_files(&caller(), &source, "main", &["gone.tlane", "apart.tlane"]).await;
    assert_eq!(found.unwrap().iter().map(Option::is_some).collect::<Vec<_>>(), [false, true]);
    let none = rig.engine.plan_files(&caller(), &source, "main", &["gone.tlane"]).await.unwrap();
    assert_eq!(none, [None]);
}
