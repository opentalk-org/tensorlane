//! Plan on a revision: an older commit's recorded code or the checkout (Local
//! changes), planned against the branch head exactly as `tl plan` would.
use super::*;
use tl_api::{Plan, Run, Selection, Target};
use tl_repo::{GitRepository, Repository};

const FIRST: &str = "let first = [1, 2, 3]\nlet second = [4, 5, 6]\n";
const SECOND: &str = "let first = [1, 2, 3]\nlet second = [4, 5, 7]\n";

pub(super) struct Fixture {
    _dir: tempfile::TempDir,
    pub(super) checkout: std::path::PathBuf,
    pub(super) owner: Project<tl_storage::Local>,
    pub(super) caller: Caller,
}

/// An owner over a fresh checkout and store that executes for real.
pub(super) fn fixture() -> Result<Fixture> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    std::fs::create_dir(&root).unwrap();
    let git = std::process::Command::new("git").args(["init", "-q"]).current_dir(&root).status();
    assert!(git.is_ok_and(|s| s.success()), "git init");
    let checkout = tl_repo::init(&root)?;
    let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 4, 64 << 20)?;
    let store = tl_store::Store::create(dir.path().join("catalog"), objects)?;
    let capacity =
        tl_job::Capacity { cpu_millis: 1000, ram_bytes: 1 << 30, disk_bytes: 4 << 30, ..Default::default() };
    let launch: tl_coord::Launch<tl_storage::Local> = |_| {
        Ok(Arc::new(|job, source, access, stop, events| {
            Box::pin(tl_node::launch(job, source, access, stop, events))
        }))
    };
    let owner = Project::new(store, checkout.clone(), dir.path().into())?
        .with_node(launch, None, (capacity, tl_node::usage, tl_node::external_version))
        .with_query_node(Arc::new(tl_node::query_worker(64 << 20, 1)?));
    let caller = Caller::unlimited("local", owner.store().clone());
    Ok(Fixture { _dir: dir, checkout, owner, caller })
}

impl Fixture {
    fn write(&self, text: &str) {
        std::fs::write(self.checkout.join("flow.tlane"), text).unwrap();
    }

    /// `tl plan flow.tlane` of the checkout into main.
    fn request(&self) -> Result<Plan> {
        let source = GitRepository::open(&self.checkout)?.working_tree(&Default::default())?;
        Ok(Plan {
            source: source.preview(),
            overrides: Default::default(),
            selection: Selection {
                target: Target::File { path: "flow.tlane".into(), names: Vec::new() },
                from_ref: None,
                cache: None,
            },
            locked: false,
            branch: Some("main".into()),
            local_branch: None,
            user_branch: None,
        })
    }

    /// `tl run flow.tlane` of the checkout, waiting for publication; the new head.
    pub(super) async fn run(&self, message: &str) -> Result<String> {
        let request = Run {
            plan: self.request()?,
            expected_plan_hash: None,
            trial: None,
            message: message.into(),
            detach: false,
        };
        self.owner.run(&self.caller, request).await?;
        let head = self.owner.log(&self.caller, "main".into(), None, 1)?.page()?.pop();
        Ok(head.expect("a published head").commit)
    }

    pub(super) async fn plans(&self, commit: Option<&str>) -> Result<Value> {
        let answer = self.owner.plan_files(&self.caller, "main".into(), commit.map(str::to_owned)).await?;
        Ok(json!(answer))
    }
}

fn second(answer: &Value) -> Value {
    let nodes = answer["plans"][0]["summary"]["nodes"].as_array().cloned().unwrap_or_default();
    let node = nodes.into_iter().find(|n| n["name"] == "flow.tlane:second");
    node.unwrap_or_else(|| panic!("no plan of second: {answer}"))
}

#[test]
fn planning_an_older_commit_equals_planning_its_code_checked_out() -> Result<()> {
    on_worker_stack(async {
        let f = fixture()?;
        f.write(FIRST);
        let older = f.run("first").await?;
        f.write(SECOND);
        let head = f.run("second").await?;
        assert_ne!(older, head);

        // The head's own code reuses everything it stored.
        let current = f.plans(None).await?;
        assert_eq!(second(&current)["state"], "Cached", "{current}");

        // The older commit's code against the head. Its source is frozen: no
        // fingerprint to follow, and editor requests read the recorded tree.
        let at_older = f.plans(Some(&older)).await?;
        assert!(at_older["fingerprint"].is_null(), "{at_older}");
        assert_eq!(at_older["hosted"], false);
        // Its values are still stored, so they are reused, but under that code's own plan.
        assert_eq!(second(&at_older)["state"], "Cached", "{at_older}");
        assert_ne!(at_older["plans"][0]["summary"]["plan_hash"], current["plans"][0]["summary"]["plan_hash"]);
        let revision: tl_api::Revision =
            serde_json::from_value(at_older["source"].clone()).map_err(runtime)?;
        let request = tl_api::EditorRequest {
            path: String::new(),
            method: "tensorlane/source".into(),
            params: serde_json::from_value(json!({"path":"flow.tlane"})).unwrap(),
        };
        let read = f.owner.editor(&f.caller, "main".into(), revision, vec![request]).await?;
        assert_eq!(read[0]["result"], FIRST, "{read:?}");

        // `tl plan` of the same code checked out gives the same plans, hashes included.
        f.write(FIRST);
        let checked_out = f.plans(None).await?;
        assert_eq!(at_older["plans"], checked_out["plans"]);

        // Only published commits of the branch plan.
        let unknown = f.plans(Some(&"0".repeat(64))).await.unwrap_err();
        assert!(matches!(unknown, tl_core::Error::VersionGone(ref m) if m == "missing commit"), "{unknown}");
        Ok(())
    })
}

/// The Local changes revision: present while the checkout's source differs
/// from the head's, planned exactly as `tl plan` plans the checkout.
#[test]
fn local_changes_follow_the_checkout_and_the_head() -> Result<()> {
    on_worker_stack(async {
        let f = fixture()?;
        f.write(FIRST);
        let head = f.run("first").await?;
        // The signal names the head it compared with: a run elsewhere moves it.
        let signal = |head: String| {
            let f = &f;
            async move {
                let answer = json!(f.owner.plan_fingerprint(&f.caller, "main".into()).await?);
                assert_eq!(answer["head"], head.as_str(), "{answer}");
                Ok::<_, tl_core::Error>(answer)
            }
        };
        let clean = signal(head.clone()).await?;
        assert_eq!(clean["local"], false, "{clean}");

        f.write(SECOND);
        let edited = signal(head.clone()).await?;
        assert_eq!(edited["local"], true, "{edited}");
        assert_ne!(edited["fingerprint"], clean["fingerprint"]);
        let local = f.plans(None).await?;
        let expected = json!(f.owner.plan(&f.caller, f.request()?).await?);
        assert_eq!(local["plans"][0]["summary"], expected, "the Local revision is `tl plan` of the checkout");
        assert_eq!(local["fingerprint"], edited["fingerprint"]);
        assert_ne!(second(&local)["state"], "Cached", "{local}");

        // Same bytes as the head: the stats change, the source does not.
        f.write(FIRST);
        let reverted = signal(head.clone()).await?;
        assert_ne!(reverted["fingerprint"], clean["fingerprint"]);
        assert_eq!(reverted["local"], false, "{reverted}");

        // Running the edit publishes the same source: only the head moves.
        f.write(SECOND);
        let pending = signal(head.clone()).await?;
        assert_eq!(pending["local"], true);
        let published = f.run("second").await?;
        let after = signal(published).await?;
        assert_eq!(after["fingerprint"], pending["fingerprint"]);
        assert_eq!(after["local"], false, "{after}");
        Ok(())
    })
}
