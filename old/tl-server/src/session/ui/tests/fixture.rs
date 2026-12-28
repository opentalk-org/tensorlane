//! A project of one real pipeline file, run by a real local worker, with the
//! Workbench routes over it.
use super::*;
use std::sync::Arc;
use tl_api::{Change, Gc, Maintenance, Plan, Run, Selection, Target};
use tl_repo::{GitRepository, Repository};

type Owner = Project<tl_storage::Local>;

pub(super) async fn changes(owner: &Owner, caller: &Caller, request: Maintenance) -> Result<Vec<Change>> {
    let mut answer = owner.maintenance(caller, request).await?;
    let mut found = Vec::new();
    while let Some(change) = answer.recv().await.transpose()? {
        found.push(change);
    }
    Ok(found)
}

pub(super) struct Fixture {
    pub dir: tempfile::TempDir,
    pub repo: std::path::PathBuf,
    pub owner: Owner,
    pub store: tl_store::Store<tl_storage::Local>,
    pub caller: Caller,
}

impl Fixture {
    pub fn new(flow: &str) -> Result<Self> {
        let dir = tempfile::tempdir().unwrap();
        let checkout = dir.path().join("checkout");
        std::fs::create_dir(&checkout).unwrap();
        let git = std::process::Command::new("git").args(["init", "-q"]).current_dir(&checkout).status();
        assert!(git.is_ok_and(|s| s.success()), "git init");
        let repo = tl_repo::init(&checkout)?;
        let (objects, deleter) = tl_storage::Local::open(dir.path().join("objects"), 4, 64 << 20)?;
        let store = tl_store::Store::create(dir.path().join("catalog"), objects)?;
        let capacity = tl_job::Capacity {
            cpu_millis: 1000,
            ram_bytes: 1 << 30,
            disk_bytes: 4 << 30,
            ..Default::default()
        };
        let launch: tl_coord::Launch<tl_storage::Local> = |_| {
            Ok(Arc::new(|job, source, access, stop, events| {
                Box::pin(tl_node::launch(job, source, access, stop, events))
            }))
        };
        let owner = Project::new(store.clone(), repo.clone(), dir.path().into())?
            .with_node(launch, None, (capacity, tl_node::usage, tl_node::external_version))
            .with_query_node(Arc::new(tl_node::query_worker(64 << 20, 1)?))
            .with_cleanup(Some(tl_store::Cleanup::new(deleter)));
        let caller = Caller::unlimited("local", owner.store().clone());
        let fixture = Self { dir, repo, owner, store, caller };
        fixture.write(flow);
        Ok(fixture)
    }

    pub fn write(&self, flow: &str) {
        std::fs::write(self.repo.join("flow.tlane"), flow).unwrap();
    }

    /// `tl plan` / `tl run` of the checkout's `flow.tlane`, or of named tables.
    pub fn plan(&self, names: &[&str]) -> Result<Plan> {
        let source = GitRepository::open(&self.repo).and_then(|r| r.working_tree(&Default::default()))?;
        let names = names.iter().map(|n| n.to_string()).collect();
        let selection = Selection {
            target: Target::File { path: "flow.tlane".into(), names },
            from_ref: None,
            cache: None,
        };
        Ok(Plan {
            source: source.preview(),
            overrides: Default::default(),
            selection,
            locked: false,
            branch: None,
            local_branch: None,
            user_branch: None,
        })
    }

    /// The commit the run published.
    pub async fn run(&self, names: &[&str], message: &str) -> Result<String> {
        let plan = self.plan(names)?;
        let request =
            Run { plan, expected_plan_hash: None, trial: None, message: message.into(), detach: false };
        self.owner.run(&self.caller, request).await?;
        let head = self.owner.log(&self.caller, "main".into(), None, 1)?.page()?.pop();
        Ok(head.expect("a published head").commit)
    }

    pub async fn usage(&self) -> Result<Value> {
        self.owner.storage_usage(&self.caller, "main".into()).await
    }

    pub async fn rule(&self, policy: Value) -> Result<Value> {
        let changed =
            changes(&self.owner, &self.caller, Maintenance::Policy(Some(policy.to_string()))).await?;
        Ok(json!(changed)[0]["Policy"].take())
    }

    /// Withdraw one table, or see what that would free.
    pub async fn drop(&self, table: &str, dry_run: bool, stamp: Option<u64>) -> Result<Value> {
        let gc = Gc { branch: "main".into(), dry_run, drop: Some(table.into()), stamp, ..Default::default() };
        let mut found = changes(&self.owner, &self.caller, Maintenance::Gc(gc)).await?;
        Ok(json!(found.pop().expect("a result"))["Collection"].take())
    }

    /// How many outputs a cleanup considers under `policy`, and its result.
    pub async fn preview(&self, policy: Option<Value>) -> Result<(usize, Value)> {
        let gc = Gc {
            branch: "main".into(),
            dry_run: true,
            policy: policy.map(|p| p.to_string()),
            ..Default::default()
        };
        let mut found = changes(&self.owner, &self.caller, Maintenance::Gc(gc)).await?;
        let result = found.pop().map(|last| json!(last)["Collection"].take());
        Ok((found.len(), result.expect("a result")))
    }

    /// `{snapshot, rows}` of SQL as an SDK gets it, at the head or as `read` says.
    pub async fn read(
        &self,
        statement: impl Into<String>,
        read: Option<tl_api::Inspection>,
    ) -> Result<Value> {
        use futures::StreamExt;
        let query = tl_api::Query { statement: statement.into(), parameters: Default::default() };
        let (snapshot, mut found) = self.owner.inspect(&self.caller, "main".into(), query, read).await?;
        let mut rows = Vec::new();
        while let Some(batch) = found.batches().next().await.transpose()? {
            let line: Value =
                serde_json::from_slice(&crate::session::http::json_rows(&batch)?).map_err(runtime)?;
            rows.extend(line["Rows"].as_array().cloned().unwrap_or_default());
        }
        Ok(json!({"snapshot": snapshot, "rows": rows}))
    }
}

/// A read of one commit, or of one block of the table it names.
pub(super) fn at(commit: &str, block: Option<u64>) -> tl_api::Inspection {
    let commit = commit.into();
    tl_api::Inspection { commit, live: true, block, position: None, trace: false, trace_column: None }
}
