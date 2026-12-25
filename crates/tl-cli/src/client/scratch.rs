//! Stage a disposable checkout, then read the selected editable inputs through
//! the normal authenticated, pinned inspector. Keep Arrow values off JSON.
use super::{Session, configuration, env, fs, plan};
use arrow_array::RecordBatch;
use tl_api::{EditAction, EditRequest, Inspection, Query};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_syntax::PREVIEW_ROWS;
use tl_repo::{GitRepository, WorkingTree};

pub struct Scratch {
    pub checkout: tl_repo::Scratch,
    pub inputs: Vec<(EditRequest, Vec<RecordBatch>)>,
}

pub(crate) fn stage(
    store: Option<String>,
    branch: Option<String>,
    target: &str,
    from: Option<&str>,
) -> Result<Scratch> {
    let repo = GitRepository::open(&env::current_dir().map_err(runtime)?)?;
    let settings = configuration(repo.root(), store, branch)?;
    let checkout = repo.scratch(&settings.store, |path, bytes| {
        if !path.ends_with(".tlane") {
            return Ok(bytes);
        }
        let text = String::from_utf8(bytes).map_err(|_| invalid("expected UTF-8 pipeline source"))?;
        Ok(tl_syntax::sample_source(text)?.into_bytes())
    })?;
    let tree = WorkingTree::discover(checkout.path())?;
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&tree)?;
    let editable = tl_lang::check_sample(&compiled, target)?;
    let root = checkout.path().join(".tensorlane");
    let inputs = if editable.is_empty() {
        Vec::new()
    } else {
        let commit = from.ok_or_else(|| invalid("preview needs a saved version of the editable inputs"))?;
        let branch = settings.branch.ok_or_else(|| invalid("select the branch for preview"))?;
        let (source, _) =
            GitRepository::open(checkout.path())?.proposal(&root, false, |_| Ok(Default::default()))?;
        plan::submit(&settings.store, repo.root(), |session| {
            sample(session, branch, commit, source, editable)
        })?
    };
    fs::create_dir(root).map_err(runtime)?;
    // Bind only this private launcher to the staged checkout before starting
    // the owner's runtime. The caller retains the checkout until shutdown.
    env::set_current_dir(checkout.path()).map_err(runtime)?;
    Ok(Scratch { checkout, inputs })
}

async fn sample(
    session: Session,
    branch: String,
    commit: &str,
    source: tl_run::Preview,
    tables: Map<String, String>,
) -> Result<Vec<(EditRequest, Vec<RecordBatch>)>> {
    let mut budget = 32_usize << 20;
    let mut inputs = Vec::new();
    for (name, producer) in tables {
        let mut rows = Vec::new();
        let mut remaining = PREVIEW_ROWS;
        let mut block = 0;
        for page in 0..8 {
            let quoted = name.replace('"', "\"\"");
            let query = Query {
                statement: format!("SELECT * FROM \"{quoted}\" ORDER BY _pos LIMIT {remaining}"),
                parameters: Default::default(),
            };
            let read = Inspection {
                commit: commit.into(),
                live: true,
                block: Some(block),
                position: None,
                trace: false,
                trace_column: None,
            };
            let (snapshot, mut batches) = session.inspect(branch.clone(), query, read).await?;
            let table = snapshot.tables.get(&name).ok_or(Error::PlanStale)?;
            if snapshot.commit != commit || table.producer != producer || table.block != block {
                return Err(Error::PlanStale);
            }
            while let Some(batch) = batches.next().await? {
                budget = budget
                    .checked_sub(batch.get_array_memory_size())
                    .ok_or_else(|| invalid("preview inputs exceed 32 MiB"))?;
                if batch
                    .schema()
                    .fields()
                    .iter()
                    .any(|f| f.data_type().to_string().contains("FixedSizeBinary"))
                {
                    return Err(invalid(
                        "preview cannot transfer stored object references into a temporary store",
                    ));
                }
                remaining = remaining.checked_sub(batch.num_rows()).ok_or(Error::PlanStale)?;
                rows.push(batch);
            }
            if remaining == 0 || table.next >= table.blocks {
                break;
            }
            if table.next <= block || page == 7 {
                return Err(invalid("preview exceeded its input page budget"));
            }
            block = table.next;
        }
        let (file, table) = name.split_once(':').ok_or_else(|| invalid("expected an editable table"))?;
        inputs.push((
            EditRequest {
                source: source.clone(),
                path: file.into(),
                name: table.into(),
                branch: Some("scratch".into()),
                local_branch: None,
                user_branch: None,
                locked: false,
                action: EditAction::Append,
                data_only: false,
                coalesce_ms: None,
            },
            rows,
        ));
    }
    Ok(inputs)
}
