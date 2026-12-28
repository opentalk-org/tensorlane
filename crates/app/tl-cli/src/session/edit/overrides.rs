//! Resolve a checkout only from private configuration. The alias sent to
//! the store is opaque and can never supply an arbitrary socket path.
use super::{Item, Operation, Reply, Result, Session, invalid, runtime};
use std::{env, path::Path};
use tl_repo::{GitRepository, Preview};

fn project() -> Result<GitRepository> {
    GitRepository::open(&env::current_dir().map_err(runtime)?)
}

impl Session {
    /// Once the complete copy is durable, compare immutable identities
    /// under the authenticated upstream owner before repacking its Git tree.
    pub(super) async fn cached_override(
        &self,
        source: &Session,
        remote: &str,
        branch: &str,
    ) -> Result<Option<tl_run::Origin>> {
        let name = format!("{remote}/{branch}");
        let origin = match self.tracked(&name).await {
            Err(tl_core::Error::VersionGone(_)) | Ok((_, _, None)) => return Ok(None),
            Err(e) => return Err(e),
            Ok((actual, origin, Some(_)))
                if actual == name && origin.store == source.store && origin.branch == branch =>
            {
                origin
            }
            _ => return Err(tl_core::Error::PlanStale),
        };
        let mut current = false;
        source
            .log(branch.to_owned(), 1, |head| {
                current = head.commit == origin.commit && head.git_sha == origin.git.as_str();
                Ok(())
            })
            .await?;
        Ok(current.then_some(origin))
    }

    pub(super) async fn stage_overrides(&self, plan: &tl_api::Plan) -> Result<()> {
        if plan.overrides.is_empty() {
            return Ok(());
        }
        if plan.locked {
            return Err(invalid("dependency override is incompatible with --locked"));
        }
        let stores = project()?.override_stores()?;
        if stores.is_empty() {
            return Ok(());
        }
        let mut response =
            self.request(Operation::PlanInputs(Box::new(plan.clone().with(Into::into)))).await?;
        let Some(Item::Control(Reply::Sources(names))) = response.next().await? else {
            return Err(invalid("missing dependency inputs"));
        };
        response.end("unexpected dependency input response").await?;
        let mut fetched = tl_core::Set::new();
        for alias in names {
            let Some(binding) = stores.get(&alias) else { continue };
            let revision = plan.overrides.get(&alias).ok_or(tl_core::Error::PlanStale)?;
            if !matches!(revision, Preview::Commit(_)) {
                return Err(invalid("dependency store override requires a clean upstream checkout"));
            }
            if !fetched.insert(&binding.name) {
                continue;
            }
            let source = GitRepository::open(&binding.checkout)?.at_preview(revision)?;
            let branch = tl_lang::project_manifest(&source, None)?.project.branch;
            self.fetch(binding.name.clone(), branch).await?;
        }
        Ok(())
    }

    pub(in crate::session) async fn upstream(name: &str) -> Result<Self> {
        if !tl_run::override_store(name) {
            return Self::connect(Path::new(name), None).await;
        }
        let binding = project()?
            .override_stores()?
            .into_values()
            .find(|b| b.name == name)
            .ok_or_else(|| invalid("local dependency store binding changed"))?;
        let binary = env::current_exe().map_err(runtime)?;
        Self::connect_in(&binding.directory()?, Some(&binary), Some(&binding.checkout)).await
    }
}
