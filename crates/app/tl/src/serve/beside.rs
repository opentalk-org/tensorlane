//! Projects that a window lists. It opens none of them by itself: other processes of this user own their stores.
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tl_api::{Access, Operation, Reply};
use tl_cli::{Discovered, LocalProject};
use tl_core::{Error, Result, Set, runtime};
use tl_run::{Caller, StoreId};
use tl_server::{Dependency, Listed, Neighbour, Owner, Presence};
use tokio::sync::OnceCell;

use super::apps::Apps;
use super::{owner, served};
use crate::keys::registry;
use crate::project::{Project, Setup};
use crate::source::{Siblings, blocking};
use crate::store::{self, of, removal};

/// How long a token for the owner of another project is valid at most, in seconds.
const DAY: u64 = 24 * 3600;
/// A server may not see a new token for this long.
const FRESH: Duration = Duration::from_secs(1);
/// Tokens that are kept, each for others who may do something else.
const TOKENS: usize = 8;

/// A token for somebody who may not do everything.
struct Limited {
    principal: String,
    access: Access,
    store: StoreId,
    /// The token and when it ends. Empty while the first who needs it makes it.
    made: Arc<OnceCell<(String, u64)>>,
}

/// When a token ends that should last until `until`: never later than what its caller has.
fn end(access: &Access, until: u64) -> u64 {
    access.expires_at_s.map_or(until, |own| own.min(until))
}

/// The place of a token for this caller, which is the newest one from now on.
fn place(
    tokens: &mut VecDeque<Limited>,
    principal: &str,
    access: &Access,
    store: &StoreId,
    now: u64,
) -> Arc<OnceCell<(String, u64)>> {
    // Those of a store that is gone, or that end soon, are of no use to anybody.
    tokens.retain(|known| {
        let lasts = |(_, until): &(String, u64)| *until > now && *until >= end(&known.access, now + DAY / 2);
        known.store == *store && known.made.get().is_none_or(lasts)
    });
    let same = |known: &Limited| known.principal == principal && known.access == *access;
    let known = tokens.iter().position(same).and_then(|at| tokens.remove(at));
    let known = known.unwrap_or_else(|| Limited {
        principal: principal.to_owned(),
        access: access.clone(),
        store: store.clone(),
        made: Arc::default(),
    });
    let made = known.made.clone();
    if tokens.len() == TOKENS {
        tokens.pop_front();
    }
    tokens.push_back(known);
    made
}

pub struct Beside {
    root: PathBuf,
    /// `None` if its store is on a server.
    project: Option<LocalProject>,
    /// Its name in the window.
    name: String,
    siblings: Arc<Siblings>,
    apps: Arc<Apps>,
    /// The one that was used last comes last.
    tokens: Mutex<VecDeque<Limited>>,
}

/// The project with a store that this machine opens by itself, if it has one.
pub fn on_disk(found: &Discovered) -> Option<LocalProject> {
    let Discovered { root, store, bucket, branch, .. } = found;
    match bucket {
        Some(bucket) => Some(LocalProject::bucket(root, bucket.clone(), branch.clone())),
        None => Some(LocalProject::new(root, store.clone()?, branch.clone())),
    }
}

impl Beside {
    pub fn listed(found: Discovered, siblings: Arc<Siblings>, apps: Arc<Apps>) -> Listed {
        let (name, branch) = (found.name.clone(), found.branch.clone());
        Listed { name, branch, host: Arc::new(Self::of(found, siblings, apps)) }
    }

    fn of(found: Discovered, siblings: Arc<Siblings>, apps: Arc<Apps>) -> Self {
        let project = on_disk(&found);
        let Discovered { name, root, .. } = found;
        Self { root, project, name, siblings, apps, tokens: Mutex::default() }
    }

    fn here(&self) -> Result<&LocalProject> {
        self.project.as_ref().ok_or_else(|| {
            Error::NotFound(format!(
                "the store of {} is on a server, which has a Workbench of its own",
                self.name
            ))
        })
    }

    /// The project and its store. Nothing here makes a store, which only a `tl` command of its user does.
    fn known(&self) -> Result<(&LocalProject, StoreId)> {
        let project = self.here()?;
        let known = store::place(project)?.known()?;
        let missing =
            || Error::NotFound(format!("{} has no store yet, run a tl command there first", self.name));
        Ok((project, known.ok_or_else(missing)?))
    }

    fn tokens(&self) -> std::sync::MutexGuard<'_, VecDeque<Limited>> {
        self.tokens.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A token of the project for `principal` that allows `access`. Only those who need the same one wait for it.
    async fn token(
        &self,
        project: &LocalProject,
        id: &StoreId,
        principal: &str,
        access: &Access,
    ) -> Result<String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs();
        let made = place(&mut self.tokens(), principal, access, id, now);
        let make = || async {
            let (store, until) = (of(project).await?, end(access, now + DAY));
            let limited = Access { expires_at_s: Some(until), ..access.clone() };
            let name = format!("workbench:{principal}");
            let (_, token) = registry(&store, None)?.create(&store.id, &name, limited).await?;
            tokio::time::sleep(FRESH).await;
            Ok::<_, Error>((token, until))
        };
        Ok(made.get_or_try_init(make).await?.0.clone())
    }
}

#[async_trait]
impl Neighbour for Beside {
    fn store(&self) -> Result<Presence> {
        let Some(project) = &self.project else { return Ok(Presence::Hosted) };
        let known = store::place(project)?.known()?;
        Ok(known.map_or(Presence::Empty, Presence::Here))
    }

    async fn dependencies(&self, visible: &Set<String>) -> Result<Vec<Dependency>> {
        let (root, siblings, visible) = (self.root.clone(), self.siblings.clone(), visible.clone());
        blocking(move || siblings.of_checkout(&root, &visible)).await
    }

    async fn answer(&self, _caller: &Caller, operation: Operation) -> Result<Option<Vec<Reply>>> {
        let reply = match operation {
            Operation::Program(program) => {
                Reply::Program(self.apps.change(self.here()?, &self.name, program).await?)
            }
            Operation::Remove(asked) => Reply::Removal(
                removal::answer(self.here()?, &self.name, &asked, None, &self.apps).await?.map(Box::new),
            ),
            _ => return Ok(None),
        };
        Ok(Some(vec![reply]))
    }

    async fn look(&self) -> Result<tl_server::Project> {
        let (local, _) = self.known()?;
        let project = Arc::new(Project::open(&local.root, of(local).await?, Setup::local(&local.root)?)?);
        served(&project, self.name.clone(), local.branch.clone(), self.siblings.clone(), None)
    }

    async fn owner(&self, principal: &str, access: &Access) -> Result<Owner> {
        let (project, id) = self.known()?;
        let owner = owner::neighbour(project, &id).await?;
        if *access == Access::everything() {
            return Ok(owner);
        }
        Ok(Owner { token: self.token(project, &id, principal, access).await?, ..owner })
    }

    fn rejected(&self, token: &str) {
        self.tokens().retain(|known| known.made.get().is_none_or(|(made, _)| made != token));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asks(
        tokens: &mut VecDeque<Limited>,
        who: &str,
        access: &Access,
        now: u64,
    ) -> Arc<OnceCell<(String, u64)>> {
        place(tokens, who, access, &StoreId("a".into()), now)
    }

    #[test]
    fn callers_who_take_turns_keep_tokens_of_their_own() {
        let (mut tokens, access) = (VecDeque::new(), Access::preset("viewer").unwrap());
        for who in ["ann", "bob"] {
            asks(&mut tokens, who, &access, 0).set((who.into(), DAY)).unwrap();
        }
        for who in ["ann", "bob", "ann"] {
            assert_eq!(
                asks(&mut tokens, who, &access, 1).get().unwrap().0,
                who,
                "the same rights, but not the same one"
            );
        }
        assert!(asks(&mut tokens, "ann", &Access::default(), 1).get().is_none(), "other rights");
        assert!(asks(&mut tokens, "ann", &access, DAY / 2 + 1).get().is_none(), "it ends soon");
        for who in 0..2 * TOKENS {
            asks(&mut tokens, &who.to_string(), &access, 1);
        }
        assert_eq!(tokens.len(), TOKENS);
        let kept = asks(&mut tokens, "15", &access, 1);
        kept.set(("t".into(), DAY)).unwrap();
        assert!(place(&mut tokens, "15", &access, &StoreId("b".into()), 1).get().is_none(), "another store");
    }

    #[test]
    fn a_token_ends_with_what_its_caller_has() {
        let short = Access { expires_at_s: Some(100), ..Access::default() };
        assert_eq!((end(&short, DAY), end(&Access::default(), DAY)), (100, DAY));
        assert_eq!(end(&Access { expires_at_s: Some(2 * DAY), ..Access::default() }, DAY), DAY);
        let mut tokens = VecDeque::new();
        asks(&mut tokens, "ann", &short, 0).set(("t".into(), 100)).unwrap();
        assert!(asks(&mut tokens, "ann", &short, 99).get().is_some(), "no other would last longer");
        assert!(asks(&mut tokens, "ann", &short, 100).get().is_none());
    }

    #[test]
    fn a_token_that_the_owner_does_not_know_is_not_used_again() {
        let (root, branch) = ("/p".into(), "main".into());
        let found = Discovered { name: "p".into(), root, store: None, bucket: None, branch };
        let (siblings, apps) = (Siblings::new(Vec::new()), Apps::new([127, 0, 0, 1].into()));
        let beside = Beside::of(found, siblings, apps);
        for who in ["ann", "bob"] {
            asks(&mut beside.tokens(), who, &Access::default(), 0).set((who.into(), DAY)).unwrap();
        }
        beside.rejected("ann");
        let known = |who| asks(&mut beside.tokens(), who, &Access::default(), 0).get().is_some();
        assert_eq!((known("ann"), known("bob")), (false, true));
    }
}
