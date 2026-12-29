//! Calls of actors. A session is nothing but a sealed name that the client sends back, so its next call may
//! reach any replica. The state of the actor is in the store.
use bytes::Bytes;
use futures::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tl_api::{Access, OpenActor, Permission, Source};
use tl_core::{Error, Map, Result, Set, digest, invalid, runtime};
use tl_engine::ActorInvoke;
use tl_graph::ActorId;
use tl_run::{Caller, GitRun, Scope};

use super::Task;
use crate::http::{Answer, record};
use crate::registry::now_s;
use crate::sealing::{hex, unhex};

const PURPOSE: &str = "actor-session";
/// How long a session waits for its next call.
const IDLE_S: u64 = 3600;

/// What a client may call next. It cannot read or change this.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Session {
    principal: String,
    branch: String,
    name: String,
    actor: ActorId,
    lifetime: String,
    /// Methods, and whether they yield their results one by one.
    methods: Map<String, bool>,
    /// Names of the secrets that the actor declares.
    secrets: Set<String>,
    /// The project never ran this code, which could give the secrets away.
    new_code: bool,
    expires_at_s: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
enum Step {
    Call {
        method: String,
        #[serde(default)]
        args: Vec<Box<RawValue>>,
        #[serde(default)]
        kwargs: Map<String, Box<RawValue>>,
        #[serde(default)]
        input: Option<String>,
    },
    Close,
}

/// The type and the message of a Python exception.
pub fn raised(message: &str) -> (&str, &str) {
    let word = |text: &str| {
        !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"_.".contains(&byte))
    };
    message.split_once(": ").filter(|(kind, _)| word(kind)).unwrap_or(("Exception", message))
}

/// The actor called `name`, or the only one whose name ends with it.
pub fn named_actor<'a>(actors: &'a Map<String, ActorId>, name: &str) -> Result<(&'a String, &'a ActorId)> {
    if let Some(found) = actors.get_key_value(name) {
        return Ok(found);
    }
    let suffix = format!(":{name}");
    let mut found = actors.iter().filter(|(full, _)| full.ends_with(&suffix));
    match (found.next(), found.next()) {
        (Some(only), None) => Ok(only),
        (None, _) => Err(Error::NotFound(format!("no actor {name}"))),
        (Some((one, _)), Some((other, _))) => {
            Err(invalid(format!("{name} is ambiguous, name {one} or {other}")))
        }
    }
}

/// The actor that a token means by `name`. It learns nothing about those that it may not call.
fn callable<'a>(
    actors: &'a Map<String, ActorId>,
    access: &Access,
    name: &str,
) -> Result<(&'a String, &'a ActorId)> {
    let may = |name: &str| access.require(Permission::Call, Some(name));
    let known = actors.iter().filter(|(name, _)| may(name).is_ok());
    let known = known.map(|(name, id)| (name.clone(), id.clone())).collect();
    match named_actor(&known, name) {
        Ok((name, _)) => named_actor(actors, name),
        Err(Error::NotFound(missing)) => Err(may(name).err().unwrap_or(Error::NotFound(missing))),
        Err(error) => Err(error),
    }
}

impl Task {
    /// Whether the token may bring code of its own, and hand these secrets to it.
    fn may_run_new(&self, caller: &Caller, secrets: &Set<String>) -> Result<()> {
        self.entry.access.require(Permission::Code, None)?;
        secrets.iter().try_for_each(|name| caller.scope.secret(name))
    }

    pub(super) fn seal(&self, session: &Session) -> Result<Vec<u8>> {
        let store = &self.entry.project.store.0;
        let sealed = self.server.kek.seal(PURPOSE, store, &serde_json::to_vec(session).map_err(runtime)?)?;
        record("Continue", &hex(&sealed))
    }

    pub(super) async fn open_actor(&self, caller: &Caller, open: OpenActor<Source>) -> Result<Answer> {
        let project = &self.entry.project;
        if open.lifetime.is_empty() || open.lifetime.len() > 256 {
            return Err(invalid("a lifetime has a name of up to 256 bytes"));
        }
        let branch = open.branch.unwrap_or_else(|| project.branch.clone());
        self.entry.access.branch(&branch)?;
        self.check_source(caller, &open.source).await?;
        let frozen = project.sources.freeze(&branch, &open.source, &Map::new()).await?;
        let missing = || Error::NotFound(format!("no actor {}", open.name));
        let (name, actor) = callable(&frozen.compilation.names.actors, &self.entry.access, &open.name)?;
        let (name, actor) = (name.clone(), actor.clone());
        let methods = frozen.actors.get(&name).ok_or_else(missing)?;
        let spec = frozen.compilation.graph.actors.get(&actor).ok_or_else(missing)?;
        let secrets: Set<_> = spec.call.secret_names().into_iter().map(str::to_owned).collect();
        // Code of the project does with them what it always does. Any other could give them away.
        let new_code = match &open.source {
            Source::Current => false,
            Source::Tree(_) => true,
            Source::Recorded(commit) => {
                !project.engine.ran(caller, &branch, &GitRun::default(), Some(commit)).await?
            }
            Source::Commit(_) => {
                !project.engine.ran(caller, &branch, &frozen.held.keep().await?, None).await?
            }
        };
        if new_code {
            self.may_run_new(caller, &secrets)?;
        }
        project.vault.require(&secrets).await?;
        // Nobody else can name this lifetime, whatever they send.
        let lifetime = digest("actor-lifetime", [&caller.principal, &branch, &name, &open.lifetime]);
        let session = Session {
            principal: caller.principal.clone(),
            branch,
            name,
            actor,
            lifetime,
            secrets,
            new_code,
            methods: methods.iter().map(|(name, method)| (name.clone(), method.yields)).collect(),
            expires_at_s: now_s() + IDLE_S,
        };
        let mut said = record("Actor", &json!({ "methods": methods }))?;
        said.extend(self.seal(&session)?);
        Ok(Answer::Open(stream::iter([Ok(said.into())]).boxed()))
    }

    /// The next step of a session: a call, or its end.
    pub async fn resume(&self, body: &Bytes) -> Result<Answer> {
        let gone = || Error::NotFound("this session is over".into());
        let (id, step) = body.split_at(body.iter().position(|byte| *byte == b'\n').ok_or_else(gone)?);
        let id: String = serde_json::from_slice(id).map_err(|_| gone())?;
        let sealed = unhex(&id).ok_or_else(gone)?;
        let opened =
            self.server.kek.open(PURPOSE, &self.entry.project.store.0, &sealed).map_err(|_| gone())?;
        let mut session: Session = serde_json::from_slice(&opened).map_err(|_| gone())?;
        if session.principal != self.entry.principal || session.expires_at_s <= now_s() {
            return Err(gone());
        }
        // The token may allow less by now.
        self.entry.access.require(Permission::Call, Some(&session.name))?;
        self.entry.access.branch(&session.branch)?;
        let step = serde_json::from_slice(step).map_err(|error| invalid(format!("Continue: {error}")))?;
        let Step::Call { method, args, kwargs, input } = step else {
            return Ok(Answer::complete(Bytes::new()));
        };
        if input.as_ref().is_some_and(|field| kwargs.contains_key(field)) {
            return Err(invalid("one argument is both a value and a stream"));
        }
        let yields = session.methods.get(&method);
        let yields = *yields.ok_or_else(|| Error::NotFound(format!("the actor has no method {method}")))?;
        let caller = self.caller_of(&session);
        if session.new_code {
            self.may_run_new(&caller, &session.secrets)?;
        }
        // Read again for each call, so that a replaced value and its old states are gone at once.
        let vault = &self.entry.project.vault;
        let secrets = vault.grants(&session.secrets).await?;
        let key = (!secrets.is_empty()).then(|| vault.checkpoint_key(&session.actor, &secrets));
        let invoke = ActorInvoke {
            secrets,
            checkpoint_key: key.transpose()?,
            actor: session.actor.clone(),
            lifetime: session.lifetime.clone(),
            method,
            payload: serde_json::to_vec(&(args, kwargs)).map_err(runtime)?,
        };
        session.expires_at_s = now_s() + IDLE_S;
        if let Some(field) = input {
            return self.stream(session, caller, invoke, field);
        }
        let mut said = match self.entry.project.engine.invoke_actor(&caller, invoke).await {
            Ok(reply) => returned(&reply.payload, yields)?,
            Err(error) => exception(error)?,
        };
        said.extend(self.seal(&session)?);
        Ok(Answer::Open(stream::iter([Ok(said.into())]).boxed()))
    }

    /// The engine knows actors by their ID only, and the token named this one.
    fn caller_of(&self, session: &Session) -> Caller {
        let mut scope: Scope = self.entry.access.scope();
        if let Some(calls) = &mut scope.calls {
            calls.insert(session.actor.clone());
        }
        self.entry.caller(scope)
    }
}

/// The record of an exception in the method. Other errors stay errors.
pub(super) fn exception(error: Error) -> Result<Vec<u8>> {
    let Error::Call(message) = error else { return Err(error) };
    let (kind, message) = raised(&message);
    record("Raised", &json!({ "type": kind, "message": message }))
}

/// Records of what a call gave back.
pub(super) fn returned(payload: &[u8], yields: bool) -> Result<Vec<u8>> {
    let bad = |_| runtime("the actor returned something other than JSON");
    if !yields {
        return record("Returned", &serde_json::from_slice::<Box<RawValue>>(payload).map_err(bad)?);
    }
    let values: Vec<Box<RawValue>> = serde_json::from_slice(payload).map_err(bad)?;
    let mut said = values.iter().map(|value| record("Yield", value)).collect::<Result<Vec<_>>>()?.concat();
    said.extend(record("Returned", &Value::Null)?);
    Ok(said)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_short_name_finds_the_only_actor_that_ends_with_it() {
        let actors =
            ["a.tlane:x", "a.tlane:y", "b.tlane:y"].map(|name| (name.to_owned(), ActorId::from(name)));
        let actors = Map::from(actors);
        assert_eq!(named_actor(&actors, "x").unwrap().0, "a.tlane:x");
        assert_eq!(named_actor(&actors, "b.tlane:y").unwrap().0, "b.tlane:y");
        assert!(named_actor(&actors, "y").unwrap_err().to_string().contains("ambiguous"));
        assert!(named_actor(&actors, "z").unwrap_err().to_string().contains("no actor"));
    }

    #[test]
    fn a_token_reaches_only_its_own_actors_by_a_short_name() {
        let actors =
            ["a.tlane:x", "a.tlane:y", "b.tlane:y"].map(|name| (name.to_owned(), ActorId::from(name)));
        let actors = Map::from(actors);
        let with = |names: &[&str]| {
            let mut access = Access::default();
            names.iter().for_each(|name| access.grant(Permission::Call, Some((*name).into())));
            access
        };
        let one = with(&["a.tlane:y"]);
        assert_eq!(callable(&actors, &one, "y").unwrap().0, "a.tlane:y");
        for hidden in ["x", "a.tlane:x", "b.tlane:y", "nobody"] {
            let error = callable(&actors, &one, hidden).unwrap_err();
            assert!(matches!(error, Error::PermissionDenied(_)), "{hidden}: {error}");
        }
        let both = callable(&actors, &with(&["a.tlane:y", "b.tlane:y"]), "y").unwrap_err();
        assert!(both.to_string().contains("ambiguous"), "{both}");
        let all = Access::preset("editor").unwrap();
        assert!(matches!(callable(&actors, &all, "nobody"), Err(Error::NotFound(_))));
    }

    #[test]
    fn results_and_exceptions_become_records() {
        let text = |said: Vec<u8>| String::from_utf8(said).unwrap();
        assert_eq!(text(returned(b"[1, 2]", false).unwrap()), "{\"Returned\":[1, 2]}\n");
        let yielded = "{\"Yield\":1}\n{\"Yield\":\"a\"}\n{\"Returned\":null}\n";
        assert_eq!(text(returned(b"[1,\"a\"]", true).unwrap()), yielded);
        assert!(returned(b"1", true).is_err() && returned(b"\xff", false).is_err());
        assert_eq!(raised("ValueError: no: x"), ("ValueError", "no: x"));
        assert_eq!(raised("it took too long: 5 s"), ("Exception", "it took too long: 5 s"));
    }
}
