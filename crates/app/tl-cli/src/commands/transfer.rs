//! Data that moves between stores, or is made for others to read.
use std::sync::Arc;

use serde_json::json;
use tl_api::BranchChange;
use tl_client::{Transfer, Transferred};
use tl_core::{Result, digest, invalid, runtime};

use crate::{
    LocalHost,
    args::{FetchArgs, ShareArgs},
    output::either,
    place::{Peer, Place, Share},
    settings::{Location, selected},
};

/// Longest readable part of a remote's name, which goes into a ref together with a branch.
const MAX_READABLE: usize = 100;

/// A name for the store at `address`, made of these parts. If they do not show in it exactly, a hash of the
/// address keeps it apart from the names of other stores.
fn name_of(parts: &[&str], address: &str) -> String {
    let plain = |part: &&str| {
        !part.is_empty()
            && !part.contains("..")
            && part.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"_.".contains(&byte))
    };
    let name = parts.join("-");
    if parts.iter().all(plain) && name.len() <= MAX_READABLE {
        return name;
    }
    let kept = |c: char| if c.is_ascii_alphanumeric() || "-_.".contains(c) { c } else { '-' };
    let name: String = name.chars().map(kept).take(MAX_READABLE).collect();
    format!("{}-{}", name.replace("..", "-").trim_matches(['-', '.']), &digest("remote-v1", [address])[..12])
}

/// The store that `alias:project` or an address names. Its credential is looked up where it is used.
fn peer(remote: &str) -> Result<Peer> {
    if remote.contains("://") {
        crate::auth::project_at(remote)?;
        // A name goes into a ref, and an address may not hold a password that would then be printed.
        let remote = remote.strip_suffix('/').unwrap_or(remote);
        let url = url::Url::parse(remote).map_err(|_| invalid("invalid address of a store"))?;
        let plain = url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none();
        if !plain {
            return Err(invalid("expected the address of a store without a login, query or fragment in it"));
        }
        let host = url.host_str().unwrap_or_default();
        let port = url.port().map(|port| port.to_string());
        let path = url.path().trim_start_matches('/');
        if host.is_empty() && path.is_empty() {
            return Err(invalid("the address names no store"));
        }
        // No scheme has a dot, so a host with one can only be that of an `https` address.
        let scheme = Some(url.scheme()).filter(|scheme| *scheme != "https" || !host.contains('.'));
        let host = Some(host).filter(|host| !host.is_empty());
        let mut parts: Vec<&str> = scheme.into_iter().chain(host).chain(port.as_deref()).collect();
        parts.extend(path.split('/').filter(|_| !path.is_empty()));
        return Ok(Peer { name: name_of(&parts, remote), url: remote.to_owned() });
    }
    match remote.split_once(':') {
        Some((alias, project)) if tl_run::remote_name(remote) => {
            let url = crate::auth::remote(alias)?.url;
            Ok(Peer { name: name_of(&[alias, project], remote), url: format!("{url}/{project}") })
        }
        _ => Err(invalid("expected alias:project of a saved login, or the address of a store")),
    }
}

fn moved(branch: &str, done: &Transferred, json: bool) -> Result<u8> {
    let value = json!({ "branch": branch, "commit": done.commit, "objects_copied": done.objects_copied });
    either(json, &value, format_args!("{branch}  {}", done.commit))
}

pub(crate) async fn fetch(place: &dyn Place, from: &FetchArgs, json: bool) -> Result<u8> {
    let peer = peer(&from.remote)?;
    let done = place.transfer(Transfer::Fetch, &peer, &from.source, None).await?;
    let reference = format!("remote:{}/{}", peer.name, from.source);
    let value = json!({
        "branch": from.source,
        "reference": reference,
        "commit": done.commit,
        "git": done.git,
        "objects_copied": done.objects_copied,
    });
    either(json, &value, format_args!("{reference}  {}", done.commit))
}

pub(crate) async fn pull(place: &dyn Place, from: &FetchArgs, slice: Option<&str>, json: bool) -> Result<u8> {
    let peer = peer(&from.remote)?;
    let done = place.transfer(Transfer::Pull, &peer, &from.source, slice).await?;
    moved(&from.source, &done, json)
}

/// The parts of `alias:project/branch`.
fn qualified(source: &str) -> Result<(&str, &str)> {
    if source.starts_with("remote:") {
        return Err(invalid(
            "a fetched branch has no data of its own: name its store as alias:project/branch",
        ));
    }
    match source.split_once('/') {
        Some((store, branch)) if tl_run::remote_name(store) && !branch.is_empty() => {
            tl_core::repo_path(branch)?;
            Ok((store, branch))
        }
        _ => Err(invalid("expected a branch, or alias:project/branch of a saved login")),
    }
}

/// Where a push goes.
struct Route<'a> {
    branch: &'a str,
    /// What the branch is called over there.
    target: &'a str,
    there: Peer,
    /// Both are in one store.
    within: bool,
}

impl<'a> Route<'a> {
    /// `named` is `--branch`.
    fn new(from: &Location, branch: &'a str, named: Option<&'a str>, to: &str) -> Result<Self> {
        let (target, there) = (named.unwrap_or(branch), peer(to)?);
        let from = match from {
            Location::Remote { alias, project } => Some(peer(&format!("{alias}:{project}"))?),
            Location::Local(_) => None,
        };
        let within = from.is_some_and(|from| from.url == there.url);
        if within && target == branch {
            return Err(invalid(format!("{to} has {branch} already: name another branch with --branch")));
        }
        if !within && target != branch {
            return Err(invalid(format!(
                "a branch keeps its name when it is pushed to another store: {branch} cannot become {target} there"
            )));
        }
        Ok(Self { branch, target, there, within })
    }

    async fn send(self, place: &dyn Place, json: bool) -> Result<u8> {
        let Self { branch, target, there, within } = self;
        if !within {
            let done = place.transfer(Transfer::Push, &there, branch, None).await?;
            return moved(branch, &done, json);
        }
        // There is nothing to copy.
        let commit = place.change_branch(target, BranchChange::FastForward(branch.to_owned())).await?;
        let commit = commit.ok_or_else(|| runtime(format!("{target} has no version")))?;
        let value = json!({ "branch": target, "commit": commit, "objects_copied": 0 });
        either(json, &value, format_args!("{target}  {commit}"))
    }
}

/// Push a branch of the selected store.
pub(crate) async fn push(
    place: &dyn Place,
    location: &Location,
    branch: &str,
    named: Option<&str>,
    to: &str,
    json: bool,
) -> Result<u8> {
    Route::new(location, branch, named, to)?.send(place, json).await
}

/// Push `alias:project/branch`, which has nothing to do with the selected store.
pub(crate) async fn push_from(
    host: &Arc<dyn LocalHost>,
    source: &str,
    named: Option<String>,
    to: &str,
    json: bool,
) -> Result<u8> {
    let (store, branch) = qualified(source)?;
    let selected = selected(Some(store.to_owned()), named.clone())?;
    let route = Route::new(&selected.location, branch, named.as_deref(), to)?;
    let place = crate::place::open(&selected, host).await?;
    route.send(place.as_ref(), json).await
}

/// `at` is the selected branch.
pub(crate) async fn share(place: &dyn Place, args: ShareArgs, at: String, json: bool) -> Result<u8> {
    let ShareArgs { table, id, reference, filter, columns } = args;
    match (table.as_str(), id) {
        ("revoke", Some(id)) if reference.is_none() && filter.is_none() && columns.is_empty() => {
            return revoke(place, &id, json).await;
        }
        ("revoke", _) | (_, Some(_)) => return Err(invalid("expected share TABLE or share revoke ID")),
        _ => {}
    }
    let share = Share { table, at: reference.unwrap_or(at), columns, filter };
    let made = place.share(share).await?;
    either(json, &made, &made.share_id)
}

pub(crate) async fn revoke(place: &dyn Place, id: &str, json: bool) -> Result<u8> {
    let revoked = place.revoke_share(id).await?;
    let text = if revoked { "Revoked" } else { "No such share" };
    either(json, &json!({ "revoked": revoked }), text)?;
    Ok(u8::from(!revoked))
}

pub(crate) async fn migrate(place: &dyn Place, to: &str, json: bool) -> Result<u8> {
    let done = place.migrate_refs(to).await?;
    let text = format!("{} -> {}  {} refs", done.from, done.to, done.refs_copied);
    either(json, &done, text)
}

#[test]
fn an_address_names_its_store() {
    let found = peer("https://tl.example.com/audio/").unwrap();
    assert_eq!(
        (found.name.as_str(), found.url.as_str()),
        ("tl.example.com-audio", "https://tl.example.com/audio")
    );
    let name = |address: &str| peer(address).unwrap().name;
    assert_eq!(name("s3://bucket/a/b"), "s3-bucket-a-b");
    assert_eq!(name("https://tl.example.com:8443/audio"), "tl.example.com-8443-audio");
    assert_eq!(name("http://127.0.0.1:7750/audio"), "http-127.0.0.1-7750-audio");
    assert_eq!(peer("file:///srv/stores/a").unwrap().url, "file:///srv/stores/a");
    for wrong in [
        "https://user:pass@host/x",
        "https://me@host/x",
        "https://host",
        "https://host/",
        "https://host/a/b",
        "https://host/a//",
        "https://host/a/../b",
        "https://host/a?token=x",
        "s3://bucket/a#b",
        "audio",
        "://",
        "a:b:c",
        "",
    ] {
        assert!(peer(wrong).is_err(), "{wrong}");
    }
}

#[test]
fn different_stores_have_different_names() {
    let long = format!("file:///{}/", "x".repeat(300));
    let addresses = [
        "https://tl.example.com/audio",
        "https://tl.example.com:8443/audio",
        "http://localhost:1/audio",
        "http://localhost:2/audio",
        "http://localhost/audio",
        "https://localhost/audio",
        "s3://bucket/a/b",
        "s3://bucket/c/b",
        "s3://bucket/a-b",
        "s3://bucket/a//b",
        "s3://bucket-a/b",
        "s3://bucket/a%2Fb",
        "s3://bucket/a..b",
        "file:///bucket/a/b",
        &format!("{long}a"),
        &format!("{long}b"),
    ];
    let mut names: Vec<_> = addresses.iter().map(|address| peer(address).unwrap().name).collect();
    // Two pairs of a login and a project that look alike.
    names.extend([(["a-b", "c"], "a-b:c"), (["a", "b-c"], "a:b-c")].map(|(parts, at)| name_of(&parts, at)));
    for name in &names {
        assert!(name.len() < 120 && !name.contains([':', '/']) && !name.contains(".."), "{name}");
    }
    let different: std::collections::BTreeSet<_> = names.iter().collect();
    assert_eq!(different.len(), names.len(), "{names:?}");
}

#[test]
fn the_source_of_a_push_may_name_its_store() {
    assert_eq!(qualified("default:demo/exp/hosted").unwrap(), ("default:demo", "exp/hosted"));
    for wrong in
        ["remote:default-demo/main", "default:demo", "default:demo/", "default:/main", "a:b:c/x", "a:b/../x"]
    {
        assert!(qualified(wrong).is_err(), "{wrong}");
    }
}
