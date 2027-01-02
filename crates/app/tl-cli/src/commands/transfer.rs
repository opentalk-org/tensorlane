//! Data that moves between stores, or is made for others to read.
use std::sync::Arc;

use serde_json::json;
use tl_api::BranchChange;
use tl_client::{Transfer, Transferred};
use tl_core::{Result, digest, invalid, runtime};

use crate::{
    Endpoint, LocalHost,
    args::{FetchArgs, ShareArgs},
    output::either,
    place::{Peer, Place, Share},
    settings::{Location, Selected, selected},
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

/// The store of a bucket profile.
fn bucket(name: &str) -> Peer {
    Peer { name: name_of(&["bucket", name], &format!("bucket:{name}")), url: format!("bucket://{name}") }
}

/// The project `alias:project`, which a server has at `url`.
fn hosted(alias: &str, project: &str, url: &str) -> Peer {
    let name = name_of(&[alias, project], &format!("{alias}:{project}"));
    Peer { name, url: format!("{url}/{project}") }
}

/// The store that `alias:project`, `bucket:<name>` or an address names. Its credential is looked up where it is used.
fn peer(remote: &str) -> Result<Peer> {
    // Both spellings are one store. The parser of addresses would not keep every name as it is.
    if let Some((scheme, name)) = remote.split_once("://")
        && scheme.eq_ignore_ascii_case("bucket")
    {
        crate::settings::bucket_profile(name)?;
        return Ok(bucket(name));
    }
    if remote.contains("://") {
        let project = crate::auth::project_at(remote)?.map(|(server, project)| format!("{server}/{project}"));
        let remote = project.as_deref().unwrap_or(remote);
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
    match Location::parse(remote.to_owned(), None) {
        Ok(Location::Remote { alias, project }) => {
            Ok(hosted(&alias, &project, &crate::auth::remote(&alias)?.url))
        }
        Ok(Location::Bucket(name)) => Ok(bucket(&name)),
        Ok(Location::Local(_)) | Err(_) => Err(invalid(
            "expected alias:project of a saved login, bucket:<name> of a bucket profile, or the address of a store",
        )),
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

/// The parts of `alias:project/branch` or `bucket:<name>/branch`.
fn qualified(source: &str) -> Result<(&str, &str)> {
    if source.starts_with("remote:") {
        return Err(invalid(
            "a fetched branch has no data of its own: name its store as alias:project/branch or bucket:<name>/branch",
        ));
    }
    let elsewhere = |store: &str| {
        let found = Location::parse(store.to_owned(), None);
        matches!(found, Ok(Location::Remote { .. } | Location::Bucket(_)))
    };
    match source.split_once('/') {
        Some((store, branch)) if elsewhere(store) && !branch.is_empty() => {
            tl_core::repo_path(branch)?;
            Ok((store, branch))
        }
        _ => Err(invalid("expected a branch, alias:project/branch of a saved login or bucket:<name>/branch")),
    }
}

/// Where a push goes.
struct Route<'a> {
    branch: &'a str,
    /// What the branch is called over there.
    target: &'a str,
    /// The store that it comes from, unless that is a directory.
    from: Option<Peer>,
    /// For a source on a server.
    login: Option<Endpoint>,
    there: Peer,
    /// Both are in one store.
    within: bool,
    /// The query whose rows go there instead of the whole branch.
    slice: Option<&'a str>,
}

impl<'a> Route<'a> {
    /// `named` is `--branch`.
    fn new(
        from: &Location,
        branch: &'a str,
        named: Option<&'a str>,
        to: &str,
        slice: Option<&'a str>,
    ) -> Result<Self> {
        let (target, there) = (named.unwrap_or(branch), peer(to)?);
        let login = match from {
            Location::Remote { alias, project } => Some(crate::auth::project(alias, project)?),
            _ => None,
        };
        let from = match (from, &login) {
            (Location::Remote { alias, project }, Some(login)) => Some(hosted(alias, project, &login.url)),
            (Location::Bucket(name), _) => Some(bucket(name)),
            _ => None,
        };
        let within = from.as_ref().is_some_and(|from| from.url == there.url);
        if within && slice.is_some() {
            return Err(invalid("cannot use --slice within the same store"));
        }
        if within && target == branch {
            return Err(invalid(format!(
                "the store has {branch} already: name another branch with --branch"
            )));
        }
        if !within && target != branch {
            return Err(invalid(format!(
                "a branch keeps its name when it is pushed to another store: {branch} cannot become {target} there"
            )));
        }
        Ok(Self { branch, target, from, login, there, within, slice })
    }

    async fn send(self, selected: &Selected, host: &Arc<dyn LocalHost>, json: bool) -> Result<u8> {
        let Self { branch, target, from, login, there, within, slice } = self;
        if let (Some(from), Some(login), false) = (from, &login, within || there.served()) {
            // The server must not have the credentials of the other store, so that one takes the branch from here.
            let sink = host.open_existing(&selected.root, &there.url, Some(login)).await?;
            return moved(branch, &sink.transfer(Transfer::Pull, &from, branch, slice).await?, json);
        }
        let place = crate::place::open(selected, host).await?;
        if !within {
            let done = place.transfer(Transfer::Push, &there, branch, slice).await?;
            return moved(branch, &done, json);
        }
        // There is nothing to copy.
        let commit = place.change_branch(target, BranchChange::FastForward(branch.to_owned())).await?;
        let commit = commit.ok_or_else(|| runtime(format!("{target} has no version")))?;
        let value = json!({ "branch": target, "commit": commit, "objects_copied": 0 });
        either(json, &value, format_args!("{target}  {commit}"))
    }
}

/// Push a branch of the selected store, or the rows that `slice` selects from it. A source `alias:project/branch` or
/// `bucket:<name>/branch` selects its own store.
pub(crate) async fn push(
    host: &Arc<dyn LocalHost>,
    (store, named): (Option<String>, Option<String>),
    source: Option<String>,
    to: &str,
    slice: Option<&str>,
    json: bool,
) -> Result<u8> {
    let (store, source) = match source.as_deref().filter(|source| source.contains(':')) {
        Some(source) => {
            let (own, branch) = qualified(source)?;
            if store.is_some_and(|store| store != own) {
                return Err(invalid(
                    "cannot name two source stores: use either --store or a qualified source branch",
                ));
            }
            (Some(own.to_owned()), Some(branch.to_owned()))
        }
        None => (store, source),
    };
    let selected = selected(store, named.clone())?;
    let branch = source.unwrap_or_else(|| selected.branch());
    let route = Route::new(&selected.location, &branch, named.as_deref(), to, slice)?;
    route.send(&selected, host, json).await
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
    assert_eq!(peer("HTTPS://TL.example.com:443/audio/").unwrap(), found);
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
        "bucket:",
        "bucket:a/b",
        "bucket:..",
        "bucket://",
        "bucket://a/",
        "bucket://a/b",
        "bucket://me@a",
        "bucket://a:1",
        "bucket://a?x=1",
        "bucket://a#x",
        "bucket://bucket://a",
        "bucket://bucket:a",
        "bucket://https://example.com/p",
        "BUCKET://a/b",
        "",
    ] {
        assert!(peer(wrong).is_err(), "{wrong}");
    }
}

#[test]
fn a_bucket_profile_keeps_its_exact_name() {
    for text in ["bucket:MyR2", "bucket://MyR2", "BUCKET://MyR2"] {
        let found = peer(text).unwrap();
        assert_eq!((found.name.as_str(), found.url.as_str()), ("bucket-MyR2", "bucket://MyR2"));
    }
    assert_ne!(peer("bucket:a-b").unwrap().name, peer("bucket:a_b").unwrap().name);
}

#[test]
fn a_push_within_one_store_moves_a_branch_and_takes_no_slice() {
    let from = Location::Bucket("a".into());
    let route = |to: &str, named, slice| Route::new(&from, "main", named, to, slice);
    let refused = |to: &str, named, slice| route(to, named, slice).err().unwrap().to_string();
    for to in ["bucket:a", "bucket://a", "Bucket://a"] {
        assert!(route(to, Some("stage"), None).unwrap().within);
        for named in [None, Some("stage")] {
            assert!(refused(to, named, Some("SELECT 1")).contains("--slice"));
        }
        assert!(refused(to, None, None).contains("has main already"));
    }
    let other = route("bucket:b", None, Some("SELECT 1")).unwrap();
    assert_eq!((other.within, other.slice), (false, Some("SELECT 1")));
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
    assert_eq!(qualified("bucket:personal/exp/a").unwrap(), ("bucket:personal", "exp/a"));
    for wrong in ["bucket:personal", "bucket:personal/", "bucket:/main", "bucket:../main", "bucket:a/../x"] {
        assert!(qualified(wrong).is_err(), "{wrong}");
    }
    for wrong in
        ["remote:default-demo/main", "default:demo", "default:demo/", "default:/main", "a:b:c/x", "a:b/../x"]
    {
        assert!(qualified(wrong).is_err(), "{wrong}");
    }
}
