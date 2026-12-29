//! Data that moves between stores, or is made for others to read.
use serde_json::json;
use tl_client::{Transfer, Transferred};
use tl_core::{Result, invalid};

use crate::{
    args::{FetchArgs, ShareArgs},
    output::either,
    place::{Peer, Place, Share},
};

/// The store that `alias:project` or an address names. Its credential is looked up where it is used.
fn peer(remote: &str) -> Result<Peer> {
    if remote.contains("://") {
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
        crate::auth::project_at(remote)?;
        let last = url.path_segments().and_then(|mut path| path.next_back()).unwrap_or_default();
        let name = [url.host_str().unwrap_or_default(), last].join("-");
        let name =
            name.trim_matches('-').replace(|c: char| !c.is_ascii_alphanumeric() && !"-_.".contains(c), "-");
        if name.is_empty() {
            return Err(invalid("the address names no store"));
        }
        return Ok(Peer { name, url: remote.to_owned() });
    }
    match remote.split_once(':') {
        Some((alias, project)) if tl_run::remote_name(remote) => {
            let url = crate::auth::remote(alias)?.url;
            Ok(Peer { name: format!("{alias}-{project}"), url: format!("{url}/{project}") })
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
    moved(&format!("remote:{}/{}", peer.name, from.source), &done, json)
}

pub(crate) async fn pull(place: &dyn Place, from: &FetchArgs, slice: Option<&str>, json: bool) -> Result<u8> {
    let peer = peer(&from.remote)?;
    let done = place.transfer(Transfer::Pull, &peer, &from.source, slice).await?;
    moved(&from.source, &done, json)
}

/// `named` is `--branch`, which says what the branch is called over there.
pub(crate) async fn push(
    place: &dyn Place,
    source: String,
    named: Option<&str>,
    to: &str,
    json: bool,
) -> Result<u8> {
    if source.contains(':') {
        return Err(invalid("push a branch of the selected store: pull a fetched one first"));
    }
    if named.is_some_and(|named| named != source) {
        return Err(invalid(format!(
            "a branch keeps its name when it is pushed: {source} cannot become another"
        )));
    }
    let done = place.transfer(Transfer::Push, &peer(to)?, &source, None).await?;
    moved(&source, &done, json)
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
    assert_eq!(peer("s3://bucket/a/b").unwrap().name, "bucket-b");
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
