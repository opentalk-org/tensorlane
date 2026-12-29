//! Versions of the data and the names that keep them.
use serde_json::json;
use tl_api::{BranchChange, TagChange};
use tl_core::{Result, invalid};

use crate::{
    output::{applied, change, either, listing},
    place::Place,
};

pub(crate) async fn log(place: &dyn Place, limit: u32, json: bool) -> Result<u8> {
    listing(json, &place.log(None, limit).await?, |entry| {
        format!(
            "{}  {}  {}  {}  {}  {}",
            entry.commit, entry.git_sha, entry.run_id, entry.status, entry.completed_rows, entry.run_message
        )
    })
}

pub(crate) async fn diff(place: &dyn Place, range: &str, json: bool) -> Result<u8> {
    let sides = range.split_once("..").filter(|(before, after)| !before.is_empty() && !after.is_empty());
    let (before, after) = sides.ok_or_else(|| invalid("expected BEFORE..AFTER"))?;
    listing(json, &place.diff(before, after).await?, change)
}

/// List branches, or change one.
pub(crate) async fn branch(
    place: &dyn Place,
    changed: Option<(String, BranchChange)>,
    json: bool,
) -> Result<u8> {
    let Some((name, change)) = changed else {
        let line = |head: &tl_api::BranchHead| format!("{}  {}  {}", head.name, head.commit, head.updated_at);
        return listing(json, &place.branches().await?, line);
    };
    let commit = place.change_branch(&name, change).await?;
    let text = commit.as_ref().map_or_else(|| format!("Deleted {name}"), |id| format!("{name}  {id}"));
    either(json, &json!({ "branch": name, "commit": commit }), text)
}

pub(crate) async fn reset(place: &dyn Place, name: String, to: String, json: bool) -> Result<u8> {
    branch(place, Some((name, BranchChange::Reset(to))), json).await
}

pub(crate) async fn tag(
    place: &dyn Place,
    name: Option<String>,
    run: Option<&str>,
    delete: Option<String>,
    json: bool,
) -> Result<u8> {
    match (name, delete) {
        (Some(name), _) => place.tag(&name, run).await?,
        (None, Some(name)) => place.untag(&name).await?,
        (None, None) => {
            let (mut tags, mut after) = (Vec::new(), None);
            loop {
                let page = place.tags(after).await?;
                let Some(last) = page.entries.last() else { break };
                after = Some((page.version, last.name.clone()));
                tags.extend(page.entries);
            }
            return listing(json, &tags, |tag| format!("{}  {}  {}", tag.name, tag.commit, tag.run_id));
        }
    }
    applied(json)
}

/// Exactly one tag, for a program that has listed them.
pub(crate) async fn change_tag(
    place: &dyn Place,
    name: &str,
    commit: &str,
    change: TagChange,
    json: bool,
) -> Result<u8> {
    place.change_tag(name, commit, change).await?;
    applied(json)
}

/// `pin ls`, `pin rm ID` and `pin TARGET`.
pub(crate) async fn pin(
    place: &dyn Place,
    target: &str,
    id: Option<&str>,
    reference: Option<&str>,
    json: bool,
) -> Result<u8> {
    let pins = match (target, id, reference) {
        ("ls", None, None) => place.pins().await?,
        ("rm", Some(id), None) => return unpin(place, id, json).await,
        ("ls" | "rm", ..) | (_, Some(_), _) => return Err(invalid("expected pin ls or pin rm <id>")),
        (target, None, reference) => place.pin(target, reference).await?,
    };
    listing(json, &pins, change)
}

pub(crate) async fn unpin(place: &dyn Place, id: &str, json: bool) -> Result<u8> {
    place.unpin(id).await?;
    applied(json)
}
