//! `tl code`: list, print or extract the archived code of a version.
use std::io::{self, Write};

use serde_json::{Value, json};
use tl_core::{Error, Result, invalid, runtime};
use tl_run::GitRevision;

use crate::{
    args::CodeArgs,
    extract::{self, Destination},
    output::{Reader, either, emit},
    place::{MAX_FILE, Place, Revised, plain, version},
    source::blocking,
};

/// Most bytes of a file in an answer as JSON, which stays in memory.
const MAX_JSON: u64 = 256 << 20;

/// What a branch, tag, commit or run stands for, and the branch or tag to read it by. Runs are looked up on the
/// branch `on`.
async fn find<'a>(place: &dyn Place, reference: &'a str, on: &'a str) -> Result<(Revised, &'a str)> {
    let unknown = match place.version(reference).await {
        Err(Error::NotFound(_)) => Error::NotFound(format!(
            "no branch, tag or commit {reference}, and no such run on {on} (see --branch)"
        )),
        // A token for some branches does not learn whether others exist, but this may be a run of its own.
        Err(denied @ Error::PermissionDenied(_)) => denied,
        found => {
            let found = found?;
            let exact = found.commit.as_deref() == Some(reference);
            return Ok((found, if exact { on } else { reference }));
        }
    };
    let info = match place.run_info(Some(reference)).await {
        // The name of a branch may be none that a run could have.
        Err(Error::NotFound(_) | Error::Definition(_) | Error::PermissionDenied(_)) => return Err(unknown),
        found => found?,
    };
    let found = match version(&info).ok() {
        // A run that found everything done has only the version of an earlier one.
        Some(commit) if info.git_sha.is_empty() => match place.version(commit).await {
            // A token for some branches reads no version by its ID, but this may be the newest of its branch.
            Err(denied @ Error::PermissionDenied(_)) => {
                let newest = place.version(on).await?;
                if newest.commit.as_ref() == Some(commit) { Ok(newest) } else { Err(denied) }
            }
            found => found,
        },
        commit => {
            Ok(Revised { commit: commit.cloned(), run_id: info.progress.run.clone(), git_sha: info.git_sha })
        }
    };
    Ok((found?, on))
}

/// `branch` is the selected one.
pub(crate) async fn code(place: &dyn Place, branch: String, args: CodeArgs, json: bool) -> Result<u8> {
    let CodeArgs { reference, path, out } = args;
    path.as_deref().map(plain).transpose()?;
    // Fail before anything is fetched.
    out.as_deref().map(|dir| Destination::open(dir, false)).transpose()?;
    let wanted = |file: &str| out.is_some() || path.as_deref() == Some(file);
    let reference = reference.unwrap_or_else(|| branch.clone());
    let codeless = || Error::NotFound(format!("version {reference} has no archived code"));
    let (found, name) = find(place, &reference, &branch).await?;
    if found.git_sha.is_empty() {
        return Err(codeless());
    }
    let sha = GitRevision::parse(&found.git_sha)?;
    let code = place.code(&found, name, &wanted).await?.ok_or_else(codeless)?;
    if let Some(missing) = &code.missing {
        eprintln!("warning: {missing}");
    }
    let print = |mut fields: Value| {
        fields["reference"] = json!(reference);
        fields["commit"] = json!(found.commit);
        fields["run_id"] = json!(found.run_id);
        fields["git_sha"] = json!(found.git_sha);
        either(true, &fields, "")
    };
    if let Some(path) = path {
        if !code.files.contains_key(&path) {
            return Err(Error::NotFound(format!("version {reference} has no file {path}")));
        }
        if !json {
            let copied = blocking(move || {
                let mut out = Reader::new(io::stdout().lock());
                code.copy(&path, MAX_FILE, &mut out)?;
                out.flush().map_err(runtime)
            });
            return copied.await.map(|()| 0);
        }
        let (path, bytes) = blocking(move || {
            let mut bytes = Vec::new();
            code.copy(&path, MAX_JSON, &mut bytes).map(|()| (path, bytes))
        })
        .await?;
        let text = String::from_utf8(bytes);
        let text = text.map_err(|_| invalid(format!("{path} is not UTF-8, which JSON cannot hold")))?;
        return print(json!({ "path": path, "content": text }));
    }
    let Some(dir) = out else {
        if json {
            return print(json!({ "files": code.files.keys().collect::<Vec<_>>() }));
        }
        // One line for each file, whatever its name has in it.
        emit(|out| {
            code.files.keys().try_for_each(|path| match path.contains(char::is_control) {
                true => writeln!(out, "{path:?}"),
                false => writeln!(out, "{path}"),
            })
        })?;
        return Ok(0);
    };
    let shown = dir.display().to_string();
    let files = blocking(move || {
        let to = Destination::open(&dir, true)?.ok_or_else(|| runtime("the directory is gone"))?;
        let mut files = code.files.iter();
        let done = files.try_for_each(|(path, run)| code.copy(path, MAX_FILE, &mut to.create(path, *run)?));
        let partly = |error: Error| error.context(&format!("{} has only some files", extract::name(&dir)));
        done.map_err(partly)?;
        Ok(code.files)
    })
    .await?;
    if json {
        return print(json!({ "dir": shown, "files": files.keys().collect::<Vec<_>>() }));
    }
    either(false, &(), format!("Extracted {} files ({}) to {shown}", files.len(), &sha.as_str()[..12]))
}
