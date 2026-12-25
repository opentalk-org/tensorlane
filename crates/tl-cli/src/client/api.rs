//! `tl api`: where the selected project answers HTTP, for an SDK. The rules
//! for stores, logins and starting an owner are then only here.
use super::{plan, selected};
use serde_json::json;
use tl_core::{Result, invalid};

/// The token goes to the program that started this, which is this account.
pub(crate) fn api(store: Option<String>, branch: Option<String>) -> Result<u8> {
    let (store, root, branch) = selected(store, branch)?;
    let hosted = store.to_str().and_then(|name| name.split_once(':'));
    let answer = if let Some((alias, project)) = hosted {
        let (url, token, ca) = crate::auth::endpoint(alias)?;
        // A login on this machine may say http, but a server only speaks TLS.
        let url = url.strip_prefix("http://").map_or(url.clone(), |host| format!("https://{host}"));
        json!({"url": url, "project": project, "token": token, "ca": ca, "branch": branch})
    } else {
        // An owner that answered here listens until it has been idle for a while.
        plan::submit(&store, &root, |_session| async { Ok(()) })?;
        let store = store.canonicalize().map_err(tl_core::runtime)?;
        let root = root.canonicalize().map_err(tl_core::runtime)?;
        let project = root.file_name().and_then(|name| name.to_str());
        let project = project.ok_or_else(|| invalid("the project's folder needs a name in UTF-8"))?;
        json!({"url": format!("unix:{}", store.join("api.sock").display()), "project": project, "branch": branch})
    };
    crate::tools::emit(|out| writeln!(out, "{answer}"))?;
    Ok(0)
}
