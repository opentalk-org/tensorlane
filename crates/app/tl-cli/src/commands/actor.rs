//! `tl __actor`: hold an actor of a local project open for whoever has the other end of standard input.
use std::{
    io::{self, Read},
    sync::Arc,
};

use serde_json::json;
use tl_api::{OpenActor, Source};
use tl_core::{Result, invalid, runtime};
use tokio::sync::oneshot;

use crate::{LocalHost, output::emit, settings::Selected};

/// `N` for a new lifetime or `R` for one to resume, and its name.
const HEADER: usize = 33;

/// Ends once standard input does. Its thread may outlive the command, whose end must not wait for it.
pub(super) fn closed() -> Result<oneshot::Receiver<()>> {
    let (tell, told) = oneshot::channel();
    let read = move || {
        let _ = io::copy(&mut io::stdin().lock(), &mut io::sink());
        let _ = tell.send(());
    };
    std::thread::Builder::new().name("stdin".into()).spawn(read).map_err(runtime)?;
    Ok(told)
}

fn lifetime(mut input: impl Read) -> Result<(bool, String)> {
    let wrong = || invalid("expected N or R and a lifetime of 32 bytes on standard input");
    let mut header = [0; HEADER];
    input.read_exact(&mut header).map_err(|_| wrong())?;
    let resume = match header[0] {
        b'N' => false,
        b'R' => true,
        _ => return Err(wrong()),
    };
    Ok((resume, std::str::from_utf8(&header[1..]).map_err(|_| wrong())?.to_owned()))
}

pub(crate) async fn actor(
    host: &Arc<dyn LocalHost>,
    selected: &Selected,
    name: String,
    locked: bool,
) -> Result<u8> {
    let project = selected.local("tl __actor")?;
    let (resume, lifetime) = lifetime(io::stdin().lock())?;
    let request = OpenActor {
        lifetime,
        resume: Some(resume),
        name,
        source: Source::Current,
        branch: Some(project.branch.clone()),
        user_branch: None,
        locked,
    };
    let closed = closed()?;
    let open = async {
        let (peer, ended) = host.open_actor(&project, request).await?;
        if peer.route.is_some() {
            return Err(runtime("a local actor needs no route"));
        }
        emit(|out| writeln!(out, "{}", json!(peer)))?;
        ended.await
    };
    // Dropping the actor closes it.
    tokio::select! {
        _ = closed => Ok(0),
        done = open => done.map(|()| 0),
    }
}

#[test]
fn a_lifetime_is_new_or_resumed() {
    let id = "0123456789abcdef0123456789abcdef";
    assert_eq!(lifetime(format!("N{id}").as_bytes()).unwrap(), (false, id.into()));
    assert_eq!(lifetime(format!("R{id}rest").as_bytes()).unwrap(), (true, id.into()));
    for wrong in ["", "N", "Nshort", "X0123456789abcdef0123456789abcdef"] {
        assert!(lifetime(wrong.as_bytes()).is_err(), "{wrong}");
    }
}
