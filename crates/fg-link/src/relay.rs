//! The coordinator relay: a client that cannot reach a node directly opens the stream on its
//! coordinator link, and the coordinator joins it to a stream it opens on the node's link.
//! Messages pass both ways unchanged. The relay receives only what it can send on, so credit
//! holds end to end, and each side's close or failure reaches the other.

use crate::Stream;
use fg_model::Result;

/// Copies messages both ways between two streams until both directions end.
pub async fn relay(a: Stream, b: Stream) -> Result<()> {
    let (ab, ba) = tokio::join!(pump(&a, &b), pump(&b, &a));
    ab.and(ba)
}

/// Forwards `from`'s messages to `to`, then its close or failure.
async fn pump(from: &Stream, to: &Stream) -> Result<()> {
    loop {
        match from.recv().await {
            Ok(Some(msg)) => to.send(msg).await?,
            Ok(None) => {
                to.close().await;
                return Ok(());
            }
            Err(e) => {
                to.fail(&e.to_string()).await;
                return Err(e);
            }
        }
    }
}
