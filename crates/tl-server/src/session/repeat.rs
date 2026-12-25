//! A change sent with an idempotency key happens once, however often it is
//! sent. Edits and runs keep their key in their own transaction. Every other
//! change keeps its whole answer right after it.
use super::{Hosted, execute::perform, http::Exchange, port::Port};
use crate::identity::Keys;
use std::sync::Arc;
use tl_api::{Observe, Operation, Reply, Tokens};
use tl_coord::{Project, Turn};
use tl_core::{Result, invalid};
use tl_run::{Answer, Caller, Once};
use tl_storage::ObjectStore;

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute<S: ObjectStore + Clone + 'static>(
    exchange: &Exchange,
    index: usize,
    owner: &Project<S>,
    caller: Caller,
    once: &Once,
    operation: Operation,
    keys: &Arc<Keys>,
    hosted: Option<Hosted<'_>>,
) -> Result<()> {
    if !tl_api::changes(&operation) {
        return Err(invalid("only a change takes an idempotency key"));
    }
    let port = Port::Http(exchange);
    let _running = match owner.turn(once).await? {
        Turn::First(running) => running,
        Turn::Repeat(Answer::Edited { commit, rows }, _) => {
            return port.send(Reply::Edited { commit_id: commit, rows }).await;
        }
        Turn::Repeat(Answer::Run(run), _) => {
            let updates = owner.observe(&caller, "", Some(run))?;
            return super::observation::observe(port, updates, Observe::Once, || owner.resources(&caller))
                .await;
        }
        Turn::Repeat(Answer::Lines(lines), _) => return exchange.again(lines).await,
        // The first secret never arrived and is stored nowhere. Replace it,
        // so that no token stays that nobody holds.
        Turn::Repeat(Answer::Token(token), running) => {
            keys.forget(&token)?;
            owner.unanswer(once)?;
            running
        }
    };
    if matches!(operation, Operation::Edit(_) | Operation::Run(_) | Operation::Retry(_)) {
        return perform(port, index, owner, caller, operation, keys, hosted).await;
    }
    let creates = matches!(operation, Operation::Tokens(Tokens::Create { .. }));
    exchange.keep().await;
    // Runs that a continuous run starts later are not this request.
    let inner = Caller { once: None, ..caller.clone() };
    perform(port, index, owner, inner, operation, keys, hosted).await?;
    let Some(kept) = exchange.kept().await else { return Ok(()) };
    let answer = match kept.token {
        Some(token) if creates => Answer::Token(token),
        _ => Answer::Lines(kept.lines.clone()),
    };
    owner.answer(&caller, answer)?;
    exchange.again(kept.lines).await
}
