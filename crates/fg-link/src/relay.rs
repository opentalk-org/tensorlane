//! Relays one stream onto another (coordinator relay). Owner: package A.

use crate::Stream;
use fg_model::Result;

/// Copies messages both ways between two streams until both close.
pub async fn relay(_a: Stream, _b: Stream) -> Result<()> {
    todo!("A")
}
