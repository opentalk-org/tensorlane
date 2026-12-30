//! Decides what a statement may do before it reaches the engine.
mod guard;
mod lexer;
mod parameters;
mod scope;
mod setup;
#[cfg(test)]
mod tests;

pub(crate) use guard::{SERVER_VERSION, SqlAction, SqlGuardError, analyze, statements};
pub(crate) use parameters::{casts, without_rows};
pub(crate) use setup::Setup;
