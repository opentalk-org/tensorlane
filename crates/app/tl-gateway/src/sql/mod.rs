//! Decides what a statement may do before it reaches the engine.
mod guard;
mod lexer;
mod scope;
#[cfg(test)]
mod tests;

pub(crate) use guard::{SERVER_VERSION, SqlAction, SqlGuardError, analyze};
