//! Parses `.tlane` source into a syntax tree, without resolving names or types.

use crate::{ast::Module, error::SyntaxError};

pub mod ast;
pub mod error;
pub mod lexer;
mod parser;

/// Parses one `.tlane` file into its syntax tree.
pub fn parse(src: &str) -> Result<Module, SyntaxError> {
    parser::parse(lexer::tokenize(src)?)
}
