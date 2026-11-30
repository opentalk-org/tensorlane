//! Tokens and grants. Owner: S-cat.

use fg_model::Result;
use fg_model::rpc::TokenKind;

/// What a token may do.
pub struct Grant {
    pub kind: TokenKind,
    pub org: Option<String>,
    pub hosts: Vec<String>,
    pub policy: Option<String>,
}

/// One access a request makes.
pub enum Access {
    Read { project: String, table: String },
    Write { project: String, table: String },
    Admin,
}

pub fn authorize(_grant: &Grant, _req: &Access) -> Result<()> {
    todo!("S-cat")
}
