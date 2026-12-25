//! Who may use a `tl ui` address without a token, and under which names.
use crate::Access;
use serde::{Deserialize, Serialize};
use tl_core::{Result, Set};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Visitors {
    /// The preset a visitor without a token gets, `admin` when absent.
    pub open: Option<String>,
    /// Names of this machine, besides its own, that pages may use.
    pub hosts: Set<String>,
}

impl Visitors {
    pub fn access(&self) -> Result<Access> {
        Access::preset(self.open.as_deref().unwrap_or("admin"))
    }
}
