use serde::{Deserialize, Serialize};

/// The most one token may use. None leaves the server's own limits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests_per_s: Option<u64>,
    /// Rows and bytes of one answer to a query.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// An upload beyond it waits.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upload_bytes_per_min: Option<u64>,
}

impl Limits {
    pub fn each(&self) -> [(&'static str, Option<u64>); 4] {
        [
            ("requests_per_s", self.requests_per_s),
            ("rows", self.rows),
            ("bytes", self.bytes),
            ("upload_bytes_per_min", self.upload_bytes_per_min),
        ]
    }
}
