//! JSON whose shape the engine decides, such as a language server's answer.
use serde::{Deserialize, Serialize};
use tl_core::Map;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Json {
    #[default]
    Null,
    Bool(bool),
    Int(i64),
    /// Above `i64::MAX`.
    Large(u64),
    Float(f64),
    Text(String),
    List(Vec<Json>),
    Object(Map<String, Json>),
}
