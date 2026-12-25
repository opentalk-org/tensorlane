//! SQL and the values given with it.
use serde::{Deserialize, Serialize};
use tl_core::Map;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Scalar {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

macro_rules! scalars {
    ($($variant:ident: $($from:ty),+;)+) => {
        $($(impl From<$from> for Scalar {
            fn from(value: $from) -> Self {
                Scalar::$variant(value.into())
            }
        })+)+
    };
}
scalars! { Bool: bool; Int: i64, i32, u32; Float: f64, f32; Text: String, &str; }

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parameters {
    pub positional: Vec<Scalar>,
    pub named: Map<String, Scalar>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub statement: String,
    pub parameters: Parameters,
}
