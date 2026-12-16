use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TypeSpec {
    Str,
    Int,
    Float,
    Bool,
    Bytes,
    Blob,
    Timestamp,
    Tensor(Vec<String>),
    List(Box<TypeSpec>),
    Nullable(Box<TypeSpec>),
    Named(String),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub name: String,
    pub ty: TypeSpec,
    pub key: bool,
}
pub type Schema = Vec<Field>;
impl Field {
    pub fn new(name: impl Into<String>, ty: TypeSpec) -> Self {
        Self { name: name.into(), ty, key: false }
    }
}
impl TypeSpec {
    pub fn accepts(&self, source: &Self) -> bool {
        if self == source {
            return true;
        }
        match (self, source) {
            (Self::Float, Self::Int) => true,
            (Self::List(a), Self::List(b)) | (Self::Nullable(a), Self::Nullable(b)) => a.accepts(b),
            (Self::Nullable(a), b) => a.accepts(b),
            _ => false,
        }
    }
}
