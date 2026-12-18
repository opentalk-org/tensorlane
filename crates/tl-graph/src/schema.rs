use super::{Field, TypeSpec};

impl std::fmt::Display for TypeSpec {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Str => out.write_str("str"),
            Self::Int => out.write_str("int"),
            Self::Float => out.write_str("float"),
            Self::Bool => out.write_str("bool"),
            Self::Blob => out.write_str("blob"),
            Self::Bytes => out.write_str("bytes"),
            Self::Timestamp => out.write_str("timestamp"),
            Self::Tensor(d) if d.is_empty() => out.write_str("tensor"),
            Self::Tensor(d) => write!(out, "tensor[{}]", d.join(", ")),
            Self::Named(n) => out.write_str(n),
            Self::List(inner) => write!(out, "list[{inner}]"),
            Self::Nullable(inner) => write!(out, "{inner}?"),
        }
    }
}

const POSITION: (&str, TypeSpec) = ("_pos", TypeSpec::Int);
const ID: (&str, TypeSpec) = ("_id", TypeSpec::Str);

/// Stored row metadata available without a provenance binding.
pub const ROW_COLUMNS: [(&str, TypeSpec); 2] = [POSITION, ID];
/// System columns recognized by the query binder, hidden from SELECT *.
pub const SYSTEM_COLUMNS: [(&str, TypeSpec); 7] = [
    POSITION,
    ID,
    ("_job", TypeSpec::Str),
    ("_parent", TypeSpec::Str),
    ("_call", TypeSpec::Str),
    ("_cursor", TypeSpec::Str),
    ("_source", TypeSpec::Str),
];

pub fn system_type(name: &str) -> Option<TypeSpec> {
    if !name.starts_with('_') {
        return None;
    }
    SYSTEM_COLUMNS.iter().find(|(column, _)| *column == name).map(|(_, ty)| ty.clone())
}

/// Physical order is stable. A new display name projects the same ordinal;
/// inserting or moving an existing column would change its meaning.
pub fn can_widen(previous: &[Field], current: &[Field]) -> bool {
    current.len() >= previous.len()
        && previous.iter().zip(current).all(|(old, new)| {
            old.key == new.key
                && new.ty.accepts(&old.ty)
                && (old.name == new.name || !current.iter().any(|f| f.name == old.name))
        })
        && current[previous.len()..].iter().all(|f| !f.key && matches!(f.ty, TypeSpec::Nullable(_)))
}

impl TypeSpec {
    pub fn contains_blob(&self) -> bool {
        match self {
            Self::Blob => true,
            Self::List(t) | Self::Nullable(t) => t.contains_blob(),
            _ => false,
        }
    }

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
