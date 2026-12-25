use super::{Field, TypeSpec};
use tl_core::{Digest, Hash};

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
            Self::Named(n) | Self::Record(n, _) => out.write_str(n),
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

/// Rows of an editable table are stored in the types they were written with.
/// Only column names can change under them.
pub fn check_stored(previous: &[Field], current: &[Field]) -> tl_core::Result<()> {
    let types = |fields: &[Field]| fields.iter().map(|f| f.ty.clone()).collect::<Vec<_>>();
    if types(previous) == types(current) && can_widen(previous, current) {
        return Ok(());
    }
    let show = |fields: &[Field]| {
        let column = |f: &Field| format!("{}{}: {}", if f.key { "key " } else { "" }, f.name, f.ty);
        fields.iter().map(column).collect::<Vec<_>>().join(", ")
    };
    Err(tl_core::Error::Schema(format!(
        "stored rows have {{ {} }}, not {{ {} }}, restore the columns or start an empty table under a new name",
        show(previous),
        show(current)
    )))
}

impl TypeSpec {
    pub fn contains_blob(&self) -> bool {
        match self {
            Self::Blob => true,
            Self::Record(_, fields) => fields.iter().any(|f| f.ty.contains_blob()),
            Self::List(t) | Self::Nullable(t) => t.contains_blob(),
            _ => false,
        }
    }

    /// Whether stored values may be 52-byte descriptors rather than inline
    /// bytes: blobs, and byte values above the 64 KiB inline limit
    /// (storage.md "Files and reads"). Delivery still differs: a blob reaches
    /// user code as a path, a byte value as its bytes.
    pub fn holds_descriptors(&self) -> bool {
        match self {
            Self::Blob | Self::Bytes => true,
            Self::Record(_, fields) => fields.iter().any(|f| f.ty.holds_descriptors()),
            Self::List(t) | Self::Nullable(t) => t.holds_descriptors(),
            _ => false,
        }
    }

    /// The type as read by reference: its byte values are descriptors too.
    pub fn by_reference(&self) -> Self {
        match self {
            Self::Bytes => Self::Blob,
            Self::List(t) => Self::List(Box::new(t.by_reference())),
            Self::Nullable(t) => Self::Nullable(Box::new(t.by_reference())),
            Self::Record(name, fields) => {
                let fields = fields.iter().map(|f| Field { ty: f.ty.by_reference(), ..f.clone() });
                Self::Record(name.clone(), fields.collect())
            }
            _ => self.clone(),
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

/// Identity of an ordered logical schema. Outer names are display aliases.
/// A nested record exposes its own field names to worker code.
pub fn schema_hash(fields: &[Field]) -> Hash {
    fn field(f: &mut Digest, value: &Field) {
        f.add(if value.key { b"true" } else { b"false" });
        ty(f, &value.ty);
    }
    fn ty(f: &mut Digest, t: &TypeSpec) {
        use TypeSpec::*;
        match t {
            Str => f.add(b"str"),
            Int => f.add(b"int"),
            Float => f.add(b"float"),
            Bool => f.add(b"bool"),
            Bytes => f.add(b"bytes"),
            Blob => f.add(b"blob"),
            Timestamp => f.add(b"timestamp"),
            Tensor(shape) => {
                f.add(b"tensor");
                f.add(&(shape.len() as u64).to_le_bytes());
                for dim in shape {
                    f.add(dim.as_bytes());
                }
            }
            Record(name, children) => {
                f.add(b"record");
                f.add(name.as_bytes());
                f.add(&(children.len() as u64).to_le_bytes());
                for child in children {
                    f.add(child.name.as_bytes());
                    field(f, child);
                }
            }
            Named(name) => {
                f.add(b"named");
                f.add(name.as_bytes());
            }
            List(item) | Nullable(item) => {
                f.add(if matches!(t, List(_)) { b"list" } else { b"nullable" });
                ty(f, item);
            }
        }
    }
    let mut f = Digest::new("source-types");
    for value in fields {
        field(&mut f, value);
    }
    f.finish()
}

/// The single physical layout of a tensor type, shared by workers, the
/// store codec, inline literals and SQL. Element arrays never hold nulls;
/// only a nullable tensor field can mask whole rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TensorLayout<'a> {
    /// Bare `tensor`: `List<Float64>`.
    Values,
    /// `tensor[T]`: `Struct { shape: List<UInt64>, values: List<T> }`.
    Dynamic(&'a str),
    /// `tensor[T, d1, ...]`: `FixedSizeList(prod(d) x T)`, row-major.
    Fixed(&'a str, i32),
}

/// Element type names accepted as the first tensor argument.
pub const TENSOR_ELEMENTS: [&str; 12] =
    ["f16", "f32", "f64", "i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "bool"];

/// None for an unknown element type or a non-positive or overflowing extent.
pub fn tensor_layout(args: &[String]) -> Option<TensorLayout<'_>> {
    let Some((dtype, dims)) = args.split_first() else { return Some(TensorLayout::Values) };
    let dtype = TENSOR_ELEMENTS.iter().copied().find(|e| e == dtype)?;
    if dims.is_empty() {
        return Some(TensorLayout::Dynamic(dtype));
    }
    let width = dims.iter().try_fold(1i32, |n, d| n.checked_mul(d.parse().ok()?).filter(|w| *w > 0))?;
    Some(TensorLayout::Fixed(dtype, width))
}

impl TypeSpec {
    /// The stored type without its outer nullability marker.
    pub fn non_nullable(&self) -> &Self {
        if let Self::Nullable(inner) = self { inner } else { self }
    }
}
// Keep the full dtype in Tensor. Only its scalar category is needed for
// annotations in languages without a distinct type for each numeric width.
pub fn tensor_element(dtype: &str) -> tl_core::Result<TypeSpec> {
    Ok(match dtype {
        "bool" => TypeSpec::Bool,
        "f16" | "f32" | "f64" => TypeSpec::Float,
        "i8" | "i16" | "i32" | "i64" | "u8" | "u16" | "u32" | "u64" => TypeSpec::Int,
        _ => return Err(tl_core::invalid(format!("unsupported tensor element type {dtype}"))),
    })
}
