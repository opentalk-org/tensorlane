//! Field conversion and value types for generated Rust operator records.
use bytes::Bytes;
use std::{fmt, io, ops::Range};

pub use half::f16;
pub use rs_worker_derive::Record;

#[cfg(target_os = "linux")]
mod groups;
#[cfg(target_os = "linux")]
mod input;
#[cfg(target_os = "linux")]
mod ipc;
#[cfg(target_os = "linux")]
mod process;
#[cfg(target_os = "linux")]
pub use input::Input;
#[cfg(target_os = "linux")]
pub use process::{Call, Columns, Value, serve};

/// Microseconds from the Unix epoch, in UTC.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Timestamp(pub i64);

/// A contiguous, row-major tensor with dimensions supplied by the value.
#[derive(Clone, Debug, PartialEq)]
pub struct Tensor<T = f64> {
    shape: Vec<usize>,
    values: Vec<T>,
}

impl<T> Tensor<T> {
    pub fn new(shape: Vec<usize>, values: Vec<T>) -> Result<Self, &'static str> {
        if shape.contains(&0)
            || shape.iter().copied().try_fold(1usize, usize::checked_mul) != Some(values.len())
        {
            return Err("tensor length does not match positive dimensions");
        }
        Ok(Self { shape, values })
    }

    pub fn shape(&self) -> &[usize] {
        &self.shape
    }

    pub fn values(&self) -> &[T] {
        &self.values
    }

    pub fn into_values(self) -> Vec<T> {
        self.values
    }
}

/// A record's fields in declaration order. Moving values through the tuple
/// preserves ownership of strings and vectors without serialization.
///
/// ```compile_fail
/// #[derive(rs_worker::Record)]
/// struct Unnamed(i64);
/// ```
/// ```compile_fail
/// #[derive(rs_worker::Record)]
/// enum Variant { A, B }
/// ```
pub trait Record: Sized {
    const FIELD_NAMES: &'static [&'static str];
    type Fields;
    fn into_fields(self) -> Self::Fields;
    fn from_fields(fields: Self::Fields) -> Self;
}

/// A byte value supplied by an operator. Clones and range views share bytes.
#[derive(Clone)]
pub struct Blob(Bytes);

impl From<Vec<u8>> for Blob {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes.into())
    }
}

impl fmt::Debug for Blob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Blob").field("len", &self.len()).finish()
    }
}

impl Blob {
    pub fn len(&self) -> u64 {
        self.0.len() as u64
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn read_range(&self, range: Range<u64>) -> io::Result<Bytes> {
        if range.start > range.end || range.end > self.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid blob range"));
        }
        Ok(self.0.slice(range.start as usize..range.end as usize))
    }
}

/// Construct the isolated worker entry from checked, named operator calls.
#[cfg(target_os = "linux")]
#[macro_export]
macro_rules! worker {
    ($entry:literal, $call:ident, {$($symbol:literal => $body:block),+ $(,)?}) => {
        fn main() -> ::std::io::Result<()> {
            $crate::serve($entry, |symbol, $call| match symbol {
                $($symbol => $body,)*
                _ => Err(::std::io::Error::other("unknown Rust operation")),
            })
        }
    };
}
