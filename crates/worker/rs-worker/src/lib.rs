//! Field conversion and value types for generated Rust operator records.
use bytes::Bytes;
use std::{fmt, io, ops::Range};

/// Use the same timestamp types as the worker's Arrow adapter.
#[cfg(target_os = "linux")]
pub use chrono;
pub use half::f16;
pub use rs_worker_derive::{Record, Route};

#[cfg(target_os = "linux")]
mod blob;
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
#[doc(hidden)]
pub use process::records::{
    Borrow as BorrowRecord, Nested as NestedRecord, Route as RecordRoute, Row as RecordRow,
};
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
pub struct Blob(Body);

#[derive(Clone)]
enum Body {
    Owned(Bytes),
    #[cfg(target_os = "linux")]
    Remote(std::sync::Arc<input::Link>, [u8; 52]),
    #[cfg(target_os = "linux")]
    Hidden,
}

impl From<Vec<u8>> for Blob {
    fn from(bytes: Vec<u8>) -> Self {
        Self(Body::Owned(bytes.into()))
    }
}

impl fmt::Debug for Blob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Blob").field("len", &self.len()).finish()
    }
}

impl Blob {
    pub fn len(&self) -> u64 {
        match &self.0 {
            Body::Owned(bytes) => bytes.len() as u64,
            #[cfg(target_os = "linux")]
            Body::Remote(_, descriptor) => u64::from_le_bytes(descriptor[44..].try_into().unwrap()),
            #[cfg(target_os = "linux")]
            Body::Hidden => 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// A read-only file for this invocation when the node mounted FUSE.
    /// Inline values and workers without a mount use `read_range`.
    #[cfg(target_os = "linux")]
    pub fn mounted_path(&self) -> io::Result<Option<std::path::PathBuf>> {
        if let Body::Remote(link, descriptor) = &self.0
            && std::env::var_os("TL_FUSE").as_deref() == Some(std::ffi::OsStr::new("1"))
        {
            return blob::mount(link, descriptor).map(Some);
        }
        Ok(None)
    }

    pub fn read_range(&self, range: Range<u64>) -> io::Result<Bytes> {
        if range.start > range.end || range.end > self.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid blob range"));
        }
        match &self.0 {
            Body::Owned(bytes) => Ok(bytes.slice(range.start as usize..range.end as usize)),
            #[cfg(target_os = "linux")]
            Body::Remote(link, descriptor) => blob::read(link, descriptor, range),
            #[cfg(target_os = "linux")]
            Body::Hidden => Ok(Bytes::new()),
        }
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
