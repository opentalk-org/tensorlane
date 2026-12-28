//! Descriptor reads and uploads share the active invocation's worker channel.
//! A retained input cannot acquire the socket of a later session turn.
use crate::{Blob, Body, Value, input::Link, ipc, process::columns::Encoding};
use arrow_array::{Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, builder::FixedSizeBinaryBuilder};
use bytes::Bytes;
use std::cell::RefCell;
use std::io::{Error, Read, Result, Write};
use std::ops::Range;
use std::sync::{Arc, Weak};

struct Inline(arrow_buffer::Buffer);
impl AsRef<[u8]> for Inline {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

const CHUNK: usize = 4 << 20;
thread_local! {
    static CURRENT:RefCell<Weak<Link>>=const{RefCell::new(Weak::new())};
}

pub(super) fn invoke<T>(link: &Arc<Link>, call: impl FnOnce() -> Result<T>) -> Result<T> {
    if CURRENT.with_borrow(Weak::as_ptr) == Arc::as_ptr(link) {
        return call();
    }
    let previous = CURRENT.replace(Arc::downgrade(link));
    let result = call();
    CURRENT.set(previous);
    result
}

fn current() -> Result<Arc<Link>> {
    CURRENT.with_borrow(Weak::upgrade).ok_or_else(|| Error::other("blob outside worker call"))
}

pub(super) fn read(link: &Link, descriptor: &[u8; 52], range: Range<u64>) -> Result<Bytes> {
    let len = usize::try_from(range.end - range.start).map_err(Error::other)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(len).map_err(Error::other)?;
    bytes.resize(len, 0);
    let mut start = range.start;
    for chunk in bytes.chunks_mut(CHUNK) {
        let end = start + chunk.len() as u64;
        let mut socket = link.socket.lock().unwrap();
        socket.write_all(b"R")?;
        socket.write_all(descriptor)?;
        socket.write_all(&start.to_be_bytes())?;
        socket.write_all(&end.to_be_bytes())?;
        let mut header = [0; 4];
        socket.read_exact(&mut header)?;
        if u32::from_be_bytes(header) as usize != chunk.len() {
            return Err(Error::other("incorrect blob range length"));
        }
        socket.read_exact(chunk)?;
        start = end;
    }
    Ok(bytes.into())
}

pub(super) fn mount(link: &Link, descriptor: &[u8; 52]) -> Result<std::path::PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    let mut socket = link.socket.lock().unwrap();
    socket.write_all(b"M")?;
    socket.write_all(descriptor)?;
    let mut header = [0; 4];
    socket.read_exact(&mut header)?;
    let len = u32::from_be_bytes(header) as usize;
    if !(1..=4096).contains(&len) {
        return Err(Error::other("invalid mount path length"));
    }
    let mut path = vec![0; len];
    socket.read_exact(&mut path)?;
    Ok(std::ffi::OsString::from_vec(path).into())
}

fn publish(bytes: &[u8]) -> Result<[u8; 52]> {
    let link = current()?;
    let mut socket = link.socket.lock().unwrap();
    let mut descriptor = [0; 52];
    if bytes.len() <= CHUNK {
        ipc::reply(&mut socket, b'W', bytes)?;
        socket.read_exact(&mut descriptor)?;
    } else {
        let path = std::env::temp_dir().join(format!("upload-{}", std::process::id()));
        let mut file = std::fs::File::create_new(&path)?;
        let result = (|| -> Result<()> {
            file.write_all(bytes)?;
            drop(file);
            ipc::reply(&mut socket, b'P', path.as_os_str().as_encoded_bytes())?;
            socket.read_exact(&mut descriptor)
        })();
        let removed = std::fs::remove_file(path);
        result?;
        removed?;
    }
    Ok(descriptor)
}

impl Value for Blob {
    const NULLABLE: bool = false;
    fn hidden(_: &Encoding, _: usize) -> Result<Self> {
        Ok(Blob(Body::Hidden))
    }
    fn read(array: &dyn Array, i: usize) -> Result<Self> {
        if array.is_valid(i) {
            if let Some(data) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() {
                let descriptor = data.value(i).try_into().map_err(Error::other)?;
                return Ok(Blob(Body::Remote(current()?, descriptor)));
            }
            if let Some(data) = array.as_any().downcast_ref::<BinaryArray>() {
                let bytes = data
                    .values()
                    .slice_with_length(data.value_offsets()[i] as usize, data.value_length(i) as usize);
                return Ok(Blob(Body::Owned(Bytes::from_owner(Inline(bytes)))));
            }
            if array.as_any().is::<arrow_array::StringArray>() {
                // A constant has the same base64 encoding as an inline row.
                return Vec::<u8>::read(array, i).map(Self::from);
            }
        }
        Err(Error::other("invalid Rust blob"))
    }
    fn array(rows: Vec<Self>, _: &Encoding) -> Result<ArrayRef> {
        descriptors(rows.into_iter().map(Some))
    }
    fn nullable(rows: Vec<Option<Self>>, _: &Encoding) -> Result<ArrayRef> {
        descriptors(rows.into_iter())
    }
    fn heap_bytes(&self) -> usize {
        match &self.0 {
            Body::Owned(bytes) => bytes.len(),
            _ => 0,
        }
    }
}

fn descriptors(rows: impl ExactSizeIterator<Item = Option<Blob>>) -> Result<ArrayRef> {
    let mut result = FixedSizeBinaryBuilder::with_capacity(rows.len(), 52);
    for row in rows {
        let value = match row {
            Some(Blob(Body::Owned(bytes))) => publish(&bytes)?,
            Some(Blob(Body::Remote(_, descriptor))) => descriptor,
            Some(Blob(Body::Hidden)) => [0; 52],
            None => {
                result.append_null();
                continue;
            }
        };
        result.append_value(value).map_err(Error::other)?;
    }
    Ok(Arc::new(result.finish()))
}
