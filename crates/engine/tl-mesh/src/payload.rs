//! The one envelope that every carrier and compute shape moves.
use arrow_array::{Array, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::StreamWriter;
use bytes::{BufMut, Bytes, BytesMut};
use tl_core::{Error, Result, invalid, runtime};
use tl_types::{Extent, decode_cbor, encode_cbor};

/// Size of `CUipcMemHandle` and `CUipcEventHandle`.
pub const CUDA_HANDLE_BYTES: usize = 64;

/// Largest encoded payload that a carrier moves. Bigger values are stored and passed as `Stored`.
pub(crate) const MAX_PAYLOAD: u64 = 2 << 30;

/// One batch in transit. The carrier decides which form it takes, never what it means.
#[derive(Clone, Debug, PartialEq)]
pub enum PayloadRef {
    /// Arrow buffers of this process. Other carriers move them as an Arrow IPC stream.
    Batch(RecordBatch),
    Bytes(Bytes),
    /// A CUDA IPC handle, valid on this host while its exporter keeps the allocation alive.
    Cuda([u8; CUDA_HANDLE_BYTES]),
    /// Bytes that a slow or late receiver reads through `Storage`.
    Stored(Extent),
    /// A batch that a slow or late receiver reads through `Storage`, as an Arrow IPC stream.
    StoredBatch(Extent),
}

/// One payload and its place in an ordered stream.
#[derive(Clone, Debug, PartialEq)]
pub struct SpoolFrame {
    /// Counts from 0 without gaps.
    pub seq: u64,
    pub payload: PayloadRef,
    /// The stream ends after this payload.
    pub last: bool,
}

/// How the bytes of a payload are to be read. The numbers are part of the wire format.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Form {
    Batch = 1,
    Bytes = 2,
    Cuda = 3,
    Stored = 4,
    StoredBatch = 5,
}

impl Form {
    pub fn from_tag(tag: u8) -> Result<Self> {
        let known = [Self::Batch, Self::Bytes, Self::Cuda, Self::Stored, Self::StoredBatch];
        known.into_iter().find(|form| *form as u8 == tag).ok_or_else(|| runtime("unknown payload form"))
    }
}

impl PayloadRef {
    /// Bytes this payload holds in memory. Handles and pointers count with their own size.
    pub fn size(&self) -> u64 {
        match self {
            Self::Batch(batch) => batch_size(batch) as u64,
            Self::Bytes(data) => data.len() as u64,
            Self::Cuda(handle) => handle.len() as u64,
            Self::Stored(extent) | Self::StoredBatch(extent) => {
                (size_of::<Extent>() + extent.key.len()) as u64
            }
        }
    }

    pub(crate) fn encode(&self) -> Result<(Form, Bytes)> {
        Ok(match self {
            Self::Batch(batch) => (Form::Batch, encode_batch(batch)?),
            Self::Bytes(data) => (Form::Bytes, data.clone()),
            Self::Cuda(handle) => (Form::Cuda, Bytes::copy_from_slice(handle)),
            Self::Stored(extent) => (Form::Stored, encode_cbor(extent)?.into()),
            Self::StoredBatch(extent) => (Form::StoredBatch, encode_cbor(extent)?.into()),
        })
    }

    /// The payload shares `data`.
    pub(crate) fn decode(form: Form, data: Bytes) -> Result<Self> {
        Ok(match form {
            Form::Batch => Self::Batch(decode_batch(data)?),
            Form::Bytes => Self::Bytes(data),
            Form::Cuda => Self::Cuda(cuda_handle(&data)?),
            Form::Stored => Self::Stored(decode_cbor(&data)?),
            Form::StoredBatch => Self::StoredBatch(decode_cbor(&data)?),
        })
    }
}

pub(crate) fn cuda_handle(data: &[u8]) -> Result<[u8; CUDA_HANDLE_BYTES]> {
    let wrong = |_| invalid(format!("a CUDA IPC handle has {CUDA_HANDLE_BYTES} bytes, not {}", data.len()));
    data.try_into().map_err(wrong)
}

/// Bytes of the rows in `batch`, which may be a slice of larger buffers.
fn batch_size(batch: &RecordBatch) -> usize {
    let column = |array: &std::sync::Arc<dyn Array>| {
        array.to_data().get_slice_memory_size().unwrap_or_else(|_| array.get_array_memory_size())
    };
    batch.columns().iter().map(column).sum()
}

fn encode_batch(batch: &RecordBatch) -> Result<Bytes> {
    let mut out = BytesMut::with_capacity(batch_size(batch) + 1024).writer();
    write_batch(&mut out, batch)?;
    Ok(out.into_inner().freeze())
}

/// Write `batch` as an Arrow IPC stream.
pub(crate) fn write_batch(out: impl std::io::Write, batch: &RecordBatch) -> Result<()> {
    let mut writer = StreamWriter::try_new(out, &batch.schema()).map_err(arrow)?;
    writer.write(batch).map_err(arrow)?;
    writer.finish().map_err(arrow)
}

fn decode_batch(data: Bytes) -> Result<RecordBatch> {
    let (mut decoder, mut data) = (StreamDecoder::new(), Buffer::from(data));
    let batch = decoder.decode(&mut data).map_err(arrow)?;
    let batch = batch.ok_or_else(|| runtime("an Arrow frame holds no batch"))?;
    // Only the end of the stream may follow. Anything else would be dropped in silence.
    if decoder.decode(&mut data).map_err(arrow)?.is_some() {
        return Err(runtime("an Arrow frame holds more than one batch"));
    }
    decoder.finish().map_err(arrow)?;
    Ok(batch)
}

fn arrow(error: impl std::fmt::Display) -> Error {
    runtime(format!("Arrow frame: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Float32Array, StringArray};

    #[test]
    fn every_form_round_trips() {
        let floats: ArrayRef = Arc::new(Float32Array::from(vec![Some(-0.0), None, Some(f32::NAN)]));
        let texts: ArrayRef = Arc::new(StringArray::from(vec!["a", "", "ż"]));
        let batch = RecordBatch::try_from_iter([("x", floats), ("t", texts)]).unwrap();
        let extent = Extent { origin: 3, key: "packs/s/1.pk".into(), offset: 64, len: 9, hash: [5; 32] };
        for payload in [
            PayloadRef::Batch(batch.slice(1, 2)),
            PayloadRef::Batch(batch.slice(0, 0)),
            PayloadRef::Bytes(Bytes::from_static(b"raw")),
            PayloadRef::Cuda([9; 64]),
            PayloadRef::Stored(extent.clone()),
            PayloadRef::StoredBatch(extent),
        ] {
            let (form, data) = payload.encode().unwrap();
            assert_eq!(Form::from_tag(form as u8).unwrap(), form);
            let back = PayloadRef::decode(form, data).unwrap();
            // NaN differs from itself, so compare what is encoded.
            assert_eq!(back.encode().unwrap(), payload.encode().unwrap());
        }
        assert!(PayloadRef::decode(Form::Cuda, Bytes::from_static(&[1; 63])).is_err());
        assert!(PayloadRef::decode(Form::Batch, Bytes::from_static(b"junk junk")).is_err());
        assert!(Form::from_tag(0).is_err());
    }

    #[test]
    fn an_arrow_frame_holds_exactly_one_batch() {
        let batch = RecordBatch::try_from_iter([("x", Arc::new(Float32Array::from(vec![1.0])) as ArrayRef)]);
        let batch = batch.unwrap();
        let written = |count: usize| {
            let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
            (0..count).for_each(|_| writer.write(&batch).unwrap());
            writer.finish().unwrap();
            writer.into_inner().unwrap()
        };
        let decode = |data: Vec<u8>| PayloadRef::decode(Form::Batch, data.into());
        assert_eq!(decode(written(1)).unwrap(), PayloadRef::Batch(batch.clone()));
        assert!(decode(written(0)).is_err() && decode(written(2)).is_err());
        assert!(decode([written(1), b"tail".to_vec()].concat()).is_err());
        assert!(decode(written(1)[..200].to_vec()).is_err());
    }
}
