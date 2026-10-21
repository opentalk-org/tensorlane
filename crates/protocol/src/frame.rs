use std::io::Cursor;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Error, Result};

use crate::Message;

/// One message on the wire: `u32 len ‖ u32 header len ‖ JSON header ‖ Arrow IPC stream`.
/// The direct-call transport passes `Frame`s without encoding them.
#[derive(Clone, Debug)]
pub struct Frame {
    pub message: Message,
    pub body: Option<RecordBatch>,
}

pub fn encode_frame(frame: &Frame) -> Result<Vec<u8>> {
    let header = serde_json::to_vec(&frame.message).map_err(Error::protocol)?;
    let mut body = Vec::new();
    if let Some(batch) = &frame.body {
        let mut w = StreamWriter::try_new(&mut body, &batch.schema()).map_err(Error::protocol)?;
        w.write(batch).map_err(Error::protocol)?;
        w.finish().map_err(Error::protocol)?;
    }
    let total = 4 + header.len() + body.len();
    let mut out = Vec::with_capacity(4 + total);
    out.extend_from_slice(&(total as u32).to_le_bytes());
    out.extend_from_slice(&(header.len() as u32).to_le_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(&body);
    Ok(out)
}

/// Decode one frame (without its leading total length).
pub fn decode_frame(bytes: &[u8]) -> Result<Frame> {
    if bytes.len() < 4 {
        return Err(Error::Protocol("short frame".into()));
    }
    let hlen = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let header = bytes
        .get(4..4 + hlen)
        .ok_or_else(|| Error::Protocol("short header".into()))?;
    let message: Message = serde_json::from_slice(header).map_err(Error::protocol)?;
    let rest = &bytes[4 + hlen..];
    let body = if rest.is_empty() {
        None
    } else {
        let mut r = StreamReader::try_new(Cursor::new(rest), None).map_err(Error::protocol)?;
        r.next().transpose().map_err(Error::protocol)?
    };
    Ok(Frame { message, body })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Int64Array;

    use super::*;

    #[test]
    fn round_trip_with_body() {
        let batch = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let frame = Frame {
            message: Message::Result { seq: 7 },
            body: Some(batch.clone()),
        };
        let bytes = encode_frame(&frame).unwrap();
        let back = decode_frame(&bytes[4..]).unwrap();
        assert!(matches!(back.message, Message::Result { seq: 7 }));
        assert_eq!(back.body.unwrap(), batch);
    }
}
