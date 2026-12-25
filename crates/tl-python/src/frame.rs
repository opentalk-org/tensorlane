//! A frame stays in Arrow buffers until the worker chooses a transport.
use super::{MAX_BYTES, invalid};
use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_pyarrow::ToPyArrow;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::io::{self, Write};

#[pyclass(frozen)]
pub struct Frame {
    pub batch: RecordBatch,
}

// Include schema, offset buffers, padding and the IPC trailer in the limit.
struct Limited<W> {
    inner: W,
    remaining: usize,
}
impl<W: Write> Write for Limited<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() > self.remaining {
            return Err(io::Error::other("worker batch too large"));
        }
        let n = self.inner.write(data)?;
        self.remaining -= n;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
impl Frame {
    fn encode(&self, out: impl Write) -> PyResult<()> {
        let out = Limited { inner: out, remaining: MAX_BYTES };
        let mut writer = StreamWriter::try_new(out, &self.batch.schema()).map_err(invalid)?;
        writer.write(&self.batch).map_err(invalid)?;
        writer.finish().map_err(invalid)
    }
}

#[pymethods]
impl Frame {
    /// One frame for consecutive per-parent frames of one port. The node
    /// splits it back by `tl.parents` (`parent:rows;...`, one run per
    /// frame, 0 rows for an empty-expansion marker) before anything else reads it, so a fast
    /// expansion pays one transfer per batch instead of one per parent.
    #[staticmethod]
    fn join(frames: Vec<PyRef<'_, Frame>>) -> PyResult<Frame> {
        let first = frames.first().ok_or_else(|| invalid("no frames to join"))?;
        let mut metadata = first.batch.schema_ref().metadata().clone();
        metadata.remove("tl.parent");
        metadata.remove("tl.done");
        let mut runs: Vec<(u64, usize)> = Vec::new();
        for frame in &frames {
            let schema = frame.batch.schema_ref();
            let mut own = schema.metadata().clone();
            let parent: u64 = own
                .remove("tl.parent")
                .ok_or_else(|| invalid("joined frames need a parent"))?
                .parse()
                .map_err(invalid)?;
            let done = own.remove("tl.done");
            let rows = frame.batch.num_rows();
            if own != metadata
                || schema.fields() != first.batch.schema_ref().fields()
                || (rows == 0) != (done.as_deref() == Some("1"))
            {
                return Err(invalid("joined frames differ"));
            }
            // One run per frame: the node restores exactly these frames.
            runs.push((parent, rows));
        }
        let parents = runs.iter().map(|(p, n)| format!("{p}:{n}")).collect::<Vec<_>>().join(";");
        metadata.insert("tl.parents".into(), parents);
        let schema = std::sync::Arc::new(first.batch.schema_ref().as_ref().clone().with_metadata(metadata));
        let batches = frames.iter().map(|f| &f.batch);
        let batch = arrow_select::concat::concat_batches(&schema, batches).map_err(invalid)?;
        Ok(Frame { batch })
    }

    /// The parent a per-parent frame belongs to, if any.
    #[getter]
    fn parent(&self) -> Option<String> {
        self.batch.schema_ref().metadata().get("tl.parent").cloned()
    }

    /// Frames with equal keys may join: the same port, schema and metadata
    /// apart from the parent.
    #[getter]
    fn schema_key(&self) -> String {
        let schema = self.batch.schema_ref();
        let mut meta: Vec<_> =
            schema.metadata().iter().filter(|(k, _)| *k != "tl.parent" && *k != "tl.done").collect();
        meta.sort();
        format!("{meta:?}{:?}", schema.fields())
    }

    #[getter]
    fn rows(&self) -> usize {
        self.batch.num_rows()
    }

    #[getter]
    fn nbytes(&self) -> usize {
        self.batch.get_array_memory_size()
    }

    fn arrow<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.batch.to_pyarrow(py)
    }

    #[pyo3(signature=(requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.arrow(py)?.call_method1("__arrow_c_stream__", (requested_schema,))
    }

    /// Count only the batch sent successfully. The descriptor is borrowed during sendmsg.
    fn transfer(&self, py: Python<'_>, shared: bool, send: &Bound<'_, PyAny>) -> PyResult<(String, usize)> {
        let port =
            self.batch.schema_ref().metadata().get("tl.port").ok_or_else(|| invalid("missing port"))?;
        if shared {
            #[cfg(not(target_os = "linux"))]
            return Err(invalid("sealed worker descriptors require Linux"));
            #[cfg(target_os = "linux")]
            {
                use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
                use std::{fs::File, os::fd::AsRawFd};
                let failure = |e: rustix::io::Errno| {
                    pyo3::exceptions::PyOSError::new_err((e.raw_os_error(), e.to_string()))
                };
                let fd = memfd_create("tl-arrow", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING)
                    .map_err(failure)?;
                let file = File::from(fd);
                // Arrow writes each message piece separately: buffer them so
                // a frame reaches its descriptor in one write.
                py.detach(|| self.encode(std::io::BufWriter::with_capacity(1 << 16, &file)))?;
                let seals = SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL;
                fcntl_add_seals(&file, seals).map_err(failure)?;
                send.call1((file.as_raw_fd(),))?;
            }
        } else {
            let mut data = Vec::new();
            py.detach(|| self.encode(&mut data))?;
            send.call1((PyBytes::new(py, &data),))?;
        }
        Ok((port.clone(), self.batch.num_rows()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_limit_includes_bytes_from_previous_writes() {
        let mut out = Limited { inner: Vec::new(), remaining: 5 };
        out.write_all(b"abc").unwrap();
        assert!(out.write_all(b"def").is_err());
        assert_eq!(out.inner, b"abc");
        out.write_all(b"de").unwrap();
        assert!(out.write_all(b"x").is_err());
        assert_eq!(out.inner, b"abcde");
    }

    #[test]
    fn partial_writes_spend_only_written_bytes() {
        let mut buf = [0; 3];
        let mut out = Limited { inner: &mut buf[..], remaining: 8 };
        assert_eq!(out.write(b"abcde").unwrap(), 3);
        assert_eq!(out.remaining, 5);
    }
}
