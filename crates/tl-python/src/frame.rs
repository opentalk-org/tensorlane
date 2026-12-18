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
                py.detach(|| self.encode(&file))?;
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
