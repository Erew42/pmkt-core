//! Use the file already opened by the session owner. This preserves exclusive
//! creation, pre-read verification, fsync and rename on the same file.
use pmkt_capture_pack::{ChunkReader, ChunkWriter, Frame, Receipt};
use pyo3::{exceptions::PyOSError, prelude::*, types::PyBytes};
use std::io::{self, BufRead, BufReader, Read, Write};

struct Stream(Py<PyAny>);

impl Write for Stream {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        Python::attach(|py| {
            self.0
                .call_method1(py, "write", (PyBytes::new(py, data),))?
                .extract::<usize>(py)
        })
        .map_err(io::Error::other)
    }
    fn flush(&mut self) -> io::Result<()> {
        Python::attach(|py| self.0.call_method0(py, "flush").map(|_| ())).map_err(io::Error::other)
    }
}
impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        Python::attach(|py| {
            let data = self
                .0
                .call_method1(py, "read", (buf.len(),))
                .map_err(io::Error::other)?;
            let bytes = data
                .bind(py)
                .cast::<PyBytes>()
                .map_err(|_| io::Error::other("expected binary file"))?
                .as_bytes();
            if bytes.len() > buf.len() {
                return Err(io::Error::other("overlong read"));
            }
            buf[..bytes.len()].copy_from_slice(bytes);
            Ok(bytes.len())
        })
    }
}

fn storage_error(err: impl std::fmt::Display) -> PyErr {
    PyOSError::new_err(err.to_string())
}

#[pyclass(module = "pmkt._native")]
pub struct PackedWriter(Option<ChunkWriter<Stream>>);

impl PackedWriter {
    fn writer(&mut self) -> PyResult<&mut ChunkWriter<Stream>> {
        self.0
            .as_mut()
            .ok_or_else(|| storage_error("closed compact writer"))
    }
}
#[pymethods]
impl PackedWriter {
    #[new]
    fn new(file: Py<PyAny>) -> PyResult<Self> {
        Ok(Self(Some(
            ChunkWriter::new(Stream(file)).map_err(storage_error)?,
        )))
    }

    #[allow(clippy::too_many_arguments)]
    fn push(
        &mut self,
        py: Python<'_>,
        venue: &str,
        recording_id: &str,
        connection_generation: u64,
        local_frame_seq: u64,
        received_ns: u64,
        received_monotonic_ns: u64,
        frame_type: &str,
        direction: &str,
        payload_raw: &str,
        supplied: bool,
        shard_id: Option<&str>,
    ) -> PyResult<()> {
        let receipt = if !supplied {
            Receipt::Local(received_ns)
        } else if shard_id.is_some() || frame_type == "queue_gap" {
            Receipt::Managed {
                shard_id,
                recv_ts_ns: received_ns,
            }
        } else {
            Receipt::Supplied(received_ns)
        };
        let frame = Frame {
            venue,
            recording_id,
            connection_generation,
            local_frame_seq,
            receipt,
            received_monotonic_ns,
            frame_type,
            direction,
            payload_raw,
        };
        let writer = self.writer()?;
        py.detach(|| writer.push(frame)).map_err(storage_error)
    }
    fn flush(&mut self, py: Python<'_>) -> PyResult<()> {
        let writer = self.writer()?;
        py.detach(|| writer.flush_block()).map_err(storage_error)
    }
    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        if let Some(writer) = self.0.take() {
            py.detach(|| writer.finish()).map_err(storage_error)?;
        }
        Ok(())
    }
}

#[pyclass(module = "pmkt._native")]
pub struct PackedReader(BufReader<ChunkReader<Stream>>);
#[pymethods]
impl PackedReader {
    #[new]
    fn new(file: Py<PyAny>) -> PyResult<Self> {
        Ok(Self(BufReader::new(
            ChunkReader::new(Stream(file)).map_err(storage_error)?,
        )))
    }
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __next__(&mut self) -> PyResult<Option<String>> {
        let mut line = String::new();
        Ok((self.0.read_line(&mut line)? > 0).then_some(line))
    }
}
