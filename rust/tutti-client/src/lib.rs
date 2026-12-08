//! `channels_tutti._core`: the Rust side of the Python channel layer.

pub mod client;
mod convert;
mod py;
pub mod runtime;
mod tls;

use pyo3::prelude::*;

#[pymodule]
mod _core {
    #[pymodule_export]
    use super::py::Client;

    use pyo3::prelude::*;
    use pyo3::types::PyBytes;

    /// Packs a value as channels_redis' serializer would (`msgpack.packb`).
    #[pyfunction]
    fn pack<'py>(py: Python<'py>, obj: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyBytes>> {
        Ok(PyBytes::new(py, &super::convert::encode(obj)?))
    }

    /// Unpacks msgpack as channels_redis' serializer would (`msgpack.unpackb`).
    #[pyfunction]
    fn unpack<'py>(py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        super::convert::decode(py, data)
    }

    #[pymodule_export]
    const PROTOCOL_VERSION: u16 = tutti_protocol::PROTOCOL_VERSION;
}
