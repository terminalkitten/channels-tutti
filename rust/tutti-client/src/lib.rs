pub mod client;
mod convert;
mod py;
pub mod runtime;
mod tls;

use pyo3::prelude::*;

#[pymodule]
#[pyo3(name = "core")]
mod core_module {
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

    #[pymodule_init]
    fn init(_m: &Bound<'_, PyModule>) -> PyResult<()> {
        // Watch forks from import on, before any thread could be mid-registration.
        crate::runtime::generation();
        Ok(())
    }
}
