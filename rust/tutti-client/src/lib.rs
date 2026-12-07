//! `channels_tutti._core`: the Rust side of the Python channel layer.

pub mod client;
mod py;
pub mod runtime;

use pyo3::prelude::*;

#[pymodule]
mod _core {
    #[pymodule_export]
    use super::py::Client;

    #[pymodule_export]
    const PROTOCOL_VERSION: u16 = tutti_protocol::PROTOCOL_VERSION;
}
