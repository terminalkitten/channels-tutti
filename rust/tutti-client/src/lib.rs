//! `channels_tutti._core`: the Rust side of the Python channel layer.

use pyo3::prelude::*;

#[pymodule]
mod _core {
    #[pymodule_export]
    const PROTOCOL_VERSION: u16 = tutti_protocol::PROTOCOL_VERSION;
}
