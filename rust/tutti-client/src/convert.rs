//! Python ↔ msgpack, with msgpack-python's default rules, which channels_redis uses
//! (`msgpack.packb` / `msgpack.unpackb` with no options):
//!
//! - encode: None, bool, int (−2⁶³ … 2⁶⁴−1, else `OverflowError`), float, str,
//!   bytes / bytearray / memoryview (as bin), list / tuple (as array), dict (as map);
//!   anything else is a `TypeError`; nesting deeper than 256 is a `ValueError`
//!   (msgpack-python allows 1024, too deep for musl's 128 KiB thread stacks).
//! - decode: arrays become lists, bin becomes bytes, and map keys must be str or bytes
//!   (`strict_map_key`), else `ValueError`.

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMemoryView, PyString, PyTuple,
};
use rmp::encode as wr;

const MAX_DEPTH: usize = 256;

fn ok<T, E: std::fmt::Debug>(r: Result<T, E>) {
    r.expect("writing msgpack to a Vec is infallible");
}

pub fn encode(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    let mut out = Vec::with_capacity(128);
    write(&mut out, obj, 0)?;
    Ok(out)
}

fn write(out: &mut Vec<u8>, obj: &Bound<'_, PyAny>, depth: usize) -> PyResult<()> {
    if depth > MAX_DEPTH {
        return Err(too_deep("recursion limit exceeded"));
    }
    if let Ok(d) = obj.cast::<PyDict>() {
        ok(wr::write_map_len(out, len_u32(d.len())?));
        for (k, v) in d.iter() {
            write(out, &k, depth + 1)?;
            write(out, &v, depth + 1)?;
        }
    } else if let Ok(l) = obj.cast::<PyList>() {
        ok(wr::write_array_len(out, len_u32(l.len())?));
        for item in l.iter() {
            write(out, &item, depth + 1)?;
        }
    } else if let Ok(t) = obj.cast::<PyTuple>() {
        ok(wr::write_array_len(out, len_u32(t.len())?));
        for item in t.iter() {
            write(out, &item, depth + 1)?;
        }
    } else {
        write_scalar(out, obj)?;
    }
    Ok(())
}

// Out of line: keeps the frames of nested containers small.
#[inline(never)]
fn too_deep(msg: &'static str) -> PyErr {
    PyValueError::new_err(msg)
}

#[inline(never)]
fn write_scalar(out: &mut Vec<u8>, obj: &Bound<'_, PyAny>) -> PyResult<()> {
    if let Ok(s) = obj.cast::<PyString>() {
        ok(wr::write_str(out, s.to_str()?));
    } else if let Ok(b) = obj.cast::<PyBool>() {
        ok(wr::write_bool(out, b.is_true()));
    } else if let Ok(i) = obj.cast::<PyInt>() {
        if let Ok(v) = i.extract::<i64>() {
            ok(wr::write_sint(out, v));
        } else if let Ok(v) = i.extract::<u64>() {
            ok(wr::write_uint(out, v));
        } else {
            return Err(PyOverflowError::new_err("Integer value out of range"));
        }
    } else if let Ok(f) = obj.cast::<PyFloat>() {
        ok(wr::write_f64(out, f.value()));
    } else if obj.is_none() {
        ok(wr::write_nil(out));
    } else if let Ok(b) = obj.cast::<PyBytes>() {
        ok(wr::write_bin(out, b.as_bytes()));
    } else if let Ok(b) = obj.cast::<PyByteArray>() {
        // Getting a buffer costs more than a second copy of a small one.
        if b.len() <= 8192 {
            ok(wr::write_bin(out, &b.to_vec()));
        } else {
            write_buffer(out, obj)?;
        }
    } else if obj.is_instance_of::<PyMemoryView>() {
        write_buffer(out, obj)?;
    } else {
        let name = obj.get_type().name()?;
        return Err(PyTypeError::new_err(format!(
            "can not serialize '{name}' object"
        )));
    }
    Ok(())
}

/// Copies a byte buffer straight into `out`; other item formats via `tobytes()`.
fn write_buffer(out: &mut Vec<u8>, obj: &Bound<'_, PyAny>) -> PyResult<()> {
    if let Ok(buf) = PyBuffer::<u8>::get(obj) {
        let n = buf.item_count();
        ok(wr::write_bin_len(out, len_u32(n)?));
        let start = out.len();
        out.resize(start + n, 0);
        return buf.copy_to_slice(obj.py(), &mut out[start..]);
    }
    let bytes = obj.call_method0("tobytes")?;
    ok(wr::write_bin(out, bytes.cast::<PyBytes>()?.as_bytes()));
    Ok(())
}

fn len_u32(n: usize) -> PyResult<u32> {
    u32::try_from(n).map_err(|_| PyValueError::new_err("too many items"))
}

pub fn decode<'py>(py: Python<'py>, raw: &[u8]) -> PyResult<Bound<'py, PyAny>> {
    let mut rd = Reader { buf: raw, pos: 0 };
    let value = rd.value(py, 0)?;
    if rd.pos != raw.len() {
        return Err(PyValueError::new_err("Unpack failed: extra data"));
    }
    Ok(value)
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

fn incomplete() -> PyErr {
    PyValueError::new_err("Unpack failed: incomplete input")
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> PyResult<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or_else(incomplete)?;
        let bytes = self.buf.get(self.pos..end).ok_or_else(incomplete)?;
        self.pos = end;
        Ok(bytes)
    }

    fn array<const N: usize>(&mut self) -> PyResult<[u8; N]> {
        let mut out = [0; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    fn u8(&mut self) -> PyResult<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn len(&mut self, width: usize) -> PyResult<usize> {
        Ok(match width {
            1 => usize::from(self.u8()?),
            2 => usize::from(u16::from_be_bytes(self.array()?)),
            _ => u32::from_be_bytes(self.array()?) as usize,
        })
    }

    fn str<'py>(&mut self, py: Python<'py>, n: usize) -> PyResult<Bound<'py, PyAny>> {
        let bytes = self.take(n)?;
        match std::str::from_utf8(bytes) {
            Ok(s) => Ok(PyString::new(py, s).into_any()),
            // Let Python raise its own UnicodeDecodeError, as msgpack-python does.
            Err(_) => PyBytes::new(py, bytes).call_method1("decode", ("utf-8",)),
        }
    }

    fn value<'py>(&mut self, py: Python<'py>, depth: usize) -> PyResult<Bound<'py, PyAny>> {
        if depth > MAX_DEPTH {
            return Err(too_deep("Unpack failed: nesting too deep"));
        }
        let marker = self.u8()?;
        match marker {
            0x80..=0x8f => self.map(py, usize::from(marker & 0x0f), depth),
            0x90..=0x9f => self.list(py, usize::from(marker & 0x0f), depth),
            0xdc | 0xdd => {
                let n = self.len(2 << (marker - 0xdc))?;
                self.list(py, n, depth)
            }
            0xde | 0xdf => {
                let n = self.len(2 << (marker - 0xde))?;
                self.map(py, n, depth)
            }
            _ => self.scalar(py, marker),
        }
    }

    // Out of line: keeps the frames of nested containers small.
    #[inline(never)]
    fn scalar<'py>(&mut self, py: Python<'py>, marker: u8) -> PyResult<Bound<'py, PyAny>> {
        Ok(match marker {
            0x00..=0x7f => i64::from(marker).into_pyobject(py)?.into_any(),
            0xa0..=0xbf => self.str(py, usize::from(marker & 0x1f))?,
            0xc0 => py.None().into_bound(py),
            0xc2 => PyBool::new(py, false).to_owned().into_any(),
            0xc3 => PyBool::new(py, true).to_owned().into_any(),
            0xc4..=0xc6 => {
                let n = self.len(1 << (marker - 0xc4))?;
                PyBytes::new(py, self.take(n)?).into_any()
            }
            0xca => f64::from(f32::from_be_bytes(self.array()?))
                .into_pyobject(py)?
                .into_any(),
            0xcb => f64::from_be_bytes(self.array()?)
                .into_pyobject(py)?
                .into_any(),
            0xcc => self.u8()?.into_pyobject(py)?.into_any(),
            0xcd => u16::from_be_bytes(self.array()?)
                .into_pyobject(py)?
                .into_any(),
            0xce => u32::from_be_bytes(self.array()?)
                .into_pyobject(py)?
                .into_any(),
            0xcf => u64::from_be_bytes(self.array()?)
                .into_pyobject(py)?
                .into_any(),
            0xd0 => i8::from_be_bytes(self.array()?)
                .into_pyobject(py)?
                .into_any(),
            0xd1 => i16::from_be_bytes(self.array()?)
                .into_pyobject(py)?
                .into_any(),
            0xd2 => i32::from_be_bytes(self.array()?)
                .into_pyobject(py)?
                .into_any(),
            0xd3 => i64::from_be_bytes(self.array()?)
                .into_pyobject(py)?
                .into_any(),
            0xd9..=0xdb => {
                let n = self.len(1 << (marker - 0xd9))?;
                self.str(py, n)?
            }
            0xe0..=0xff => i64::from(marker as i8).into_pyobject(py)?.into_any(),
            0xc7..=0xc9 | 0xd4..=0xd8 => {
                return Err(PyValueError::new_err("msgpack ext types aren't supported"))
            }
            0xc1 => return Err(PyValueError::new_err("Unpack failed: reserved byte 0xc1")),
            0x80..=0x9f | 0xdc..=0xdf => unreachable!("containers are read by `value`"),
        })
    }

    fn list<'py>(
        &mut self,
        py: Python<'py>,
        n: usize,
        depth: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        if n > self.buf.len() - self.pos {
            return Err(incomplete());
        }
        let mut items = Vec::with_capacity(n);
        for _ in 0..n {
            items.push(self.value(py, depth + 1)?);
        }
        Ok(PyList::new(py, items)?.into_any())
    }

    fn map<'py>(&mut self, py: Python<'py>, n: usize, depth: usize) -> PyResult<Bound<'py, PyAny>> {
        let dict = PyDict::new(py);
        for _ in 0..n {
            let key = self.value(py, depth + 1)?;
            if !(key.is_instance_of::<PyString>() || key.is_instance_of::<PyBytes>()) {
                let name = key.get_type().name()?;
                return Err(PyValueError::new_err(format!(
                    "{name} is not allowed for map key when strict_map_key=True"
                )));
            }
            dict.set_item(key, self.value(py, depth + 1)?)?;
        }
        Ok(dict.into_any())
    }
}

#[cfg(test)]
mod tests {

    use pyo3::prelude::*;
    use pyo3::types::PyList;

    use super::{decode, encode, MAX_DEPTH};

    /// Half of musl's 128 KiB default thread stack (Python threads on Alpine), leaving
    /// the rest to Python's frames. Unoptimized frames are several times bigger.
    const STACK: usize = if cfg!(debug_assertions) {
        512 * 1024
    } else {
        64 * 1024
    };

    fn on_small_stack(f: impl FnOnce() + Send + 'static) {
        Python::initialize();
        std::thread::Builder::new()
            .stack_size(STACK)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn deepest_nesting_fits_a_musl_thread_stack() {
        on_small_stack(|| {
            Python::attach(|py| {
                let mut value = PyList::empty(py);
                for _ in 0..MAX_DEPTH {
                    value = PyList::new(py, [value]).unwrap();
                }
                let packed = encode(&value).unwrap();
                decode(py, &packed).unwrap();
                let deeper = PyList::new(py, [value]).unwrap();
                assert!(encode(&deeper).is_err());
                let mut raw = vec![0x91; MAX_DEPTH + 1];
                raw.push(0x90);
                assert!(decode(py, &raw).is_err());
            });
        });
    }
}
