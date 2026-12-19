//! Caller-owned spans. Raw pointers never escape the calling thread.
use crate::{Error, Result};

pub const MAX: usize = 65536;
pub const MAX_TEXT: usize = 512;

fn check(ptr: *const u8, len: usize, max: usize) -> Result<()> {
    if len > max.min(MAX) || (len != 0 && ptr.is_null()) || ptr.addr().checked_add(len).is_none() {
        return Err(Error::Invalid);
    }
    Ok(())
}

/// # Safety
/// Nonempty, non-null inputs within the limit must be readable and stable
/// for the duration of this call.
pub unsafe fn copy(ptr: *const u8, len: usize, max: usize) -> Result<Vec<u8>> {
    check(ptr, len, max)?;
    if len == 0 {
        return Ok(Vec::new());
    }
    // SAFETY: caller provides initialized storage, checked for null and
    // overflow above. All limits are <= MAX and u8 needs no alignment.
    Ok(unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec())
}

/// # Safety
/// Same input contract as `copy`, with a 512-byte limit.
pub unsafe fn text(ptr: *const u8, len: usize) -> Result<String> {
    // SAFETY: the caller guarantees the input contract of copy.
    let bytes = unsafe { copy(ptr, len, MAX_TEXT) }?;
    String::from_utf8(bytes).map_err(|_| Error::Invalid)
}

/// # Safety
/// Non-null output within MAX must be writable and exclusive for `capacity`
/// bytes through return. `get` must not consume input on a short buffer.
pub unsafe fn output(
    ptr: *mut u8,
    capacity: usize,
    get: impl FnOnce() -> Result<Vec<u8>>,
) -> Result<i64> {
    check(ptr, capacity, MAX)?;
    let bytes = get()?;
    if capacity != 0 && !bytes.is_empty() {
        if capacity < bytes.len() {
            return Err(Error::Short);
        }
        // SAFETY: exclusive caller storage fits the bytes, and the source
        // is an independent Rust allocation. No initialized output required.
        unsafe { ptr.copy_from_nonoverlapping(bytes.as_ptr(), bytes.len()) };
    }
    Ok(bytes.len() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr::{null, null_mut};

    #[test]
    fn spans() {
        let mut dst = [99; 4];
        assert_eq!(
            check(dst.as_ptr(), MAX + 1, usize::MAX),
            Err(Error::Invalid)
        );
        // SAFETY: valid arrays for every in-bounds access. Invalid sizes
        // and null pointers are explicitly rejected before dereferencing.
        unsafe {
            assert_eq!(copy(null(), 0, MAX), Ok(vec![]));
            assert_eq!(copy(null(), 1, MAX), Err(Error::Invalid));
            assert_eq!(copy(dst.as_ptr(), usize::MAX, MAX), Err(Error::Invalid));
            assert_eq!(copy(dst.as_ptr(), 2, MAX), Ok(vec![99, 99]));
            assert_eq!(text([255].as_ptr(), 1), Err(Error::Invalid));
            let get = || Ok(vec![1, 2, 3]);
            assert_eq!(output(null_mut(), 0, get), Ok(3));
            assert_eq!(output(null_mut(), 1, || panic!()), Err(Error::Invalid));
            assert_eq!(output(dst.as_mut_ptr(), 2, get), Err(Error::Short));
            assert_eq!(dst, [99; 4]);
            assert_eq!(output(dst.as_mut_ptr(), 4, get), Ok(3));
            assert_eq!(dst, [1, 2, 3, 99]);
        }
    }
}
