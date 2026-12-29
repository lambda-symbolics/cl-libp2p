//! Versioned C interface to the cl-libp2p networking core.
//! See include/clp2p.h for the shared storage and threading contract.

mod buffer;
mod events;
mod handles;
mod identity;
mod network;
mod node;
mod services;

pub use buffer::MAX_TEXT;
pub use events::{ACCEPT, CONNECT, OPEN};

#[derive(Debug, PartialEq)]
#[repr(i64)]
enum Error {
    Invalid = -1,
    Handle = -2,
    Short = -3,
    Timeout = -4,
    Busy = -5,
    Io = -6,
    Closed = -7,
    Unsupported = -8,
    Panic = -9,
    Cancelled = -10,
}

type Result<T> = std::result::Result<T, Error>;

fn boundary(id: i64, op: impl FnOnce() -> Result<i64> + std::panic::UnwindSafe) -> i64 {
    match std::panic::catch_unwind(op) {
        Ok(result) => result.unwrap_or_else(|e| e as i64),
        Err(payload) => {
            // Even a panic payload destructor can unwind. Invalidate the handle
            // before returning to foreign code, without risking a second unwind.
            std::mem::forget(payload);
            if let Err(payload) = std::panic::catch_unwind(|| handles::close(id)) {
                std::mem::forget(payload);
            }
            Error::Panic as i64
        }
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn clp2p_abi_version() -> u32 {
    0
}

/// # Safety
/// `addr` must supply `len` readable bytes as specified in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_node_new(addr: *const u8, len: usize) -> i64 {
    boundary(0, || {
        // SAFETY: caller provides a readable address for this call.
        let listen = unsafe { buffer::text(addr, len) }?;
        handles::add_node(node::Node::new(&listen)?)
    })
}

/// # Safety
/// Both input spans must be readable through return, as specified in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_node_configured(
    addr: *const u8,
    len: usize,
    path: *const u8,
    plen: usize,
    flags: u32,
) -> i64 {
    boundary(0, || {
        // SAFETY: both caller-owned input spans are initialized and stable.
        let (listen, path) = unsafe { (buffer::text(addr, len)?, buffer::text(path, plen)?) };
        handles::add_node(node::Node::configured(&listen, &path, flags)?)
    })
}

/// # Safety
/// The UTF-8 path must be readable through return.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_identity_generate(path: *const u8, len: usize) -> i64 {
    boundary(0, || {
        // SAFETY: caller provides a readable path.
        identity::generate(&unsafe { buffer::text(path, len) }?)?;
        Ok(0)
    })
}

/// # Safety
/// Both UTF-8 paths must be readable through return.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_identity_copy(
    src: *const u8,
    len: usize,
    dst: *const u8,
    dlen: usize,
) -> i64 {
    boundary(0, || {
        // SAFETY: caller provides two readable paths.
        let (from, to) = unsafe { (buffer::text(src, len)?, buffer::text(dst, dlen)?) };
        identity::copy(&from, &to)?;
        Ok(0)
    })
}

/// # Safety
/// Inputs must be readable and the disjoint output exclusively writable as in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_service(
    id: i64,
    op: *const u8,
    olen: usize,
    arg: *const u8,
    alen: usize,
    data: *const u8,
    len: usize,
    dst: *mut u8,
    cap: usize,
) -> i64 {
    boundary(id, || {
        if cap < buffer::MAX {
            return Err(Error::Short);
        }
        let node = handles::node(id)?;
        // SAFETY: the three readable spans are stable until copied.
        let (op, arg, data) = unsafe {
            (
                buffer::text(op, olen)?,
                buffer::text(arg, alen)?,
                buffer::copy(data, len, buffer::MAX)?,
            )
        };
        // SAFETY: output is exclusive and validated before the command runs.
        unsafe { buffer::output(dst, cap, || node.service(op, arg, data)) }
    })
}
/// # Safety
/// `dst` must supply `cap` exclusive writable bytes as specified in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_node_address(id: i64, dst: *mut u8, cap: usize) -> i64 {
    boundary(id, || {
        let node = handles::node(id)?;
        // SAFETY: caller supplies exclusive output, independent of node storage.
        unsafe { buffer::output(dst, cap, || Ok(node.address.as_bytes().to_vec())) }
    })
}

/// # Safety
/// `dst` must supply `cap` exclusive writable bytes as specified in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_connected_peers(id: i64, dst: *mut u8, cap: usize) -> i64 {
    boundary(id, || {
        let node = handles::node(id)?;
        // SAFETY: caller supplies exclusive output, independent of the snapshot.
        unsafe { buffer::output(dst, cap, || node.connected_peers()) }
    })
}

/// # Safety
/// `name` must supply `len` readable bytes as specified in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_register(id: i64, name: *const u8, len: usize) -> i64 {
    boundary(id, || {
        // SAFETY: caller provides a readable protocol name for this call.
        let name = unsafe { buffer::text(name, len) }?;
        handles::node(id)?.register(node::protocol(&name)?)?;
        Ok(0)
    })
}

/// # Safety
/// `addr` and `name` must be readable for `alen` and `len` per clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_submit(
    id: i64,
    op: u32,
    addr: *const u8,
    alen: usize,
    name: *const u8,
    len: usize,
    ms: u32,
) -> i64 {
    boundary(id, || {
        // SAFETY: both caller spans are readable until return. No pointers escape.
        let (addr, name) = unsafe { (buffer::text(addr, alen)?, buffer::text(name, len)?) };
        handles::node(id)?.submit(op, &addr, &name, ms)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn clp2p_cancel(id: i64, request: i64) -> i64 {
    boundary(id, || handles::node(id)?.events.cancel(request))
}

/// # Safety
/// `dst` must supply `cap` exclusive writable bytes as specified in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_next_event(id: i64, dst: *mut u8, cap: usize, ms: u32) -> i64 {
    boundary(id, || {
        let node = handles::node(id)?;
        if cap < events::EVENT_SIZE {
            return Err(Error::Short);
        }
        // SAFETY: caller provides exclusive output. Validate before dequeue.
        unsafe { buffer::output(dst, cap, || node.next_event(id, ms)) }
    })
}

/// # Safety
/// `dst` must supply `cap` exclusive writable bytes as specified in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_stream_peer(id: i64, dst: *mut u8, cap: usize) -> i64 {
    boundary(id, || {
        let stream = handles::stream(id)?;
        // SAFETY: caller supplies exclusive output independent of peer storage.
        unsafe { buffer::output(dst, cap, || Ok(stream.peer.as_bytes().to_vec())) }
    })
}

/// # Safety
/// `dst` must supply `cap` exclusive writable bytes as specified in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_read(id: i64, dst: *mut u8, cap: usize, ms: u32) -> i64 {
    boundary(id, || {
        let stream = handles::stream(id)?;
        if cap == 0 {
            return Ok(0);
        }
        // SAFETY: caller grants exclusive output. Validate before consuming data.
        unsafe { buffer::output(dst, cap, || stream.read(cap, ms)) }
    })
}

/// # Safety
/// `src` must supply `len` readable bytes as specified in clp2p.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clp2p_write(id: i64, src: *const u8, len: usize, ms: u32) -> i64 {
    boundary(id, || {
        let stream = handles::stream(id)?;
        // SAFETY: caller provides stable readable storage for this copy.
        let bytes = unsafe { buffer::copy(src, len, buffer::MAX) }?;
        if bytes.is_empty() {
            return Ok(0);
        }
        Ok(stream.write(&bytes, ms)? as i64)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn clp2p_close(id: i64) -> i64 {
    boundary(id, || handles::close(id))
}

#[test]
fn panic_invalidates_handle() {
    let id = handles::add_node(node::Node::new("").unwrap()).unwrap();
    assert_eq!(boundary(id, || panic!("test")), Error::Panic as i64);
    assert_eq!(clp2p_close(id), Error::Handle as i64);
}
