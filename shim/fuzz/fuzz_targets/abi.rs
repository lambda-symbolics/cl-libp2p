#![no_main]

use clp2p::*;
use libfuzzer_sys::fuzz_target;

// Keep dialing impossible, even for a generated, syntactically valid address.
// Exercise the address parser with a suffix that cannot contain a peer ID.
fuzz_target!(|input: &[u8]| {
    assert_eq!(clp2p_abi_version(), 4);
    let mut dst = [0; MAX_TEXT];
    let name = b"/fuzz";
    // SAFETY: all input slices and the exclusive output array live through
    // each call. Every length fits its backing allocation.
    unsafe {
        let node = clp2p_node_new(std::ptr::null(), 0);
        assert!(node > 0);
        // Reach both limits even with short seeds and a 512-byte fuzz input cap.
        let mut text = [b'a'; MAX_TEXT + 1];
        text[0] = b'/';
        for (byte, &seed) in text[1..].iter_mut().zip(input) {
            *byte = b'!' + seed % 94;
        }
        for len in [1, 2, 127, 128, 129] {
            let expected = if (2..=128).contains(&len) { 0 } else { -1 };
            assert_eq!(clp2p_register(node, text.as_ptr(), len), expected);
        }
        for len in [MAX_TEXT - 1, MAX_TEXT, MAX_TEXT + 1] {
            text[len - 1] = 0;
            let status = clp2p_submit(node, OPEN, text.as_ptr(), len, name.as_ptr(), name.len(), 0);
            assert_eq!(status, -1);
        }
        let mut rest = input;
        for _ in 0..16 {
            let Some((&op, tail)) = rest.split_first() else {
                break;
            };
            let len = (op as usize / 7).min(tail.len());
            let (src, next) = tail.split_at(len);
            rest = next;
            let ptr = src.as_ptr();
            let result = match op % 10 {
                0 => clp2p_register(node, ptr, len),
                1 => clp2p_connected_peers(node, dst.as_mut_ptr(), op as usize),
                2 => clp2p_node_address(node, dst.as_mut_ptr(), op as usize),
                3 => clp2p_close(node),
                4 => clp2p_write(node, ptr, len, 0),
                5 => clp2p_read(node, dst.as_mut_ptr(), len, 0),
                6 => clp2p_submit(node, ACCEPT, std::ptr::null(), 0, ptr, len, 0),
                7 => clp2p_cancel(node, len as i64),
                8 => clp2p_next_event(node, dst.as_mut_ptr(), op as usize, 0),
                _ => {
                    let mut addr = src.to_vec();
                    addr.push(0);
                    clp2p_submit(
                        node,
                        OPEN,
                        addr.as_ptr(),
                        addr.len(),
                        name.as_ptr(),
                        name.len(),
                        0,
                    )
                }
            };
            assert_ne!(result, -9, "panic caught at boundary");
        }
        assert!(matches!(clp2p_close(node), 0 | -2));
    }
});
