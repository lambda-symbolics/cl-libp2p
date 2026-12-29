use super::*;

#[test]
fn churn_reclaims_senders_and_preserves_live_connections() {
    let (dial, _requests) = mpsc::channel(0);
    let mut shared = Shared::new(dial);
    let peer = PeerId::from_bytes(&[0, 1, 42]).unwrap();
    let live = ConnectionId::new_unchecked(0);
    let _live_receiver = shared.receiver(peer, live);
    shared.on_connection_established(live, peer);

    for n in 1..=8192 {
        // A composed behaviour can reject a handler before establishment.
        drop(shared.receiver(peer, ConnectionId::new_unchecked(2 * n - 1)));
        let id = ConnectionId::new_unchecked(2 * n);
        let _receiver = shared.receiver(peer, id);
        shared.on_connection_established(id, peer);
        assert!(shared.sender_on(peer, id).is_some());
        shared.on_connection_closed(id);
        assert!(shared.sender_on(peer, id).is_none());
        assert!(shared.sender_on(peer, live).is_some());
        assert_eq!(shared.connections.len(), 1);
        assert_eq!(shared.senders.len(), 1);
    }

    assert!(!shared.sender(peer).is_closed());
    assert!(shared.pending_channels.is_empty());
    shared.on_connection_closed(live);
    assert!(shared.senders.is_empty());
}
