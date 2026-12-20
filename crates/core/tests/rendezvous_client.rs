mod support;
use codedrop_core::rendezvous::{Rendezvous, RvError};
use support::mock_rv;

#[tokio::test]
async fn pairs_and_relays() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let mut r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    s.send(b"ping").await.unwrap();
    assert_eq!(r.recv().await.unwrap(), b"ping");
    r.send(b"pong").await.unwrap();
    assert_eq!(s.recv().await.unwrap(), b"pong");
    r.release().await.unwrap();
    assert!(matches!(s.recv().await, Err(RvError::PeerLeft)));
}

#[tokio::test]
async fn claim_errors() {
    let m = mock_rv::spawn().await;
    assert!(matches!(Rendezvous::claim(&m.url, "999").await, Err(RvError::NotFound)));
    let (_s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let _r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    assert!(matches!(Rendezvous::claim(&m.url, &slot).await, Err(RvError::Taken)));
}

#[tokio::test]
async fn survives_dropped_socket() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let mut r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    m.kill_connections();
    s.send(b"after").await.unwrap();
    assert_eq!(r.recv().await.unwrap(), b"after");
}

#[tokio::test]
async fn wait_peer_returns_immediately_when_already_joined() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let _r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    // second call must not block
    tokio::time::timeout(std::time::Duration::from_millis(500), s.wait_peer())
        .await
        .expect("wait_peer blocked")
        .unwrap();
}

#[tokio::test]
async fn sender_rejoin_learns_claimer_joined_during_grace() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    m.kill_connections();
    // claimer arrives while the sender's socket is gone
    let _r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), s.wait_peer())
        .await
        .expect("sender never learned the claimer joined")
        .unwrap();
}

#[tokio::test]
async fn keep_and_oversize() {
    let m = mock_rv::spawn().await;
    let (mut s, _slot) = Rendezvous::allocate(&m.url).await.unwrap();
    s.keep().await.unwrap();
    assert!(matches!(s.send(&vec![0u8; 4000]).await, Err(RvError::TooBig)));
}

#[tokio::test]
async fn queued_messages_arrive_before_peer_left() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let mut r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    r.send(b"a").await.unwrap();
    r.send(b"b").await.unwrap();
    r.release().await.unwrap();
    assert_eq!(s.recv().await.unwrap(), b"a");
    assert_eq!(s.recv().await.unwrap(), b"b");
    assert!(matches!(s.recv().await, Err(RvError::PeerLeft)));
    assert!(matches!(s.send(b"x").await, Err(RvError::PeerLeft)));
}

#[tokio::test]
async fn duplicated_frame_is_delivered_once() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let mut r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    m.duplicate_next_msg();
    s.send(b"one").await.unwrap();
    s.send(b"two").await.unwrap();
    assert_eq!(r.recv().await.unwrap(), b"one");
    assert_eq!(r.recv().await.unwrap(), b"two");
    // nothing extra queued behind them
    assert!(tokio::time::timeout(std::time::Duration::from_millis(200), r.recv()).await.is_err());
}

#[tokio::test]
#[ignore]
async fn pairs_and_relays_real_server() {
    let url = std::env::var("CODEDROP_TEST_SERVER").expect("set CODEDROP_TEST_SERVER");
    let (mut s, slot) = Rendezvous::allocate(&url).await.unwrap();
    let mut r = Rendezvous::claim(&url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    s.send(b"ping").await.unwrap();
    assert_eq!(r.recv().await.unwrap(), b"ping");
    r.send(b"pong").await.unwrap();
    assert_eq!(s.recv().await.unwrap(), b"pong");
    r.release().await.unwrap();
    assert!(matches!(s.recv().await, Err(RvError::PeerLeft)));
}

use std::time::Duration;
use tokio::time::Instant;

#[tokio::test]
async fn cancelled_recv_does_not_lose_next_message() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let mut r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    // recv times out and is dropped...
    assert!(tokio::time::timeout(Duration::from_millis(50), r.recv()).await.is_err());
    // ...then a message arrives; it must still be there for the next recv.
    s.send(b"kept safe").await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(r.recv().await.unwrap(), b"kept safe");
}

#[tokio::test]
async fn client_detected_drop_rejoins_while_server_seat_is_live() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let mut r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    m.kill_connections_stale();
    s.send(b"one").await.unwrap();
    assert_eq!(r.recv().await.unwrap(), b"one");
    r.send(b"two").await.unwrap();
    assert_eq!(s.recv().await.unwrap(), b"two");
}

#[tokio::test]
async fn garbled_frame_is_ignored() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let mut r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    m.send_garbage();
    s.send(b"still fine").await.unwrap();
    assert_eq!(r.recv().await.unwrap(), b"still fine");
}

#[tokio::test(start_paused = true)]
async fn reconnect_gives_up_with_network_within_30s() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let _r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    m.go_offline();
    let t0 = Instant::now();
    let e = s.send(b"x").await.unwrap_err();
    let took = t0.elapsed();
    assert!(matches!(e, RvError::Network(_)), "{e:?}");
    assert!(took <= Duration::from_secs(31), "took {took:?}");
}

#[tokio::test(start_paused = true)]
async fn reconnect_window_is_bounded_even_when_server_never_answers() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let _r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    m.kill_connections();
    m.set_mute_all(true); // accepts sockets, never answers
    let t0 = Instant::now();
    let e = s.send(b"x").await.unwrap_err();
    let took = t0.elapsed();
    assert!(matches!(e, RvError::Network(_)), "{e:?}");
    assert!(took <= Duration::from_secs(31), "took {took:?}");
}

#[tokio::test(start_paused = true)]
async fn send_without_ack_reconnects_and_resends() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let mut r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    m.mute_sender(&slot); // sender's socket goes half-open
    let t0 = Instant::now();
    s.send(b"resent").await.unwrap();
    assert!(t0.elapsed() >= Duration::from_secs(10), "should have waited for the ack timeout");
    assert_eq!(r.recv().await.unwrap(), b"resent");
}

#[tokio::test(start_paused = true)]
async fn silent_socket_is_detected_by_ping() {
    let m = mock_rv::spawn().await;
    let (mut s, slot) = Rendezvous::allocate(&m.url).await.unwrap();
    let mut r = Rendezvous::claim(&m.url, &slot).await.unwrap();
    s.wait_peer().await.unwrap();
    m.mute_sender(&slot);
    // Ping at 15 s, no sign of life by 25 s -> the client rejoins on its own.
    tokio::time::sleep(Duration::from_secs(40)).await;
    let t0 = Instant::now();
    s.send(b"alive").await.unwrap();
    // already rejoined by the ping watchdog, so no 10 s ack timeout is paid here
    assert!(t0.elapsed() < Duration::from_secs(5), "ping did not detect the dead socket");
    assert_eq!(r.recv().await.unwrap(), b"alive");
}

/// A server reply that is still on its way when we release must not reset the
/// connection: a reset makes the server lose the `release` it hasn't read yet.
#[tokio::test(flavor = "multi_thread")]
async fn release_survives_a_reply_in_flight() {
    use futures_util::{SinkExt, StreamExt};
    use std::time::{Duration, Instant};
    use tokio_tungstenite::tungstenite::Message;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let (released_tx, released) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        ws.next().await.unwrap().unwrap(); // allocate
        let allocated = r#"{"t":"allocated","slot":"000","token":"t"}"#;
        ws.send(Message::text(allocated)).await.unwrap();
        // Read nothing until the client has sent its release and our late
        // reply has reached it.
        released.await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = ws.send(Message::text(r#"{"t":"kept","expires_in":600}"#)).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        match ws.next().await {
            Some(Ok(Message::Text(t))) => t.as_str().to_string(),
            other => panic!("release lost: {other:?}"),
        }
    });
    let (seat, _) = Rendezvous::allocate(&url).await.unwrap();
    let at = Instant::now();
    seat.release().await.unwrap();
    assert!(at.elapsed() < Duration::from_millis(150), "the caller doesn't wait for the server");
    released_tx.send(()).unwrap();
    assert!(server.await.unwrap().contains("release"));
}
