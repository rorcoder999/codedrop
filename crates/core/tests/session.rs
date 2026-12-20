//! The whole code-mode flow against the mock matching server, no relay.

mod support;

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use codedrop_core::code::Code;
use codedrop_core::events::{Event, EventTx};
use codedrop_core::net::{self, Connection, End, Net, PathKind, PeerAddr, RecvStream, RelayChoice, SendStream};
use codedrop_core::pake::{Channel, Handshake, Side};
use codedrop_core::receive;
use codedrop_core::rendezvous::Rendezvous;
use codedrop_core::send::{self, SendOutcome, TransferError};
use codedrop_core::session::{self, Config, SendHandle, SessionError};
use codedrop_core::wire::{
    decode_hello, encode_hello, write_msg, Control, FileEntry, Offer, Outgoing, ReceiverHello,
    SenderHello,
};
use rand::RngCore;
use support::mock_rv::{self, MockRv};
use tempfile::TempDir;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use tokio_util::sync::CancellationToken;

const MIB: usize = 1024 * 1024;
/// Generous bound on things that should happen at once.
const PROMPT: Duration = Duration::from_secs(5);

async fn within<T>(limit: Duration, what: &str, f: impl Future<Output = T>) -> T {
    tokio::time::timeout(limit, f).await.unwrap_or_else(|_| panic!("timed out: {what}"))
}

async fn prompt<T>(what: &str, f: impl Future<Output = T>) -> T {
    within(PROMPT, what, f).await
}

fn config(rv: &MockRv, name: &str) -> Config {
    Config {
        server_url: rv.url.clone(),
        device_name: name.into(),
        relay: RelayChoice::Disabled,
        link_base: "https://example.test/r".into(),
    }
}

fn random(n: usize) -> Vec<u8> {
    let mut v = vec![0u8; n];
    rand::thread_rng().fill_bytes(&mut v);
    v
}

/// A started send of one file, `a.bin`.
struct Sending {
    rv: MockRv,
    handle: SendHandle,
    events: UnboundedReceiver<Event>,
    code: Code,
    data: Vec<u8>,
    _src: TempDir,
    dest: TempDir,
}

async fn sending(size: usize) -> Sending {
    sending_named("a.bin", 1, size).await
}

/// Sends one file, `name`, selected `times` times.
async fn sending_named(name: &str, times: usize, size: usize) -> Sending {
    let rv = mock_rv::spawn().await;
    let src = tempfile::tempdir().unwrap();
    let data = random(size);
    std::fs::write(src.path().join(name), &data).unwrap();
    let (tx, mut events) = unbounded_channel();
    let selection = vec![src.path().join(name); times];
    let handle = session::start_send(config(&rv, "Laptop"), selection, tx);
    let code = prompt("code", async {
        loop {
            if let Event::Code { display, link } = events.recv().await.expect("a code") {
                let code = Code::parse(&display).unwrap();
                assert_eq!(link, format!("https://example.test/r#{}", code.digits()));
                break code;
            }
        }
    })
    .await;
    Sending { rv, handle, events, code, data, _src: src, dest: tempfile::tempdir().unwrap() }
}

impl Sending {
    async fn receive(&self) -> Result<session::IncomingOffer, SessionError> {
        let cfg = config(&self.rv, "Phone");
        within(Duration::from_secs(20), "receive", session::receive(&cfg, &self.code)).await
    }

    fn dest(&self) -> PathBuf {
        self.dest.path().to_path_buf()
    }
}

/// A claim on the slot soon finds nothing: it was freed.
async fn assert_slot_freed(rv: &MockRv, code: &Code) {
    prompt("slot freed", async {
        loop {
            match session::receive(&config(rv, "Phone"), code).await {
                Err(SessionError::CodeNotFound) => break,
                // The release is still on its way to the server.
                Err(SessionError::CodeInUse | SessionError::Network(_)) => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                other => panic!("slot still there: {other:?}"),
            }
        }
    })
    .await
}

async fn wait_event(rx: &mut UnboundedReceiver<Event>, what: &str, f: impl Fn(&Event) -> bool) {
    within(Duration::from_secs(30), what, async {
        while !f(&rx.recv().await.unwrap_or_else(|| panic!("events ended before: {what}"))) {}
    })
    .await
}

fn events() -> (EventTx, UnboundedReceiver<Event>) {
    unbounded_channel()
}

/// Both PAKE messages, by hand.
async fn raw_handshake(rv: &mut Rendezvous, code: &Code, side: Side) -> Channel {
    let (hs, msg) = Handshake::start(code, side);
    rv.send(&msg).await.unwrap();
    let pending = hs.finish(&rv.recv().await.unwrap()).unwrap();
    rv.send(&pending.my_confirm()).await.unwrap();
    pending.verify(&rv.recv().await.unwrap()).unwrap()
}

/// A receiver driven by hand, up to the point where it knows the sender's address.
async fn raw_receiver(rv: &MockRv, code: &Code) -> (Net, SenderHello) {
    let net = Net::bind(&RelayChoice::Disabled).await.unwrap();
    let mut seat = Rendezvous::claim(&rv.url, code.slot()).await.unwrap();
    let mut ch = raw_handshake(&mut seat, code, Side::Receiver).await;
    let hello = decode_hello(&ch.open(&seat.recv().await.unwrap()).unwrap()).unwrap();
    let mine = ch.seal(&encode_hello(&ReceiverHello { id: net.id() }));
    let _ = seat.send(&mine).await; // the sender may free the slot before the ack
    (net, hello)
}

/// A sender driven by hand: returns its code, and a future that pairs with the
/// receiver and gives the sender's `Net` and the receiver's id.
async fn raw_sender(
    rv: &MockRv,
) -> (Code, impl Future<Output = (Net, codedrop_core::net::PeerId)>) {
    let (mut seat, slot) = Rendezvous::allocate(&rv.url).await.unwrap();
    let code = Code::new(&slot, &Code::generate_secret()).unwrap();
    let c = code.clone();
    let pair = async move {
        let net = Net::bind(&RelayChoice::Disabled).await.unwrap();
        seat.wait_peer().await.unwrap();
        let mut ch = raw_handshake(&mut seat, &c, Side::Sender).await;
        let hello = SenderHello { addr: net.addr().await, device_name: "Raw".into() };
        let _ = seat.send(&ch.seal(&encode_hello(&hello))).await;
        let peer: ReceiverHello =
            decode_hello(&ch.open(&seat.recv().await.unwrap()).unwrap()).unwrap();
        (net, peer.id)
    };
    (code, pair)
}

fn forged(path: &str, size: u64) -> Arc<Outgoing> {
    let files = vec![FileEntry { path: path.into(), size }];
    Arc::new(Outgoing {
        sources: vec![PathBuf::from("nowhere")],
        offer: Offer { files, ..Default::default() },
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn code_flow_end_to_end() {
    let mut s = sending(5 * MIB + 17).await;
    let offer = s.receive().await.unwrap();
    assert_eq!(offer.sender_name(), "Laptop");
    assert_eq!(offer.offer().files, vec![FileEntry { path: "a.bin".into(), size: s.data.len() as u64 }]);
    let (tx, mut rx) = events();
    let got = within(Duration::from_secs(60), "accept", offer.accept(s.dest(), tx, CancellationToken::new())).await;
    assert_eq!(got, Ok(()));
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Completed));
    assert!(std::fs::read(s.dest.path().join("a.bin")).unwrap() == s.data);

    let mut seen = Vec::new();
    while let Ok(e) = rx.try_recv() {
        seen.push(e);
    }
    assert_eq!(seen.first(), Some(&Event::Path(PathKind::Direct)));
    assert_eq!(seen.last(), Some(&Event::Finished));
    let mut sender_seen = Vec::new();
    while let Ok(e) = s.events.try_recv() {
        sender_seen.push(e);
    }
    assert_eq!(sender_seen.first(), Some(&Event::PeerJoined));
    assert!(matches!(sender_seen.get(1), Some(Event::Path(_))), "{sender_seen:?}");
}

/// The sender frees the slot as soon as it has the receiver's hello, which can
/// be before the server acknowledged that hello to the receiver.
#[tokio::test(flavor = "multi_thread")]
async fn slot_freed_before_the_last_ack_is_fine() {
    let s = sending(10).await;
    s.rv.free_slot_after_claimer_msgs(3); // PAKE, confirm, hello
    let offer = s.receive().await.unwrap();
    prompt("decline", offer.decline()).await;
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Declined));
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_code_burns_on_both_sides() {
    let s = sending(10).await;
    let wrong = if s.code.secret() == "00000" { "00001" } else { "00000" };
    let wrong = Code::new(s.code.slot(), wrong).unwrap();
    let got = prompt("receive", session::receive(&config(&s.rv, "Phone"), &wrong)).await;
    assert_eq!(got.unwrap_err(), SessionError::WrongCode);
    assert_eq!(prompt("join", s.handle.join()).await, Err(SessionError::WrongCode));
    assert_slot_freed(&s.rv, &s.code).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_handshake_burns_the_code() {
    let s = sending(10).await;
    let mut seat = Rendezvous::claim(&s.rv.url, s.code.slot()).await.unwrap();
    seat.send(b"not a PAKE message").await.unwrap();
    let pake = seat.recv().await.unwrap();
    // The other side still gets a confirm that fails, not just silence.
    let confirm = prompt("confirm", seat.recv()).await.unwrap();
    let (hs, _) = Handshake::start(&s.code, Side::Receiver);
    assert!(hs.finish(&pake).unwrap().verify(&confirm).is_err());
    assert_eq!(prompt("join", s.handle.join()).await, Err(SessionError::WrongCode));
    assert_slot_freed(&s.rv, &s.code).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_code() {
    let rv = mock_rv::spawn().await;
    let code = Code::parse("99912345").unwrap();
    let got = prompt("receive", session::receive(&config(&rv, "Phone"), &code)).await;
    assert_eq!(got.unwrap_err(), SessionError::CodeNotFound);
}

#[tokio::test(flavor = "multi_thread")]
async fn version_mismatch_is_clear() {
    let _version = session::test_force_hello_version(2);
    let s = sending(10).await;
    assert_eq!(s.receive().await.unwrap_err(), SessionError::VersionMismatch);
    assert_eq!(prompt("join", s.handle.join()).await, Err(SessionError::VersionMismatch));
}

#[tokio::test(flavor = "multi_thread")]
async fn decline_reaches_sender() {
    let s = sending(10).await;
    let offer = s.receive().await.unwrap();
    prompt("decline", offer.decline()).await;
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Declined));
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_offer_ends_the_send() {
    let s = sending(10).await;
    drop(s.receive().await.unwrap());
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
}

#[tokio::test(flavor = "multi_thread")]
async fn no_space_declines() {
    let rv = mock_rv::spawn().await;
    let (code, pair) = raw_sender(&rv).await;
    let cfg = config(&rv, "Phone");
    let sender = async {
        let (net, peer) = pair.await;
        let conn = net.accept_from(peer).await.unwrap();
        let (tx, _rx) = events();
        let r = send::serve(conn, forged("a.bin", 1 << 60), tx, CancellationToken::new()).await;
        net.close().await;
        r
    };
    let dest = tempfile::tempdir().unwrap();
    let receiver = async {
        let offer = session::receive(&cfg, &code).await.unwrap();
        offer.accept(dest.path().to_path_buf(), events().0, CancellationToken::new()).await
    };
    let (sent, got) = within(Duration::from_secs(20), "both", async { tokio::join!(sender, receiver) }).await;
    assert_eq!(sent, Ok(SendOutcome::Declined));
    assert!(matches!(got, Err(SessionError::NoSpace { need, .. }) if need == 1 << 60), "{got:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn unsafe_path_declines() {
    let rv = mock_rv::spawn().await;
    let (code, pair) = raw_sender(&rv).await;
    let cfg = config(&rv, "Phone");
    let sender = async {
        let (net, peer) = pair.await;
        let conn = net.accept_from(peer).await.unwrap();
        let (tx, _rx) = events();
        let r = send::serve(conn, forged("../evil", 3), tx, CancellationToken::new()).await;
        net.close().await;
        r
    };
    let dest = tempfile::tempdir().unwrap();
    let receiver = async {
        let offer = session::receive(&cfg, &code).await.unwrap();
        offer.accept(dest.path().to_path_buf(), events().0, CancellationToken::new()).await
    };
    let (sent, got) = within(Duration::from_secs(20), "both", async { tokio::join!(sender, receiver) }).await;
    assert_eq!(sent, Ok(SendOutcome::Declined));
    assert!(matches!(got, Err(SessionError::Io(_))), "{got:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_before_peer_joins() {
    let s = sending(10).await;
    s.handle.cancel();
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
    assert_slot_freed(&s.rv, &s.code).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_right_after_start() {
    let rv = mock_rv::spawn().await;
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("a"), b"a").unwrap();
    let handle = session::start_send(config(&rv, "Laptop"), vec![src.path().join("a")], events().0);
    handle.cancel();
    assert_eq!(prompt("join", handle.join()).await, Ok(SendOutcome::Cancelled));
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_handle_cancels() {
    let Sending { rv, handle, code, .. } = sending(10).await;
    drop(handle);
    assert_slot_freed(&rv, &code).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_during_handshake() {
    let mut s = sending(10).await;
    let mut seat = Rendezvous::claim(&s.rv.url, s.code.slot()).await.unwrap();
    wait_event(&mut s.events, "peer joined", |e| *e == Event::PeerJoined).await;
    seat.recv().await.unwrap(); // the sender now waits for our PAKE message
    s.handle.cancel();
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
    assert_slot_freed(&s.rv, &s.code).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_while_waiting_for_accept() {
    let s = sending(10).await;
    let offer = s.receive().await.unwrap();
    s.handle.cancel();
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
    // Accepting now fails at once instead of trying to reconnect.
    let dest = s.dest.path().to_path_buf();
    let got = prompt("accept", offer.accept(dest, events().0, CancellationToken::new())).await;
    assert_eq!(got, Err(SessionError::Cancelled));
}

#[tokio::test(flavor = "multi_thread")]
async fn sender_cancels_mid_transfer() {
    let s = sending(256 * MIB).await;
    let offer = s.receive().await.unwrap();
    let (tx, mut rx) = events();
    let got = tokio::spawn(offer.accept(s.dest(), tx, CancellationToken::new()));
    wait_event(&mut rx, "progress", |e| matches!(e, Event::Progress { done, .. } if *done > 0)).await;
    s.handle.cancel();
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
    assert_eq!(prompt("accept", got).await.unwrap(), Err(SessionError::Cancelled));
    assert_eq!(std::fs::read_dir(s.dest.path()).unwrap().count(), 0, "part left behind");
}

#[tokio::test(flavor = "multi_thread")]
async fn receiver_cancels_mid_transfer() {
    let s = sending(256 * MIB).await;
    let offer = s.receive().await.unwrap();
    let (tx, mut rx) = events();
    let cancel = CancellationToken::new();
    let got = tokio::spawn(offer.accept(s.dest(), tx, cancel.clone()));
    wait_event(&mut rx, "progress", |e| matches!(e, Event::Progress { done, .. } if *done > 0)).await;
    cancel.cancel();
    assert_eq!(prompt("accept", got).await.unwrap(), Err(SessionError::Cancelled));
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
    assert_eq!(std::fs::read_dir(s.dest.path()).unwrap().count(), 0, "part left behind");
}

/// R16: a new connection from the same receiver replaces the old one at once,
/// although the old one still looks alive.
#[tokio::test(flavor = "multi_thread")]
async fn reconnecting_receiver_is_served() {
    let mut s = sending(MIB).await;
    let (net, hello) = raw_receiver(&s.rv, &s.code).await;
    let old = net.connect(hello.addr.clone()).await.unwrap();
    let (_old_ctl, offer) = receive::fetch_offer(&old).await.unwrap();

    let new = net.connect(hello.addr).await.unwrap();
    let (mut ctl, again) = prompt("offer on the new connection", receive::fetch_offer(&new)).await.unwrap();
    assert_eq!(again, offer);
    prompt("old connection closed", old.closed()).await;
    wait_event(&mut s.events, "reconnecting", |e| *e == Event::Reconnecting).await;

    let plan = receive::plan(&again, s.dest.path()).unwrap();
    receive::send_accept(&mut ctl).await.unwrap();
    receive::download(&new, &mut ctl, &plan, &events().0, &CancellationToken::new()).await.unwrap();
    assert!(std::fs::read(s.dest.path().join("a.bin")).unwrap() == s.data);
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Completed));
    net.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_while_sender_waits_for_a_reconnect() {
    let mut s = sending(MIB).await;
    let (net, hello) = raw_receiver(&s.rv, &s.code).await;
    let conn = net.connect(hello.addr).await.unwrap();
    let (_ctl, _) = receive::fetch_offer(&conn).await.unwrap();
    conn.close(0u32.into(), b"gone");
    wait_event(&mut s.events, "reconnecting", |e| *e == Event::Reconnecting).await;
    s.handle.cancel();
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
    net.close().await;
}

/// Runs a receiver against a hand-driven sender that drops the first
/// connection before the receiver accepts, then calls `then`. The receiver has
/// part of the file from an earlier try. Returns its result, whether that part
/// is still there, and how long it took after `then`.
async fn receiver_after_drop<F, Fut>(
    cancel: CancellationToken,
    then: F,
) -> (Result<(), SessionError>, bool, Duration)
where
    F: FnOnce(Net, codedrop_core::net::PeerId) -> Fut,
    Fut: Future<Output = ()>,
{
    let rv = mock_rv::spawn().await;
    let (code, pair) = raw_sender(&rv).await;
    let cfg = config(&rv, "Phone");
    let dest = tempfile::tempdir().unwrap();
    let part = dest.path().join("a.bin.codedrop-part");
    std::fs::write(&part, b"ab").unwrap();
    let (tx, mut rx) = events();
    let sender = async {
        let (net, peer) = pair.await;
        let conn = net.accept_from(peer).await.unwrap();
        let serve = send::serve(conn.clone(), forged("a.bin", 5), events().0, CancellationToken::new());
        tokio::select! {
            _ = serve => {}
            _ = tokio::time::sleep(Duration::from_millis(300)) => {}
        }
        conn.close(0u32.into(), b"lost");
        wait_event(&mut rx, "reconnecting", |e| *e == Event::Reconnecting).await;
        let at = Instant::now();
        then(net, peer).await;
        at
    };
    let receiver = async {
        let offer = session::receive(&cfg, &code).await.unwrap();
        // Let the first connection drop while the user is still deciding.
        tokio::time::sleep(Duration::from_millis(600)).await;
        let r = offer.accept(dest.path().to_path_buf(), tx, cancel).await;
        (r, Instant::now())
    };
    let (at, (r, done)) =
        within(Duration::from_secs(30), "both sides", async { tokio::join!(sender, receiver) }).await;
    (r, part.exists(), done.saturating_duration_since(at))
}

#[tokio::test(flavor = "multi_thread")]
async fn receiver_cancel_interrupts_backoff() {
    let cancel = CancellationToken::new();
    let c = cancel.clone();
    let (r, part_left, took) = receiver_after_drop(cancel, |net, _| async move {
        net.close().await; // nobody will ever answer
        c.cancel();
    })
    .await;
    assert_eq!(r, Err(SessionError::Cancelled));
    assert!(!part_left, "cancelling deletes partial files");
    assert!(took < PROMPT, "{took:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn receiver_cancel_interrupts_waiting_for_an_offer() {
    let cancel = CancellationToken::new();
    let c = cancel.clone();
    let (r, _, took) = receiver_after_drop(cancel, |net, peer| async move {
        let conn = net.accept_from(peer).await.unwrap();
        let _streams = conn.accept_bi().await.unwrap(); // it now waits for our offer
        c.cancel();
        assert_ended(&conn, End::Cancelled).await;
    })
    .await;
    assert_eq!(r, Err(SessionError::Cancelled));
    assert!(took < PROMPT, "{took:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn changed_offer_after_reconnect_fails() {
    let (r, part_left, _) = receiver_after_drop(CancellationToken::new(), |net, peer| async move {
        let conn = net.accept_from(peer).await.unwrap();
        let r = send::serve(conn, forged("other.bin", 5), events().0, CancellationToken::new()).await;
        assert_eq!(r, Err(TransferError::Disconnected));
        net.close().await;
    })
    .await;
    assert!(matches!(r, Err(SessionError::Network(_))), "{r:?}");
    assert!(part_left, "an error keeps partial files, so a new send can resume them");
}

#[tokio::test]
async fn keep_waiting_works_while_waiting() {
    let s = sending(10).await;
    assert_eq!(s.rv.keeps(), 0);
    s.handle.keep_waiting();
    let reached = |n: u64| {
        let rv = &s.rv;
        async move {
            while rv.keeps() < n {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    };
    prompt("first keep", reached(1)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Nine minutes later it keeps again, without being asked.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(541)).await;
    tokio::time::resume();
    prompt("second keep", reached(2)).await;
    // And a peer can still join.
    let offer = s.receive().await.unwrap();
    prompt("decline", offer.decline()).await;
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Declined));
}

#[tokio::test]
async fn silent_peer_times_out() {
    let mut s = sending(10).await;
    let mut seat = Rendezvous::claim(&s.rv.url, s.code.slot()).await.unwrap();
    seat.recv().await.unwrap();
    wait_event(&mut s.events, "peer joined", |e| *e == Event::PeerJoined).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    let r = prompt("join", s.handle.join()).await;
    assert!(matches!(r, Err(SessionError::Network(_))), "{r:?}");
}

/// Connects and says `Ready` by hand; reads nothing.
async fn raw_ready(net: &Net, addr: PeerAddr) -> (Connection, SendStream, RecvStream) {
    let conn = net.connect(addr).await.unwrap();
    let (mut send, recv) = conn.open_bi().await.unwrap();
    write_msg(&mut send, &Control::Ready).await.unwrap();
    (conn, send, recv)
}

async fn assert_ended(conn: &Connection, why: End) {
    prompt("connection closed", conn.closed()).await;
    assert_eq!(net::peer_end(conn), Some(why));
}

/// The offer doesn't fit the stream's flow-control window, so writing it blocks.
#[tokio::test(flavor = "multi_thread")]
async fn cancel_while_the_peer_does_not_read_a_large_offer() {
    let s = sending_named(&"n".repeat(150), 20_000, 1).await;
    let (net, hello) = raw_receiver(&s.rv, &s.code).await;
    let (conn, _send, mut recv) = raw_ready(&net, hello.addr).await;
    let mut len = [0u8; 4];
    prompt("offer started", recv.read_exact(&mut len)).await.unwrap();
    assert!(u32::from_be_bytes(len) > 2_500_000);
    s.handle.cancel();
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
    assert_ended(&conn, End::Cancelled).await;
    net.close().await;
}

/// The receiver closes its side while a file it asked for, and doesn't read, is
/// still being sent.
#[tokio::test(flavor = "multi_thread")]
async fn cancel_while_the_peer_does_not_read_a_file() {
    let mut s = sending(64 * MIB).await;
    let (net, hello) = raw_receiver(&s.rv, &s.code).await;
    let (conn, mut send, _recv) = raw_ready(&net, hello.addr).await;
    write_msg(&mut send, &Control::Accept).await.unwrap();
    write_msg(&mut send, &Control::Request { file: 0, offset: 0 }).await.unwrap();
    wait_event(&mut s.events, "progress", |e| matches!(e, Event::Progress { done, .. } if *done > 0)).await;
    send.finish().unwrap();
    prompt("finish received", send.stopped()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    s.handle.cancel();
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
    assert_ended(&conn, End::Cancelled).await;
    net.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_while_the_peer_says_nothing() {
    let mut s = sending(10).await;
    let (net, hello) = raw_receiver(&s.rv, &s.code).await;
    let conn = net.connect(hello.addr).await.unwrap();
    wait_event(&mut s.events, "connected", |e| matches!(e, Event::Path(_))).await;
    s.handle.cancel();
    assert_eq!(prompt("join", s.handle.join()).await, Ok(SendOutcome::Cancelled));
    assert_ended(&conn, End::Cancelled).await;
    net.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn canceller_works_while_join_is_awaited() {
    let s = sending(10).await;
    let canceller = s.handle.canceller();
    let joined = tokio::spawn(s.handle.join());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!joined.is_finished());
    canceller.clone().cancel();
    assert_eq!(prompt("join", joined).await.unwrap(), Ok(SendOutcome::Cancelled));
    assert_slot_freed(&s.rv, &s.code).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_canceller_does_not_keep_a_dropped_handle_alive() {
    let Sending { rv, handle, code, .. } = sending(10).await;
    let _canceller = handle.canceller();
    drop(handle);
    assert_slot_freed(&rv, &code).await;
}

/// Lets `secs` seconds pass in a moment, second by second, so that live
/// connections still get their keep-alives through. Needs a current-thread runtime.
async fn fast_forward(secs: u64) {
    for _ in 0..secs {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::time::resume();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn sender_that_never_offers_times_out() {
    let rv = mock_rv::spawn().await;
    let (code, pair) = raw_sender(&rv).await;
    let cfg = config(&rv, "Phone");
    let got = tokio::spawn(async move { session::receive(&cfg, &code).await.map(|_| ()) });
    let (net, peer) = pair.await;
    let conn = net.accept_from(peer).await.unwrap();
    let _streams = conn.accept_bi().await.unwrap();
    fast_forward(25).await;
    assert!(conn.close_reason().is_none(), "gave up early, or the connection died by itself");
    fast_forward(6).await;
    let got = prompt("receive", got).await.unwrap();
    assert_eq!(got, Err(SessionError::Network("the other device did not answer".into())));
    assert_ended(&conn, End::Failed).await;
    net.close().await;
}

/// A framed offer message, to be sent in pieces.
fn offer_bytes(out: &Outgoing) -> Vec<u8> {
    let body = postcard::to_stdvec(&Control::Offer(out.offer.clone())).unwrap();
    let mut framed = (body.len() as u32).to_be_bytes().to_vec();
    framed.extend(body);
    framed
}

/// Each piece comes 20 s after the last one: slow, but never 30 s of silence.
#[tokio::test]
async fn an_offer_that_trickles_in_is_not_cut_off() {
    let rv = mock_rv::spawn().await;
    let (code, pair) = raw_sender(&rv).await;
    let cfg = config(&rv, "Phone");
    let got = tokio::spawn(async move { session::receive(&cfg, &code).await });
    let (net, peer) = pair.await;
    let conn = net.accept_from(peer).await.unwrap();
    let (mut send, _recv) = conn.accept_bi().await.unwrap();
    let out = forged(&"n".repeat(200), 5);
    for piece in offer_bytes(&out).chunks(60) {
        fast_forward(20).await;
        send.write_all(piece).await.unwrap();
    }
    let offer = prompt("receive", got).await.unwrap().unwrap();
    assert_eq!(*offer.offer(), out.offer);
    drop(offer);
    net.close().await;
}

#[tokio::test]
async fn an_offer_that_stops_halfway_times_out() {
    let rv = mock_rv::spawn().await;
    let (code, pair) = raw_sender(&rv).await;
    let cfg = config(&rv, "Phone");
    let got = tokio::spawn(async move { session::receive(&cfg, &code).await.map(|_| ()) });
    let (net, peer) = pair.await;
    let conn = net.accept_from(peer).await.unwrap();
    let (mut send, _recv) = conn.accept_bi().await.unwrap();
    fast_forward(20).await;
    send.write_all(&offer_bytes(&forged("a.bin", 5))[..6]).await.unwrap();
    fast_forward(25).await;
    assert!(conn.close_reason().is_none(), "the limit starts again with every byte");
    fast_forward(6).await;
    let got = prompt("receive", got).await.unwrap();
    assert_eq!(got, Err(SessionError::Network("the other device did not answer".into())));
    net.close().await;
}

#[tokio::test]
async fn redial_moves_on_from_a_connection_without_an_offer() {
    let rv = mock_rv::spawn().await;
    let (code, pair) = raw_sender(&rv).await;
    let cfg = config(&rv, "Phone");
    let dest = tempfile::tempdir().unwrap();
    let to = dest.path().to_path_buf();
    let got = tokio::spawn(async move {
        let offer = session::receive(&cfg, &code).await?;
        offer.accept(to, events().0, CancellationToken::new()).await
    });
    let (net, peer) = pair.await;
    let out = forged("a.bin", 5);
    // The first connection works until the receiver has accepted.
    let first = net.accept_from(peer).await.unwrap();
    let (mut send, mut recv) = first.accept_bi().await.unwrap();
    for expected in [Control::Ready, Control::Accept] {
        let msg: Control = codedrop_core::wire::read_msg(&mut recv).await.unwrap();
        assert_eq!(msg, expected);
        if msg == Control::Ready {
            write_msg(&mut send, &Control::Offer(out.offer.clone())).await.unwrap();
        }
    }
    net::end(&first, End::Lost);
    // The second one is accepted, but nobody answers on it.
    let second = net.accept_from(peer).await.unwrap();
    let _streams = second.accept_bi().await.unwrap();
    fast_forward(31).await;
    prompt("second connection given up", second.closed()).await;
    let third = within(Duration::from_secs(10), "third connection", net.accept_from(peer)).await.unwrap();
    let served = send::serve(third, out, events().0, CancellationToken::new()).await;
    assert_eq!(served, Ok(SendOutcome::Completed));
    assert_eq!(prompt("accept", got).await.unwrap(), Ok(()));
    net.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_file_is_reported() {
    let rv = mock_rv::spawn().await;
    let handle = session::start_send(config(&rv, "Laptop"), vec![PathBuf::from("no/such/file")], events().0);
    let r = prompt("join", handle.join()).await;
    assert!(matches!(r, Err(SessionError::Io(_))), "{r:?}");
}
