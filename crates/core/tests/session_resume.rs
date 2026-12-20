//! `send::test_drop_after` is process-global, so this test lives in its own
//! test binary (= its own process) and can't disturb `session.rs`.

#[path = "support/mock_rv.rs"]
mod mock_rv;

use std::time::Duration;

use codedrop_core::code::Code;
use codedrop_core::events::Event;
use codedrop_core::net::RelayChoice;
use codedrop_core::send::{self, SendOutcome};
use codedrop_core::session::{self, Config};
use rand::RngCore;
use tokio::sync::mpsc::unbounded_channel;
use tokio_util::sync::CancellationToken;

const MIB: usize = 1024 * 1024;

#[tokio::test(flavor = "multi_thread")]
async fn resumes_after_connection_drop() {
    let rv = mock_rv::spawn().await;
    let cfg = Config {
        server_url: rv.url.clone(),
        device_name: "Laptop".into(),
        relay: RelayChoice::Disabled,
        link_base: "https://example.test/r".into(),
    };
    let src = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    let mut data = vec![0u8; 128 * MIB];
    rand::thread_rng().fill_bytes(&mut data);
    std::fs::write(src.path().join("big.bin"), &data).unwrap();

    send::test_drop_after(32 * MIB as u64);

    let run = async {
        let (stx, mut srx) = unbounded_channel();
        let handle = session::start_send(cfg.clone(), vec![src.path().join("big.bin")], stx);
        let code = loop {
            if let Event::Code { display, .. } = srx.recv().await.expect("a code") {
                break Code::parse(&display).unwrap();
            }
        };
        let offer = session::receive(&cfg, &code).await.unwrap();
        let (rtx, mut rrx) = unbounded_channel();
        let got = offer.accept(dest.path().to_path_buf(), rtx, CancellationToken::new()).await;
        assert_eq!(got, Ok(()));
        assert_eq!(handle.join().await, Ok(SendOutcome::Completed));
        for (side, rx) in [("sender", &mut srx), ("receiver", &mut rrx)] {
            let mut reconnecting = 0;
            let mut paths = 0;
            while let Ok(e) = rx.try_recv() {
                match e {
                    Event::Reconnecting => reconnecting += 1,
                    Event::Path(_) => paths += 1,
                    _ => {}
                }
            }
            assert_eq!(reconnecting, 1, "{side}");
            assert!(paths >= 2, "{side}: one Path per connection, saw {paths}");
        }
    };
    tokio::time::timeout(Duration::from_secs(120), run).await.expect("timed out");

    let got = std::fs::read(dest.path().join("big.bin")).unwrap();
    assert_eq!(blake3::hash(&got), blake3::hash(&data));
    assert!(!dest.path().join("big.bin.codedrop-part").exists());
}
