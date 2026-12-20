//! `send::test_drop_after` is process-global, so its test lives in its own
//! test binary (= its own process) and can't disturb `transfer.rs`.

use std::sync::Arc;
use std::time::Duration;

use codedrop_core::net::{Net, RelayChoice};
use codedrop_core::receive::{self, TransferError};
use codedrop_core::scan::scan;
use codedrop_core::send::{self, SendOutcome};
use rand::RngCore;
use tokio::sync::mpsc::unbounded_channel;
use tokio_util::sync::CancellationToken;

const MIB: usize = 1024 * 1024;

#[tokio::test(flavor = "multi_thread")]
async fn dropped_connection_resumes_with_same_plan() {
    let src = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    let mut data = vec![0u8; 32 * MIB];
    rand::thread_rng().fill_bytes(&mut data);
    std::fs::write(src.path().join("big.bin"), &data).unwrap();
    let out = Arc::new(scan(&[src.path().join("big.bin")]).unwrap());

    let snd = Net::bind(&RelayChoice::Disabled).await.unwrap();
    let rcv = Net::bind(&RelayChoice::Disabled).await.unwrap();
    let addr = snd.addr().await;
    let rid = rcv.id();
    let (rtx, _rrx) = unbounded_channel();
    let never = CancellationToken::new();

    send::test_drop_after(8 * MIB as u64);

    // First attempt: the sender drops the connection after 8 MiB.
    let (stx, _srx) = unbounded_channel();
    let sender = async {
        let conn = snd.accept_from(rid).await.unwrap();
        send::serve(conn, out.clone(), stx, CancellationToken::new()).await
    };
    let receiver = async {
        let conn = rcv.connect(addr.clone()).await.unwrap();
        let (mut ctl, offer) = receive::fetch_offer(&conn).await.unwrap();
        let plan = receive::plan(&offer, dest.path()).unwrap();
        receive::send_accept(&mut ctl).await.unwrap();
        let r = receive::download(&conn, &mut ctl, &plan, &rtx, &never).await;
        (r, plan)
    };
    let (sent, (got, plan)) =
        tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(sender, receiver) })
            .await
            .unwrap();
    assert!(matches!(got, Err(TransferError::Disconnected)), "{got:?}");
    assert!(matches!(sent, Err(TransferError::Disconnected)), "{sent:?}");
    let part = dest.path().join("big.bin.codedrop-part");
    let kept = std::fs::metadata(&part).expect("part kept").len();
    assert!(kept > 0);
    let first = send::test_bytes_streamed(rid);

    // Second attempt on a new connection with the SAME plan resumes.
    let (stx, _srx) = unbounded_channel();
    let sender = async {
        let conn = snd.accept_from(rid).await.unwrap();
        send::serve(conn, out.clone(), stx, CancellationToken::new()).await
    };
    let receiver = async {
        let conn = rcv.connect(addr).await.unwrap();
        let (mut ctl, offer) = receive::fetch_offer(&conn).await.unwrap();
        assert_eq!(offer, out.offer);
        receive::send_accept(&mut ctl).await.unwrap();
        receive::download(&conn, &mut ctl, &plan, &rtx, &never).await
    };
    let (sent, got) =
        tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(sender, receiver) })
            .await
            .unwrap();
    assert!(got.is_ok(), "{got:?}");
    assert!(matches!(sent, Ok(SendOutcome::Completed)), "{sent:?}");
    assert_eq!(blake3::hash(&std::fs::read(dest.path().join("big.bin")).unwrap()), blake3::hash(&data));
    assert!(!part.exists());
    let second = send::test_bytes_streamed(rid) - first;
    assert!(second <= data.len() as u64 - kept, "re-sent {second}, part had {kept}");
}
