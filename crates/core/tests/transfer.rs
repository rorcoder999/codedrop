//! Code-mode transfer over two loopback `Net`s (no relay).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use codedrop_core::events::Event;
use codedrop_core::net::{Net, RelayChoice};
use codedrop_core::receive::{self, Plan, TransferError};
use codedrop_core::scan::scan;
use codedrop_core::send::{self, SendOutcome};
use codedrop_core::wire::{FileEntry, Offer, Outgoing};
use rand::RngCore;
use tempfile::TempDir;
use tokio::sync::mpsc::unbounded_channel;
use tokio_util::sync::CancellationToken;

const LIMIT: Duration = Duration::from_secs(120);
const MIB: usize = 1024 * 1024;

fn random(n: usize) -> Vec<u8> {
    let mut v = vec![0u8; n];
    rand::thread_rng().fill_bytes(&mut v);
    v
}

fn b3(p: &Path) -> blake3::Hash {
    blake3::hash(&std::fs::read(p).unwrap_or_else(|e| panic!("{}: {e}", p.display())))
}

/// Every `*.codedrop-part` file under `dir`.
fn parts(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else if p.to_string_lossy().ends_with(".codedrop-part") {
                found.push(p);
            }
        }
    }
    found
}

struct Setup {
    snd: Net,
    rcv: Net,
    out: Outgoing,
    src: TempDir,
    dest: TempDir,
}

/// Writes `files` (path relative to a source dir, contents) and `dirs` into a
/// fresh source dir, scans `select` (relative to it) and binds two `Net`s.
async fn setup(files: &[(&str, Vec<u8>)], dirs: &[&str], select: &[&str]) -> Setup {
    let src = tempfile::tempdir().unwrap();
    for (rel, data) in files {
        let p = src.path().join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, data).unwrap();
    }
    for d in dirs {
        std::fs::create_dir_all(src.path().join(d)).unwrap();
    }
    let sel: Vec<PathBuf> = select.iter().map(|s| src.path().join(s)).collect();
    let out = scan(&sel).unwrap();
    Setup {
        snd: Net::bind(&RelayChoice::Disabled).await.unwrap(),
        rcv: Net::bind(&RelayChoice::Disabled).await.unwrap(),
        out,
        src,
        dest: tempfile::tempdir().unwrap(),
    }
}

struct Run {
    sent: Result<SendOutcome, TransferError>,
    got: Result<(), TransferError>,
    events: Vec<Event>,
    plan: Plan,
}

/// One full transfer: accept → offer → plan → accept → download.
async fn run(s: &Setup, cancel_rcv: CancellationToken) -> Run {
    run_into(s, s.dest.path(), cancel_rcv, |_| {}).await
}

/// Like `run`, into `dest`, calling `between` after planning and before downloading.
async fn run_into(
    s: &Setup,
    dest: &Path,
    cancel_rcv: CancellationToken,
    between: impl FnOnce(&Plan),
) -> Run {
    let addr = s.snd.addr().await;
    let rid = s.rcv.id();
    let (stx, _srx) = unbounded_channel();
    let (rtx, mut rrx) = unbounded_channel();
    let out = Arc::new(s.out.clone());
    let sender = async {
        let conn = s.snd.accept_from(rid).await.unwrap();
        send::serve(conn, out, stx, CancellationToken::new()).await
    };
    let receiver = async {
        let conn = s.rcv.connect(addr).await.unwrap();
        let (mut ctl, offer) = receive::fetch_offer(&conn).await.unwrap();
        assert_eq!(offer, s.out.offer);
        let plan = receive::plan(&offer, dest).unwrap();
        between(&plan);
        receive::send_accept(&mut ctl).await.unwrap();
        let r = receive::download(&conn, &mut ctl, &plan, &rtx, &cancel_rcv).await;
        (r, plan)
    };
    let (sent, (got, plan)) = tokio::time::timeout(LIMIT, async { tokio::join!(sender, receiver) })
        .await
        .expect("transfer timed out");
    let mut events = Vec::new();
    while let Ok(e) = rrx.try_recv() {
        events.push(e);
    }
    Run { sent, got, events, plan }
}

#[tokio::test(flavor = "multi_thread")]
async fn sends_files_and_folders_bit_exact() {
    let s = setup(
        &[
            ("proj/empty.txt", vec![]),
            ("proj/sub/mid.bin", random(300 * 1024)),
            ("big.bin", random(64 * MIB)),
        ],
        &["proj/emptydir"],
        &["proj", "big.bin"],
    )
    .await;
    let r = run(&s, CancellationToken::new()).await;
    assert!(matches!(r.sent, Ok(SendOutcome::Completed)), "{:?}", r.sent);
    assert!(r.got.is_ok(), "{:?}", r.got);
    for rel in ["proj/empty.txt", "proj/sub/mid.bin", "big.bin"] {
        assert_eq!(b3(&s.dest.path().join(rel)), b3(&s.src.path().join(rel)), "{rel}");
    }
    assert!(parts(s.dest.path()).is_empty(), "{:?}", parts(s.dest.path()));
    assert!(s.dest.path().join("proj/emptydir").is_dir());
    let finished = r.events.iter().filter(|e| matches!(e, Event::FileFinished { .. })).count();
    assert_eq!(finished, 3, "{:?}", r.events);
    assert_eq!(r.events.iter().filter(|e| **e == Event::Finished).count(), 1);
    assert_eq!(r.events.last(), Some(&Event::Finished));
    let total = s.out.offer.total_size();
    let last_progress = r.events.iter().rev().find_map(|e| match e {
        Event::Progress { done, total, .. } => Some((*done, *total)),
        _ => None,
    });
    assert_eq!(last_progress, Some((total, total)));
    assert_eq!(r.plan.files.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn same_name_files_both_arrive() {
    let one = random(10_000);
    let two = random(20_000);
    let s = setup(
        &[("d1/a.txt", one.clone()), ("d2/a.txt", two.clone())],
        &[],
        &["d1/a.txt", "d2/a.txt"],
    )
    .await;
    let r = run(&s, CancellationToken::new()).await;
    assert!(r.got.is_ok(), "{:?}", r.got);
    assert_eq!(std::fs::read(s.dest.path().join("a.txt")).unwrap(), one);
    assert_eq!(std::fs::read(s.dest.path().join("a (1).txt")).unwrap(), two);
}

#[test]
fn same_folder_twice_dedupes_every_file() {
    let dest = tempfile::tempdir().unwrap();
    std::fs::create_dir(dest.path().join("Photos")).unwrap();
    let f = |p: &str| FileEntry { path: p.into(), size: 1 };
    let offer = Offer {
        files: vec![f("pics/x.jpg"), f("pics/x.jpg"), f("Photos/y.jpg"), f("Photos/y.jpg")],
        empty_dirs: vec!["Photos/empty".into()],
        skipped: vec![],
    };
    let plan = receive::plan(&offer, dest.path()).unwrap();
    let rels: Vec<&str> = plan.files.iter().map(|p| p.rel.as_str()).collect();
    assert_eq!(rels, ["pics/x.jpg", "pics/x (1).jpg", "Photos (1)/y.jpg", "Photos (1)/y (1).jpg"]);
    assert_eq!(plan.files[1].final_path, dest.path().join("pics").join("x (1).jpg"));
    assert_eq!(plan.files[1].index, 1);
    assert_eq!(plan.dirs, vec![dest.path().join("Photos (1)").join("empty")]);
    assert!(receive::plan(
        &Offer { files: vec![f("../evil")], ..Offer::default() },
        dest.path()
    )
    .is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn never_overwrites_existing() {
    let new = random(5_000);
    let s = setup(&[("note.txt", new.clone())], &[], &["note.txt"]).await;
    std::fs::write(s.dest.path().join("note.txt"), b"old contents").unwrap();
    let r = run(&s, CancellationToken::new()).await;
    assert!(r.got.is_ok(), "{:?}", r.got);
    assert_eq!(std::fs::read(s.dest.path().join("note.txt")).unwrap(), b"old contents");
    assert_eq!(std::fs::read(s.dest.path().join("note (1).txt")).unwrap(), new);
}

#[tokio::test(flavor = "multi_thread")]
async fn resumes_from_existing_part() {
    let size = 16 * MIB;
    let data = random(size);
    let s = setup(&[("big.bin", data.clone())], &[], &["big.bin"]).await;
    std::fs::write(s.dest.path().join("big.bin.codedrop-part"), &data[..size / 2]).unwrap();
    let r = run(&s, CancellationToken::new()).await;
    assert!(r.got.is_ok(), "{:?}", r.got);
    assert!(matches!(r.sent, Ok(SendOutcome::Completed)), "{:?}", r.sent);
    assert_eq!(b3(&s.dest.path().join("big.bin")), blake3::hash(&data));
    let streamed = send::test_bytes_streamed(s.rcv.id());
    assert!(
        streamed as f64 <= size as f64 * 0.55,
        "streamed {streamed} of {size}"
    );
    assert!(parts(s.dest.path()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn corrupt_part_is_redone() {
    let data = random(4 * MIB);
    let s = setup(&[("big.bin", data.clone())], &[], &["big.bin"]).await;
    std::fs::write(s.dest.path().join("big.bin.codedrop-part"), random(MIB)).unwrap();
    let r = run(&s, CancellationToken::new()).await;
    assert!(r.got.is_ok(), "{:?}", r.got);
    assert_eq!(b3(&s.dest.path().join("big.bin")), blake3::hash(&data));
    assert!(parts(s.dest.path()).is_empty());
    assert!(!r.events.iter().any(|e| matches!(e, Event::FileFailed { .. })), "{:?}", r.events);
}

#[tokio::test(flavor = "multi_thread")]
async fn file_changed_while_sending_fails_only_that_file() {
    let s = setup(
        &[
            ("ok1.txt", random(100_000)),
            ("bad.bin", random(2 * MIB)),
            ("ok2.txt", random(100_000)),
        ],
        &[],
        &["ok1.txt", "bad.bin", "ok2.txt"],
    )
    .await;
    // Shrink the file after it was offered.
    std::fs::OpenOptions::new()
        .write(true)
        .open(s.src.path().join("bad.bin"))
        .unwrap()
        .set_len(1000)
        .unwrap();
    let r = run(&s, CancellationToken::new()).await;
    assert!(r.got.is_ok(), "{:?}", r.got);
    assert!(matches!(r.sent, Ok(SendOutcome::Completed)), "{:?}", r.sent);
    let failed: Vec<_> = r
        .events
        .iter()
        .filter_map(|e| match e {
            Event::FileFailed { path, reason } => Some((path.clone(), reason.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0].0, "bad.bin");
    assert!(failed[0].1.contains("changed while sending"), "{failed:?}");
    for rel in ["ok1.txt", "ok2.txt"] {
        assert_eq!(b3(&s.dest.path().join(rel)), b3(&s.src.path().join(rel)), "{rel}");
    }
    assert!(!s.dest.path().join("bad.bin").exists());
    assert!(parts(s.dest.path()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn decline_ends_sender_with_declined() {
    let s = setup(&[("a.txt", random(1000))], &[], &["a.txt"]).await;
    let addr = s.snd.addr().await;
    let rid = s.rcv.id();
    let (stx, _srx) = unbounded_channel();
    let out = Arc::new(s.out.clone());
    let sender = async {
        let conn = s.snd.accept_from(rid).await.unwrap();
        send::serve(conn, out, stx, CancellationToken::new()).await
    };
    let receiver = async {
        let conn = s.rcv.connect(addr).await.unwrap();
        let (mut ctl, offer) = receive::fetch_offer(&conn).await.unwrap();
        receive::send_decline(&mut ctl).await.unwrap();
        offer
    };
    let (sent, offer) = tokio::time::timeout(LIMIT, async { tokio::join!(sender, receiver) })
        .await
        .unwrap();
    assert_eq!(offer, s.out.offer);
    assert!(matches!(sent, Ok(SendOutcome::Declined)), "{sent:?}");
    assert!(!s.dest.path().join("a.txt").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_deletes_parts() {
    let s = setup(
        &[("small.txt", random(1000)), ("big.bin", random(64 * MIB))],
        &[],
        &["small.txt", "big.bin"],
    )
    .await;
    let cancel = CancellationToken::new();
    let watch = {
        let cancel = cancel.clone();
        let part = s.dest.path().join("big.bin.codedrop-part");
        tokio::spawn(async move {
            loop {
                if std::fs::metadata(&part).map(|m| m.len() > 0).unwrap_or(false) {
                    cancel.cancel();
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };
    let r = run(&s, cancel).await;
    watch.abort();
    assert!(matches!(r.got, Err(TransferError::Cancelled)), "{:?}", r.got);
    assert!(matches!(r.sent, Ok(SendOutcome::Cancelled)), "{:?}", r.sent);
    assert!(parts(s.dest.path()).is_empty(), "{:?}", parts(s.dest.path()));
    assert!(!s.dest.path().join("big.bin").exists());
    assert!(!r.events.contains(&Event::Finished));
}

#[test]
fn not_enough_space_is_reported() {
    let tmp = tempfile::tempdir().unwrap();
    match receive::check_space(tmp.path(), u64::MAX) {
        Err(TransferError::NoSpace { need, have }) => {
            assert_eq!(need, u64::MAX);
            assert!(have < need);
        }
        other => panic!("expected NoSpace, got {other:?}"),
    }
    assert!(receive::check_space(tmp.path(), 1).is_ok());
    // A destination that doesn't exist yet is measured at its nearest existing ancestor.
    assert!(receive::check_space(&tmp.path().join("not/yet"), 1).is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn accept_only_expected_peer() {
    let s = setup(&[("a.txt", random(1000))], &[], &["a.txt"]).await;
    let addr = s.snd.addr().await;
    let rid = s.rcv.id();
    let (stx, _srx) = unbounded_channel();
    let out = Arc::new(s.out.clone());
    let sender = async {
        let conn = s.snd.accept_from(rid).await.unwrap();
        send::serve(conn, out, stx, CancellationToken::new()).await
    };
    let rest = async {
        // A third party dials first and must never see an Offer.
        let third = Net::bind(&RelayChoice::Disabled).await.unwrap();
        if let Ok(conn) = third.connect(addr.clone()).await {
            let got = tokio::time::timeout(Duration::from_secs(20), receive::fetch_offer(&conn))
                .await
                .expect("impostor was left hanging");
            assert!(got.is_err(), "impostor received an offer");
        }
        // The expected receiver is served.
        let conn = s.rcv.connect(addr).await.unwrap();
        let (mut ctl, offer) = receive::fetch_offer(&conn).await.unwrap();
        assert_eq!(offer, s.out.offer);
        receive::send_decline(&mut ctl).await.unwrap();
    };
    let (sent, ()) = tokio::time::timeout(LIMIT, async { tokio::join!(sender, rest) })
        .await
        .unwrap();
    assert!(matches!(sent, Ok(SendOutcome::Declined)), "{sent:?}");
}

#[test]
fn part_names_are_reserved_in_the_plan() {
    let dest = tempfile::tempdir().unwrap();
    let f = |p: &str| FileEntry { path: p.into(), size: 1 };
    for files in [vec![f("x"), f("x.codedrop-part")], vec![f("x.codedrop-part"), f("x")]] {
        let plan = receive::plan(&Offer { files, ..Offer::default() }, dest.path()).unwrap();
        let (a, b) = (&plan.files[0], &plan.files[1]);
        for p in [&a.final_path, &a.part_path] {
            assert_ne!(p, &b.final_path);
            assert_ne!(p, &b.part_path);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn final_appearing_after_plan_is_not_replaced() {
    let new = random(5_000);
    let s = setup(&[("note.txt", new.clone())], &[], &["note.txt"]).await;
    let target = s.dest.path().join("note.txt");
    let r = run_into(&s, s.dest.path(), CancellationToken::new(), |plan| {
        assert_eq!(plan.files[0].final_path, target);
        // Someone saves a file under the planned name while we download.
        std::fs::write(&target, b"theirs").unwrap();
    })
    .await;
    assert!(r.got.is_ok(), "{:?}", r.got);
    assert_eq!(std::fs::read(&target).unwrap(), b"theirs");
    assert_eq!(std::fs::read(s.dest.path().join("note (1).txt")).unwrap(), new);
    assert!(r.events.contains(&Event::FileFinished { path: "note (1).txt".into() }), "{:?}", r.events);
    assert!(parts(s.dest.path()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn locked_part_of_live_transfer_is_not_adopted() {
    use std::io::{Read, Seek, SeekFrom, Write};
    let ours = random(3 * MIB);
    let s = setup(&[("IMG_0001.jpg", ours.clone())], &[], &["IMG_0001.jpg"]).await;
    // Another transfer is writing IMG_0001.jpg and holds its part's lock.
    let their_part = s.dest.path().join("IMG_0001.jpg.codedrop-part");
    let mut theirs = std::fs::File::create_new(&their_part).unwrap();
    fs4::FileExt::try_lock(&theirs).unwrap();
    theirs.write_all(b"their bytes").unwrap();

    let target = s.dest.path().join("IMG_0001.jpg");
    let r = run_into(&s, s.dest.path(), CancellationToken::new(), |plan| {
        // The plan sees a resumable-looking part: the dangerous case.
        assert_eq!(plan.files[0].final_path, target);
    })
    .await;
    assert!(r.got.is_ok(), "{:?}", r.got);
    assert_eq!(b3(&s.dest.path().join("IMG_0001 (1).jpg")), blake3::hash(&ours));
    assert!(!target.exists());
    let mut kept = Vec::new();
    theirs.seek(SeekFrom::Start(0)).unwrap();
    theirs.read_to_end(&mut kept).unwrap();
    assert_eq!(kept, b"their bytes");
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_downloads_same_name_both_arrive() {
    let big = random(64 * MIB);
    let small = random(MIB);
    let a = setup(&[("IMG_0001.jpg", big.clone())], &[], &["IMG_0001.jpg"]).await;
    let b = setup(&[("IMG_0001.jpg", small.clone())], &[], &["IMG_0001.jpg"]).await;
    let dest = a.dest.path();
    let first = run_into(&a, dest, CancellationToken::new(), |_| {});
    let second = async {
        // Start the second transfer while the first is writing its part.
        let part = dest.join("IMG_0001.jpg.codedrop-part");
        let started = || {
            std::fs::metadata(&part).map(|m| m.len() > 0).unwrap_or(false)
                || dest.join("IMG_0001.jpg").exists()
        };
        while !started() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        run_into(&b, dest, CancellationToken::new(), |_| {}).await
    };
    let (ra, rb) = tokio::join!(first, second);
    assert!(ra.got.is_ok(), "{:?}", ra.got);
    assert!(rb.got.is_ok(), "{:?}", rb.got);
    let mut got = vec![b3(&dest.join("IMG_0001.jpg")), b3(&dest.join("IMG_0001 (1).jpg"))];
    let mut want = vec![blake3::hash(&big), blake3::hash(&small)];
    got.sort_by_key(|h| *h.as_bytes());
    want.sort_by_key(|h| *h.as_bytes());
    assert_eq!(got, want);
    assert!(parts(dest).is_empty(), "{:?}", parts(dest));
}
