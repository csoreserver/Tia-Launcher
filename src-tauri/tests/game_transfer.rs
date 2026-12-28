use md5::{Digest, Md5};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tia_launcher::game::{model::Package, transfer, Control, Paused, Progress};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const BODY_LEN: usize = 64 * 1024;

fn body() -> Vec<u8> {
    (0..BODY_LEN).map(|i| (i % 251) as u8).collect()
}

fn package(url: String, body: &[u8]) -> Package {
    Package { url, md5: hex::encode(Md5::digest(body)), size: body.len() as u64, decompressed_size: 0 }
}

/// A local server. `honor_range` false answers every request with the whole file and `200`, like a
/// route that drops the Range header. Returns the base URL and how many requests it saw.
async fn server(honor_range: bool) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/part", listener.local_addr().unwrap());
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = seen.clone();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            counter.fetch_add(1, Ordering::SeqCst);
            let data = body();
            tokio::spawn(async move {
                let mut request = Vec::new();
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut chunk = [0u8; 1024];
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    request.extend_from_slice(&chunk[..n]);
                }
                let text = String::from_utf8_lossy(&request).to_ascii_lowercase();
                let start = text
                    .lines()
                    .find_map(|l| l.strip_prefix("range: bytes="))
                    .and_then(|v| v.trim_end_matches('-').parse::<usize>().ok());
                let reply = match start {
                    Some(start) if honor_range => format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        data.len() - 1,
                        data.len(),
                        data.len() - start
                    ),
                    _ => format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", data.len()),
                };
                let from = if honor_range { start.unwrap_or(0) } else { 0 };
                let _ = socket.write_all(reply.as_bytes()).await;
                let _ = socket.write_all(&data[from..]).await;
            });
        }
    });
    (url, seen)
}

async fn run(url: &str, package: &Package, path: &std::path::Path) -> anyhow::Result<()> {
    let client = reqwest::Client::new();
    transfer::download(&client.into(), package, path, None, &Arc::new(Control::default()), &(Arc::new(|_: &str, _: u64, _: u64| {}) as _), "downloading", 0, package.size).await
        .map_err(|e| e.context(url.to_owned()))
}

#[tokio::test]
async fn resume_continues_from_the_partial_file_when_the_server_honors_range() {
    let data = body();
    let (url, _) = server(true).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    std::fs::write(&path, &data[..40_000]).unwrap();
    run(&url, &package(url.clone(), &data), &path).await.unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), data);
}

#[tokio::test]
async fn a_server_that_ignores_range_never_costs_the_partial_download() {
    let data = body();
    let (url, seen) = server(false).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let partial = &data[..40_000];
    std::fs::write(&path, partial).unwrap();
    let error = run(&url, &package(url.clone(), &data), &path).await.unwrap_err();
    // The partial file is exactly as it was, and the reason is in the message the user and the log see.
    assert_eq!(std::fs::read(&path).unwrap(), partial, "the partial download was modified");
    let text = format!("{error:#}");
    assert!(text.contains("ignored the resume request"), "cause missing from: {text}");
    assert!(seen.load(Ordering::SeqCst) >= 2, "the request was not retried");
}

#[tokio::test]
async fn a_fresh_download_still_works_without_range() {
    let data = body();
    let (url, _) = server(false).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    run(&url, &package(url.clone(), &data), &path).await.unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), data);
}

const MIB: usize = 1024 * 1024;

fn large(len: usize) -> Arc<Vec<u8>> {
    Arc::new((0..len).map(|i| (i % 251) as u8 ^ (i >> 16) as u8).collect())
}

/// What a request to the range server should meet: its start, and how often that start was asked for before.
#[derive(Clone, Copy, PartialEq)]
enum Reply {
    Normal,
    /// The whole file and `200`, as if there was no Range header.
    Whole,
    Status(u16),
    /// Correct, but a trickle that takes far longer than the test may.
    Trickle,
    /// The right range with one wrong byte.
    WrongByte,
    /// The connection ends halfway.
    Cut,
    /// Bytes from another place than `Content-Range` was asked for.
    WrongRange,
}

struct RangeServer {
    url: String,
    /// Start and end of every request; the end is None for `bytes=N-` and plain requests.
    requests: Arc<Mutex<Vec<(usize, Option<usize>)>>>,
    most_at_once: Arc<AtomicUsize>,
}

async fn range_server(data: Arc<Vec<u8>>, reply: impl Fn(usize, usize) -> Reply + Send + Sync + 'static) -> RangeServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/part", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let most_at_once = Arc::new(AtomicUsize::new(0));
    let (log, most, reply) = (requests.clone(), most_at_once.clone(), Arc::new(reply));
    let active = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (data, log, most, reply, active) = (data.clone(), log.clone(), most.clone(), reply.clone(), active.clone());
            tokio::spawn(async move {
                let mut request = Vec::new();
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut chunk = [0u8; 1024];
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    request.extend_from_slice(&chunk[..n]);
                }
                let text = String::from_utf8_lossy(&request).to_ascii_lowercase();
                let range = text.lines().find_map(|l| l.strip_prefix("range: bytes=")).and_then(|v| v.split_once('-'));
                let start = range.map_or(0, |(start, _)| start.parse().unwrap());
                let end = range.and_then(|(_, end)| end.trim().parse::<usize>().ok());
                let before = {
                    let mut log = log.lock().unwrap();
                    log.push((start, end));
                    log.iter().filter(|r| r.0 == start).count() - 1
                };
                most.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                let kind = reply(start, before);
                let last = end.unwrap_or(data.len() - 1);
                let (head, body) = match kind {
                    Reply::Status(code) => (format!("HTTP/1.1 {code} No\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"), &data[..0]),
                    _ if range.is_none() || kind == Reply::Whole => {
                        (format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", data.len()), &data[..])
                    }
                    _ => {
                        let said = if kind == Reply::WrongRange { start + 1 } else { start };
                        (
                            format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {said}-{last}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                data.len(),
                                last + 1 - start
                            ),
                            &data[start..=last],
                        )
                    }
                };
                let _ = socket.write_all(head.as_bytes()).await;
                if kind == Reply::WrongByte {
                    let mut body = body.to_vec();
                    body[1000] ^= 1;
                    let _ = socket.write_all(&body).await;
                } else if kind == Reply::Cut {
                    let _ = socket.write_all(&body[..body.len() / 2]).await;
                    tokio::time::sleep(Duration::from_millis(500)).await;
                } else if kind == Reply::Trickle {
                    for byte in body.chunks(1024) {
                        if socket.write_all(byte).await.is_err() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                } else {
                    // Long enough for the requests to overlap.
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    let _ = socket.write_all(body).await;
                }
                active.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    RangeServer { url, requests, most_at_once }
}

struct Attempt {
    result: anyhow::Result<()>,
    progress: Vec<u64>,
    /// The phases that were reported, without repetitions.
    phases: Vec<String>,
    elapsed: Duration,
}

async fn fetch(url: &str, data: &[u8], path: &std::path::Path, limit: Option<u64>, control: &Arc<Control>) -> Attempt {
    let package = package(url.to_owned(), data);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let words = Arc::new(Mutex::new(Vec::<String>::new()));
    let phases = words.clone();
    let progress: Progress = Arc::new(move |phase: &str, done: u64, _: u64| {
        log.lock().unwrap().push(done);
        let mut phases = phases.lock().unwrap();
        if phases.last().is_none_or(|last| last != phase) {
            phases.push(phase.into());
        }
    });
    let started = Instant::now();
    let result = transfer::download(&reqwest::Client::new().into(), &package, path, limit, control, &progress, "downloading", 0, package.size).await;
    let progress = seen.lock().unwrap().clone();
    let phases = words.lock().unwrap().clone();
    Attempt { result, progress, phases, elapsed: started.elapsed() }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_part_arrives_over_eight_connections() {
    let data = large(70 * MIB + 12_345);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let run = fetch(&server.url, &data, &path, None, &Arc::default()).await;
    run.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    assert_eq!(server.most_at_once.load(Ordering::SeqCst), 8);
    let mut ranges = server.requests.lock().unwrap().clone();
    ranges.sort();
    let mut expected = 0;
    for (start, end) in ranges {
        assert_eq!(start, expected, "a block was skipped or fetched twice");
        expected = end.expect("an open-ended request") + 1;
    }
    assert_eq!(expected, data.len());
    assert!(run.progress.is_sorted(), "progress went backwards");
    assert_eq!(run.progress.last(), Some(&(data.len() as u64)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partial_file_of_any_length_is_continued() {
    let data = large(30 * MIB);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let kept = 5 * MIB + 77;
    std::fs::write(&path, &data[..kept]).unwrap();
    let run = fetch(&server.url, &data, &path, None, &Arc::default()).await;
    run.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    assert_eq!(server.requests.lock().unwrap().iter().map(|r| r.0).min(), Some(kept));
    assert!(run.progress[0] >= kept as u64, "progress started over");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pause_leaves_a_file_that_can_be_continued() {
    let data = large(60 * MIB);
    // The third block never finishes, so later ones are waiting in memory when the pause comes.
    let server = range_server(data.clone(), |start, before| if start == 8 * MIB && before == 0 { Reply::Trickle } else { Reply::Normal }).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let control = Arc::new(Control::default());
    pause_at(&control, &path, 8 * MIB);
    let run = fetch(&server.url, &data, &path, None, &control).await;
    assert!(run.result.unwrap_err().is::<Paused>());
    let kept = std::fs::read(&path).unwrap();
    assert_eq!(kept.len(), 8 * MIB, "only what is complete from the start may be on disk");
    assert!(kept == data[..kept.len()]);
    fetch(&server.url, &data, &path, None, &Arc::default()).await.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_slow_connection_does_not_hold_up_the_rest() {
    let data = large(100 * MIB);
    let server = range_server(data.clone(), |start, before| if start == 4 * MIB && before == 0 { Reply::Trickle } else { Reply::Normal }).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let run = fetch(&server.url, &data, &path, None, &Arc::default()).await;
    run.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    // The trickle alone would need about 400 seconds.
    assert!(run.elapsed < Duration::from_secs(100), "took {:?}", run.elapsed);
    assert!(run.progress.is_sorted() && run.progress.iter().all(|n| *n <= data.len() as u64));
    let starts: Vec<_> = server.requests.lock().unwrap().iter().map(|r| r.0).collect();
    assert!((26..=30).contains(&starts.len()), "{} requests: more than the slow block was fetched again", starts.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_fails_is_tried_again() {
    let data = large(24 * MIB);
    let server = range_server(data.clone(), |start, before| match (start / (4 * MIB), before) {
        (1, 0) => Reply::Status(503),
        (2, 0) => Reply::Whole,
        (3, 0) => Reply::WrongRange,
        _ => Reply::Normal,
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    fetch(&server.url, &data, &path, None, &Arc::default()).await.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    assert_eq!(server.requests.lock().unwrap().len(), 9);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_connection_does_not_move_the_progress_back() {
    let data = large(12 * MIB);
    let server = range_server(data.clone(), |_, before| if before == 0 { Reply::Cut } else { Reply::Normal }).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let run = fetch(&server.url, &data, &path, None, &Arc::default()).await;
    run.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    assert!(run.progress.is_sorted(), "{:?}", run.progress);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_without_ranges_gets_a_single_request_for_the_whole_file() {
    let data = large(20 * MIB);
    let server = range_server(data.clone(), |_, _| Reply::Whole).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    fetch(&server.url, &data, &path, None, &Arc::default()).await.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    assert_eq!(server.requests.lock().unwrap().last(), Some(&(0, None)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_refuses_many_connections_is_asked_with_one() {
    let data = large(12 * MIB);
    let requests = Arc::new(AtomicUsize::new(0));
    let server = range_server(data.clone(), move |start, _| {
        requests.fetch_add(1, Ordering::SeqCst);
        if start == 0 { Reply::Normal } else { Reply::Status(429) }
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let run = fetch(&server.url, &data, &path, None, &Arc::default()).await;
    // The first block is kept, and the last attempts use the plain open-ended request.
    assert!(run.result.is_err());
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 4 * MIB as u64);
    assert_eq!(server.requests.lock().unwrap().last(), Some(&(4 * MIB, None)));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_speed_limit_counts_for_all_connections_together() {
    let data = large(16 * MIB);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let run = fetch(&server.url, &data, &path, Some(4 * MIB as u64), &Arc::default()).await;
    run.result.unwrap();
    let seconds = run.elapsed.as_secs_f64();
    assert!((3.5..15.0).contains(&seconds), "16 MiB at 4 MiB/s took {seconds:.1} s");
    // A low limit gains nothing from more connections.
    std::fs::remove_file(&path).unwrap();
    let small = large(9 * MIB);
    let server = range_server(small.clone(), |_, _| Reply::Normal).await;
    let control = Arc::new(Control::default());
    let pause = control.clone();
    let seen = server.requests.clone();
    tokio::spawn(async move {
        while seen.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        pause.pause();
    });
    let _ = fetch(&server.url, &small, &path, Some(200 * 1024), &control).await;
    assert_eq!(*server.requests.lock().unwrap(), [(0, None)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_large_part_is_not_kept() {
    let data = large(12 * MIB);
    let mut other = data.to_vec();
    other[9 * MIB] ^= 1;
    let server = range_server(Arc::new(other), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let run = fetch(&server.url, &data, &path, None, &Arc::default()).await;
    assert!(format!("{:#}", run.result.unwrap_err()).contains("failed verification"));
    assert!(!path.exists());
}

/// A video is played while it arrives, so its beginning must not wait for a whole block.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_that_is_read_while_it_arrives_uses_one_connection() {
    let data = large(12 * MIB);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let package = package(server.url.clone(), &data);
    transfer::download_in_order(&reqwest::Client::new().into(), &package, &path, None, &Arc::default(), &(Arc::new(|_: &str, _: u64, _: u64| {}) as _), "background", 0, package.size)
        .await
        .unwrap();
    assert_eq!(*server.requests.lock().unwrap(), [(0, None)]);
}

/// Serves nothing at `port` for a while, then behaves. Returns how many requests were not for a block.
fn comes_back_after(port: u16, data: Arc<Vec<u8>>, away: Duration) -> Arc<AtomicUsize> {
    let plain = Arc::new(AtomicUsize::new(0));
    let count = plain.clone();
    tokio::spawn(async move {
        tokio::time::sleep(away).await;
        let inner = range_server(data, |_, _| Reply::Normal).await;
        let requests = inner.requests.clone();
        let target = inner.url.trim_start_matches("http://").trim_end_matches("/part").to_owned();
        let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
        loop {
            let (mut from, _) = listener.accept().await.unwrap();
            let (target, requests, count) = (target.clone(), requests.clone(), count.clone());
            tokio::spawn(async move {
                let mut to = tokio::net::TcpStream::connect(target).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                count.store(requests.lock().unwrap().iter().filter(|r| r.1.is_none()).count(), Ordering::SeqCst);
            });
        }
    });
    plain
}

/// All of it is written, not only received.
fn whole(path: &std::path::Path, size: u64) -> bool {
    std::fs::metadata(path).is_ok_and(|info| info.len() == size)
}

/// Pauses once that much is written, and a moment later, so that writing more would show.
fn pause_at(control: &Arc<Control>, path: &std::path::Path, length: usize) {
    let (control, path) = (control.clone(), path.to_owned());
    tokio::spawn(async move {
        while std::fs::metadata(&path).map_or(0, |info| info.len()) < length as u64 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        control.pause();
    });
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_download_waits_for_the_internet_to_come_back() {
    let data = large(40 * MIB);
    let port = free_port();
    let plain = comes_back_after(port, data.clone(), Duration::from_secs(20));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let kept = 5 * MIB;
    std::fs::write(&path, &data[..kept]).unwrap();
    let run = fetch(&format!("http://127.0.0.1:{port}/part"), &data, &path, None, &Arc::default()).await;
    run.result.unwrap();
    assert!(run.elapsed >= Duration::from_secs(19));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(plain.load(Ordering::SeqCst), 0, "it went on with one connection");
    assert_eq!(run.phases, ["reconnecting", "downloading"]);
    assert!(std::fs::read(&path).unwrap() == *data);
}

#[tokio::test(flavor = "multi_thread")]
async fn waiting_for_the_internet_can_be_paused() {
    let data = large(12 * MIB);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let control = Arc::new(Control::default());
    let pause = control.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(12)).await;
        pause.pause();
    });
    let run = fetch(&format!("http://127.0.0.1:{}/part", free_port()), &data, &path, None, &control).await;
    assert!(run.result.unwrap_err().is::<Paused>());
    assert!(run.elapsed < Duration::from_secs(25), "{:?}", run.elapsed);
}

#[tokio::test(flavor = "multi_thread")]
async fn many_interruptions_do_not_add_up_to_a_failure() {
    let data = large(160 * MIB);
    // Three blocks, too far apart to be fetched together, break more often than one attempt allows, but the download gets further each time.
    let server = range_server(data.clone(), |start, before| if start / (4 * MIB) % 17 == 2 && before < 4 { Reply::Status(429) } else { Reply::Normal }).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    fetch(&server.url, &data, &path, None, &Arc::default()).await.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    assert!(server.requests.lock().unwrap().iter().all(|r| r.1.is_some()), "it fell back to one connection");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_removed_while_it_downloads_is_fetched_again_but_not_forever() {
    let data = large(12 * MIB);
    for removals in [1, 9] {
        let server = range_server(data.clone(), |_, _| Reply::Normal).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("part");
        let package = package(server.url.clone(), &data);
        let (target, left, size) = (path.clone(), AtomicUsize::new(removals), package.size);
        let progress: Progress = Arc::new(move |_: &str, done: u64, _: u64| {
            if done == size && whole(&target, size) && left.load(Ordering::SeqCst) > 0 {
                left.fetch_sub(1, Ordering::SeqCst);
                std::fs::remove_file(&target).unwrap();
            }
        });
        let result = transfer::download(&reqwest::Client::new().into(), &package, &path, None, &Arc::default(), &progress, "downloading", 0, size).await;
        if removals == 1 {
            result.unwrap();
            assert!(std::fs::read(&path).unwrap() == *data);
        } else {
            assert!(result.is_err());
            assert_eq!(server.requests.lock().unwrap().len(), 6, "downloaded more than twice");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_part_is_downloaded_twice_at_most() {
    let data = large(12 * MIB);
    let mut other = data.to_vec();
    other[9 * MIB] ^= 1;
    let server = range_server(Arc::new(other), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    assert!(fetch(&server.url, &data, &path, None, &Arc::default()).await.result.is_err());
    assert_eq!(server.requests.lock().unwrap().len(), 6);
}

/// After a power cut a file can have its full length while its last bytes were never written and read as zeros.
#[tokio::test(flavor = "multi_thread")]
async fn a_tail_lost_in_a_power_cut_is_fetched_again() {
    let data = large(30 * MIB);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let mut kept = data[..17 * MIB].to_vec();
    kept[14 * MIB + 5..].fill(0);
    std::fs::write(&path, kept).unwrap();
    fetch(&server.url, &data, &path, None, &Arc::default()).await.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    let first = server.requests.lock().unwrap().iter().map(|r| r.0).min().unwrap();
    assert!((14 * MIB - 4096..=14 * MIB + 5).contains(&first), "started at {first}");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_blocked_for_a_moment_does_not_end_the_download() {
    use std::os::unix::fs::PermissionsExt;
    let data = large(12 * MIB);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    std::fs::write(&path, &data[..5 * MIB]).unwrap();
    let mode = |mode| std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    mode(0o000);
    if std::fs::File::open(&path).is_ok() {
        return; // Running as root, which nothing blocks.
    }
    let release = path.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        std::fs::set_permissions(release, std::fs::Permissions::from_mode(0o600)).unwrap();
    });
    fetch(&server.url, &data, &path, None, &Arc::default()).await.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
}

/// The player's disk or another program changes the file after it arrived; the server is fine.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_blocks_that_were_damaged_on_the_disk_are_fetched_again() {
    use std::io::{Seek, SeekFrom, Write};
    let data = large(60 * MIB);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let package = package(server.url.clone(), &data);
    let (target, done) = (path.clone(), AtomicUsize::new(0));
    let (requests, before) = (server.requests.clone(), Arc::new(AtomicUsize::new(0)));
    let count = before.clone();
    let progress: Progress = Arc::new(move |_: &str, now: u64, total: u64| {
        if now == total && whole(&target, total) && done.fetch_add(1, Ordering::SeqCst) == 0 {
            count.store(requests.lock().unwrap().len(), Ordering::SeqCst);
            let mut file = std::fs::OpenOptions::new().write(true).open(&target).unwrap();
            for at in [9 * MIB, 33 * MIB + 5] {
                file.seek(SeekFrom::Start(at as u64)).unwrap();
                file.write_all(b"damage").unwrap();
            }
        }
    });
    transfer::download(&reqwest::Client::new().into(), &package, &path, None, &Arc::default(), &progress, "downloading", 0, package.size).await.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    let mut again: Vec<_> = server.requests.lock().unwrap()[before.load(Ordering::SeqCst)..].iter().map(|r| r.0).collect();
    again.sort();
    again.dedup();
    assert_eq!(again, [8 * MIB, 32 * MIB]);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1, "something was left behind");
}

/// The same between two starts of the launcher, with a beginning that came from a version without block hashes.
#[tokio::test(flavor = "multi_thread")]
async fn damage_is_found_after_a_pause_and_in_an_older_partial_file() {
    let data = large(60 * MIB);
    let server = range_server(data.clone(), |start, before| if (24 * MIB..56 * MIB).contains(&start) && before == 0 { Reply::Trickle } else { Reply::Normal }).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    std::fs::write(&path, &data[..8 * MIB]).unwrap();
    let control = Arc::new(Control::default());
    pause_at(&control, &path, 24 * MIB);
    assert!(fetch(&server.url, &data, &path, None, &control).await.result.unwrap_err().is::<Paused>());
    let mut kept = std::fs::read(&path).unwrap();
    assert_eq!(kept.len(), 24 * MIB);
    kept[3 * MIB] ^= 1; // From the older version.
    kept[13 * MIB] ^= 1;
    std::fs::write(&path, kept).unwrap();
    let before = server.requests.lock().unwrap().len();
    fetch(&server.url, &data, &path, None, &Arc::default()).await.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    let mut starts: Vec<_> = server.requests.lock().unwrap()[before..].iter().map(|r| r.0 / MIB).collect();
    starts.sort();
    starts.dedup(); // A slow machine may ask for a block twice.
    // The rest of the file, then the unknown beginning and the damaged block.
    assert_eq!(starts, [0, 4, 12, 24, 28, 32, 36, 40, 44, 48, 52, 56]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_complete_file_is_checked_and_mended_without_a_download() {
    let data = large(20 * MIB);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    std::fs::write(&path, &data[..]).unwrap();
    let run = fetch(&server.url, &data, &path, None, &Arc::default()).await;
    run.result.unwrap();
    assert_eq!(run.progress, [data.len() as u64]);
    assert!(server.requests.lock().unwrap().is_empty());
}

/// Block hashes are a help only: nonsense in them must neither stop a download nor let a wrong file pass.
#[tokio::test(flavor = "multi_thread")]
async fn unusable_block_hashes_do_no_harm() {
    let data = large(20 * MIB);
    for text in [&b"\xff\xfe"[..], b"", b"0 99999999999 x\n18446744073709551615 5 x\n5\n\n0 4194304 0123", b"0 0 d41d8cd98f00b204e9800998ecf8427e"] {
        let server = range_server(data.clone(), |_, _| Reply::Normal).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("part");
        let mut kept = data[..12 * MIB].to_vec();
        kept[MIB] ^= 1;
        std::fs::write(&path, kept).unwrap();
        std::fs::write(dir.path().join("part.blocks"), text).unwrap();
        fetch(&server.url, &data, &path, None, &Arc::default()).await.result.unwrap();
        assert!(std::fs::read(&path).unwrap() == *data);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn blocks_without_a_hash_are_fetched_again_and_the_result_is_checked() {
    let data = large(20 * MIB);
    // The first answer for one block is wrong, so mending alone does not give the right file.
    let server = range_server(data.clone(), |start, before| if start == 8 * MIB && before == 0 { Reply::WrongByte } else { Reply::Normal }).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part");
    let mut kept = data.to_vec();
    kept[17 * MIB] ^= 1;
    std::fs::write(&path, kept).unwrap();
    std::fs::write(dir.path().join("part.blocks"), format!("\n0 {} {}", 4 * MIB, hex::encode(Md5::digest(&data[..4 * MIB])))).unwrap();
    fetch(&server.url, &data, &path, None, &Arc::default()).await.result.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    let mut first: Vec<_> = server.requests.lock().unwrap()[..4].iter().map(|r| r.0 / MIB).collect();
    first.sort();
    assert_eq!(first, [4, 8, 12, 16]);
}

struct Several {
    result: anyhow::Result<()>,
    /// Phase, bytes and total of every report.
    reports: Vec<(String, u64, u64)>,
    finished: Vec<usize>,
}
async fn fetch_files(url: &str, data: &[u8], count: usize, directory: &std::path::Path, limit: Option<u64>) -> Several {
    let wanted: Vec<_> = (0..count).map(|index| (package(url.to_owned(), data), directory.join(index.to_string()))).collect();
    let reports = Arc::new(Mutex::new(Vec::new()));
    let log = reports.clone();
    let progress: Progress = Arc::new(move |phase: &str, done: u64, total: u64| log.lock().unwrap().push((phase.to_owned(), done, total)));
    let mut finished = Vec::new();
    let client = reqwest::Client::new();
    let result = transfer::files(&client.into(), &wanted, limit, &Arc::new(Control::default()), &progress, "downloading", |index| {
        finished.push(index);
        Ok(())
    })
    .await;
    let reports = reports.lock().unwrap().clone();
    Several { result, reports, finished }
}

#[tokio::test(flavor = "multi_thread")]
async fn small_files_arrive_together_as_one_transfer() {
    let data = large(100_000);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let directory = tempfile::tempdir().unwrap();
    let mut done = fetch_files(&server.url, &data, 11, directory.path(), None).await;
    done.result.unwrap();
    let most = server.most_at_once.load(Ordering::SeqCst);
    assert!((2..=8).contains(&most), "{most} at once");
    done.finished.sort_unstable();
    assert_eq!(done.finished, (0..11).collect::<Vec<_>>());
    assert!(done.reports.iter().all(|(phase, _, total)| phase == "downloading" && *total == 1_100_000));
    assert!(done.reports.windows(2).all(|pair| pair[0].1 <= pair[1].1), "the progress went back");
    assert_eq!(done.reports.last().unwrap().1, 1_100_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn with_a_speed_limit_small_files_take_turns() {
    let data = large(1000);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let directory = tempfile::tempdir().unwrap();
    fetch_files(&server.url, &data, 4, directory.path(), Some(1024 * 1024)).await.result.unwrap();
    assert_eq!(server.most_at_once.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_file_that_reconnects_is_not_shown_while_others_arrive() {
    let data = large(8 * 1024);
    let server = range_server(data.clone(), |_, before| if before == 0 { Reply::Status(503) } else { Reply::Trickle }).await;
    let directory = tempfile::tempdir().unwrap();
    let done = fetch_files(&server.url, &data, 4, directory.path(), None).await;
    done.result.unwrap();
    assert!(done.reports.iter().all(|(phase, ..)| phase == "downloading"), "{:?}", done.reports);
}

#[tokio::test(flavor = "multi_thread")]
async fn after_a_file_that_fails_no_other_is_started() {
    let data = large(1000);
    let server = range_server(data.clone(), |_, _| Reply::Status(404)).await;
    let directory = tempfile::tempdir().unwrap();
    let done = fetch_files(&server.url, &data, 30, directory.path(), None).await;
    assert!(done.result.is_err() && done.finished.is_empty());
    let asked = server.requests.lock().unwrap().len();
    assert!(asked <= 8 * 4 + 7, "{asked} requests");
}

struct Http2Server {
    url: String,
    connections: Arc<AtomicUsize>,
    most_at_once: Arc<AtomicUsize>,
}
/// Speaks only HTTP/2, without TLS. Every answer takes a moment, so that requests overlap.
async fn http2_server(data: Arc<Vec<u8>>) -> Http2Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/part", listener.local_addr().unwrap());
    let (connections, most_at_once, active) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (opened, most) = (connections.clone(), most_at_once.clone());
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            opened.fetch_add(1, Ordering::SeqCst);
            let (data, most, active) = (data.clone(), most.clone(), active.clone());
            tokio::spawn(async move {
                let Ok(mut connection) = h2::server::handshake(socket).await else { return };
                while let Some(Ok((request, mut respond))) = connection.accept().await {
                    let (data, most, active) = (data.clone(), most.clone(), active.clone());
                    tokio::spawn(async move {
                        most.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        let range = request.headers().get("range").map(|value| value.to_str().unwrap().strip_prefix("bytes=").unwrap().to_owned());
                        let (start, end) = range.as_deref().and_then(|range| range.split_once('-')).map_or((0, data.len() - 1), |(start, end)| {
                            (start.parse().unwrap(), end.parse().unwrap_or(data.len() - 1))
                        });
                        let response = http::Response::builder()
                            .status(if range.is_some() { 206 } else { 200 })
                            .header("content-range", format!("bytes {start}-{end}/{}", data.len()))
                            .header("content-length", end + 1 - start)
                            .body(())
                            .unwrap();
                        let mut stream = respond.send_response(response, false).unwrap();
                        let _ = stream.send_data(bytes::Bytes::copy_from_slice(&data[start..=end]), true);
                        active.fetch_sub(1, Ordering::SeqCst);
                    });
                }
            });
        }
    });
    Http2Server { url, connections, most_at_once }
}
fn lines(shared: fn() -> reqwest::ClientBuilder) -> transfer::Lines {
    transfer::Lines::new(reqwest::Client::new(), || Ok(transfer::http2(shared()).build()?)).unwrap()
}
fn only_http2() -> reqwest::ClientBuilder {
    reqwest::Client::builder().http2_prior_knowledge()
}
fn quiet() -> Progress {
    Arc::new(|_: &str, _: u64, _: u64| {})
}

#[tokio::test(flavor = "multi_thread")]
async fn over_http2_a_large_part_takes_many_requests_and_two_connections() {
    let data = large(140 * MIB + 12_345);
    let server = http2_server(data.clone()).await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("part");
    let package = package(server.url.clone(), &data);
    transfer::download(&lines(only_http2), &package, &path, None, &Arc::default(), &quiet(), "downloading", 0, package.size).await.unwrap();
    assert!(std::fs::read(&path).unwrap() == *data);
    assert_eq!(server.connections.load(Ordering::SeqCst), 2);
    let most = server.most_at_once.load(Ordering::SeqCst);
    assert!((9..=20).contains(&most), "{most} at once");
}

#[tokio::test(flavor = "multi_thread")]
async fn over_http2_more_small_files_arrive_together() {
    let data = large(1000);
    let server = http2_server(data.clone()).await;
    let directory = tempfile::tempdir().unwrap();
    let wanted: Vec<_> = (0..80).map(|index| (package(server.url.clone(), &data), directory.path().join(index.to_string()))).collect();
    transfer::files(&lines(only_http2), &wanted, None, &Arc::default(), &quiet(), "downloading", |_| Ok(())).await.unwrap();
    assert_eq!(server.connections.load(Ordering::SeqCst), 2);
    let most = server.most_at_once.load(Ordering::SeqCst);
    assert!((9..=20).contains(&most), "{most} at once");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_without_http2_never_gets_more_than_eight_connections() {
    let data = large(70 * MIB);
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("part");
    let lines = lines(reqwest::Client::builder);
    let package = package(server.url.clone(), &data);
    transfer::download(&lines, &package, &path, None, &Arc::default(), &quiet(), "downloading", 0, package.size).await.unwrap();
    assert_eq!(server.most_at_once.load(Ordering::SeqCst), 8);
}

#[tokio::test(flavor = "multi_thread")]
async fn where_http2_fails_the_download_goes_on_without_it() {
    let data = large(20 * MIB);
    // This server takes the start of HTTP/2 for a request without a range, and answers with something else.
    let server = range_server(data.clone(), |_, _| Reply::Normal).await;
    let directory = tempfile::tempdir().unwrap();
    let lines = lines(only_http2);
    let package = package(server.url.clone(), &data);
    let tries = || server.requests.lock().unwrap().iter().filter(|request| request.1.is_none()).count();
    transfer::download(&lines, &package, &directory.path().join("0"), None, &Arc::default(), &quiet(), "downloading", 0, package.size).await.unwrap();
    assert!(std::fs::read(directory.path().join("0")).unwrap() == *data);
    let before = tries();
    assert!(before > 0, "HTTP/2 was not tried");
    transfer::download(&lines, &package, &directory.path().join("1"), None, &Arc::default(), &quiet(), "downloading", 0, package.size).await.unwrap();
    assert_eq!(tries(), before, "HTTP/2 was tried again");
}
