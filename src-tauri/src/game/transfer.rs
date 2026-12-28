use super::{Control, Paused, Progress, model::Package};
use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use md5::{Digest, Md5};
use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncWriteExt,
    task::{AbortHandle, JoinSet},
};

/// One connection to the game servers often gets only a fraction of the player's line, so large files are fetched in
/// blocks over several. With HTTP/1.1 each connection carries one request at a time.
const CONNECTIONS: usize = 8;
/// How many HTTP/2 connections there are, and how many requests they carry together. A request does not wait for
/// the one before it, so these few are faster than `CONNECTIONS`, most of all with small files.
const SHARED: usize = 2;
const STREAMS: usize = 20;
const BLOCK: u64 = 4 * 1024 * 1024;
/// How far a block may be ahead of the end of the file, which is also what may wait in memory.
const WINDOW: u64 = 16 * BLOCK;
const SHARED_WINDOW: u64 = 24 * BLOCK;
/// The block that everything waits for is requested a second time after this long.
const SLOW_BLOCK: Duration = Duration::from_secs(5);
/// How long a download waits for a lost internet connection, long enough to restart a router.
const PATIENCE: Duration = Duration::from_secs(5 * 60);
/// The same before anything has arrived, when a firewall or a wrong clock is as likely and waiting does not help.
const FIRST_PATIENCE: Duration = Duration::from_secs(30);
/// The connections of one operation.
#[derive(Clone)]
pub struct Lines {
    plain: reqwest::Client,
    shared: Vec<reqwest::Client>,
    seen: Arc<Seen>,
}
#[derive(Default)]
struct Seen {
    next: AtomicUsize,
    /// The server answered over HTTP/2. Until then there may be one connection per request.
    multiplexed: AtomicBool,
    /// HTTP/2 failed where HTTP/1.1 did not, as behind some proxies.
    broken: AtomicBool,
}
impl From<reqwest::Client> for Lines {
    /// HTTP/1.1 only.
    fn from(plain: reqwest::Client) -> Self {
        Self { plain, shared: Vec::new(), seen: Arc::default() }
    }
}
impl Lines {
    /// `shared` makes a client that may use HTTP/2; each one has a connection of its own.
    pub fn new(plain: reqwest::Client, shared: impl Fn() -> Result<reqwest::Client>) -> Result<Self> {
        Ok(Self { shared: (0..SHARED).map(|_| shared()).collect::<Result<_>>()?, ..plain.into() })
    }
    fn pick(&self, plain: bool) -> &reqwest::Client {
        if plain || self.shared.is_empty() || self.seen.broken.load(Ordering::Relaxed) {
            return &self.plain;
        }
        &self.shared[self.seen.next.fetch_add(1, Ordering::Relaxed) % self.shared.len()]
    }
    async fn send(&self, plain: bool, request: impl FnOnce(&reqwest::Client) -> reqwest::RequestBuilder) -> reqwest::Result<reqwest::Response> {
        let response = request(self.pick(plain)).send().await?;
        if response.version() == reqwest::Version::HTTP_2 {
            self.seen.multiplexed.store(true, Ordering::Relaxed);
        }
        Ok(response)
    }
    fn multiplexed(&self, plain: bool) -> bool {
        !plain && self.seen.multiplexed.load(Ordering::Relaxed) && !self.seen.broken.load(Ordering::Relaxed)
    }
}
/// What a client for `Lines::new` needs besides its usual settings.
pub fn http2(client: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    client
        .http2_initial_stream_window_size(BLOCK as u32)
        .http2_initial_connection_window_size(32 * 1024 * 1024)
        // Without this, requests keep going into a connection that died with the player's network.
        .http2_keep_alive_interval(Duration::from_secs(10))
        .http2_keep_alive_timeout(Duration::from_secs(10))
}
pub fn validate_url(text: &str) -> Result<url::Url> {
    let url = url::Url::parse(text)?;
    if url.scheme() != "https"
        && !(url.scheme() == "http"
            && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")))
    {
        bail!("The download address is not secure.")
    }
    if !url.username().is_empty() || url.password().is_some() {
        bail!("Invalid download address.")
    }
    Ok(url)
}
pub fn md5_file(path: &Path) -> Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hash = Md5::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(hex::encode(hash.finalize()))
}
pub async fn checked_md5(path: PathBuf) -> Result<String> {
    tokio::task::spawn_blocking(move || md5_file(&path)).await?
}
pub async fn bounded_body(response: reqwest::Response, cap: usize) -> Result<Vec<u8>> {
    if response.content_length().is_some_and(|n| n > cap as u64) {
        bail!("The update service response is too large.")
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if body.len().saturating_add(chunk.len()) > cap {
            bail!("The update service response is too large.")
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}
/// The server (or a proxy on the way) answered a Range request with the whole file.
#[derive(Debug)]
struct RangeIgnored(u16);
impl std::fmt::Display for RangeIgnored {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "The server ignored the resume request (HTTP {}), so the partial download was kept.", self.0)
    }
}
impl std::error::Error for RangeIgnored {}
/// The connection or the service is gone for now; waiting may help.
#[derive(Debug)]
struct Interrupted(String);
impl std::fmt::Display for Interrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Interrupted {}
/// The complete file does not have the expected content.
#[derive(Debug)]
struct Damaged;
impl std::fmt::Display for Damaged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The downloaded file failed verification. It will be downloaded again.")
    }
}
impl std::error::Error for Damaged {}
fn refused(status: reqwest::StatusCode) -> anyhow::Error {
    let message = format!("Download service returned HTTP {}.", status.as_u16());
    if status.is_server_error() { Interrupted(message).into() } else { anyhow::Error::msg(message) }
}
async fn length(path: &Path) -> u64 {
    tokio::fs::symlink_metadata(path).await.map_or(0, |info| info.len())
}

/// Downloads to `path`, continuing what is already there. The file only ever grows at its end, so its length is
/// always how much of the download is done.
pub async fn download(
    lines: &Lines,
    part: &Package,
    path: &Path,
    limit: Option<u64>,
    control: &Arc<Control>,
    progress: &Progress,
    phase: &str,
    base: u64,
    total: u64,
) -> Result<()> {
    attempts(lines, part, path, limit, control, progress, phase, base, total, connections(limit), FIRST_PATIENCE).await
}
fn connections(limit: Option<u64>) -> usize {
    // Below this much per connection a limit gains nothing from another one.
    limit.filter(|n| *n > 0).map_or(CONNECTIONS, |n| (n / (512 * 1024)).clamp(1, CONNECTIONS as u64) as usize)
}
/// Like `download`, over one connection and without waiting for the internet: for a file that is read while it arrives.
pub async fn download_in_order(
    lines: &Lines,
    part: &Package,
    path: &Path,
    limit: Option<u64>,
    control: &Arc<Control>,
    progress: &Progress,
    phase: &str,
    base: u64,
    total: u64,
) -> Result<()> {
    attempts(lines, part, path, limit, control, progress, phase, base, total, 1, Duration::ZERO).await
}
async fn attempts(
    lines: &Lines,
    part: &Package,
    path: &Path,
    limit: Option<u64>,
    control: &Arc<Control>,
    progress: &Progress,
    phase: &str,
    base: u64,
    total: u64,
    mut connections: usize,
    mut patience: Duration,
) -> Result<()> {
    validate_url(&part.url)?;
    if part.md5.len() != 32 || hex::decode(&part.md5).is_err() {
        bail!("The update service returned invalid package information.")
    }
    // All but `damaged` count since the file last grew, so interruptions do not add up over a long download.
    let (mut attempt, mut objections, mut damaged) = (0, 0, 0);
    let mut offline: Option<Instant> = None;
    loop {
        control.check()?;
        let before = length(path).await;
        // HTTP/2 and HTTP/1.1 take turns until something arrives. After two failures the download goes on plainly, in
        // case the server objects to several connections.
        let plain = attempt % 2 == 1;
        let mut result = if connections > 1 && objections < 2 {
            download_blocks(lines, part, path, limit, control, progress, phase, base, total, connections, plain).await
        } else {
            download_once(lines, part, path, limit, control, progress, phase, base, total, true).await
        };
        if connections > 1 && result.as_ref().is_err_and(|error| error.is::<RangeIgnored>()) {
            connections = 1;
            result = download_once(lines, part, path, limit, control, progress, phase, base, total, true).await;
        }
        match result {
            Ok(()) => {
                if plain && objections > 0 {
                    lines.seen.broken.store(true, Ordering::Relaxed);
                }
                return Ok(());
            }
            Err(error) if error.is::<Paused>() => return Err(error),
            Err(error) => {
                if length(path).await > before {
                    (attempt, objections, offline) = (0, 0, None);
                    if !patience.is_zero() {
                        patience = PATIENCE;
                    }
                }
                let network = error.downcast_ref::<reqwest::Error>();
                if !network.is_some_and(reqwest::Error::is_connect) {
                    objections += 1;
                }
                let file = error.downcast_ref::<std::io::Error>();
                let give_up = if error.is::<Damaged>() || file.is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
                    // Gone right after it was written, usually by an antivirus. Once may be bad luck.
                    damaged += 1;
                    damaged == 2
                } else if let Some(file) = file {
                    // Another program, often an antivirus scan, may hold the file for a moment. Windows' 225 and 226
                    // mean that an antivirus blocked it for good.
                    attempt == 5
                        || matches!(file.kind(), std::io::ErrorKind::StorageFull | std::io::ErrorKind::FileTooLarge)
                        || (cfg!(windows) && matches!(file.raw_os_error(), Some(225 | 226)))
                } else if network.is_some() || error.is::<Interrupted>() {
                    attempt >= 3 && offline.get_or_insert_with(Instant::now).elapsed() >= patience
                } else {
                    attempt == 3
                };
                if give_up {
                    // The cause goes into the message: the log and the UI only show the outermost context.
                    let message = format!("The download could not finish: {error:#}. Your downloaded data is retained for retry.");
                    return Err(error.context(message));
                }
                if network.is_some() || error.is::<Interrupted>() {
                    progress("reconnecting", base + length(path).await.min(part.size), total);
                }
                tokio::select! {_=control.cancelled()=>return Err(Paused.into()),_=tokio::time::sleep(Duration::from_millis(500<<attempt.min(4)))=>{}}
                attempt += 1;
            }
        }
    }
}
/// Where to continue the download. A file of full length still has to be verified.
async fn resume_offset(part: &Package, path: &Path) -> Result<u64> {
    let mut offset = match tokio::fs::symlink_metadata(path).await {
        Ok(info) => {
            if !info.is_file() || crate::paths::linked(&info) {
                bail!("The download cache contains an unsafe file.")
            }
            info.len()
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(e.into()),
    };
    if offset > part.size {
        tokio::fs::remove_file(path).await?;
        offset = 0;
    }
    if offset > 0 && offset < part.size {
        let path = path.to_path_buf();
        offset = tokio::task::spawn_blocking(move || trim_lost_tail(&path, offset)).await??;
    }
    Ok(offset)
}
/// After a power cut the end of a file can read as zeros although its length was already saved. Kept, they would only
/// show when the whole part is checked, and all of it would be downloaded again. Packages have no such zeros themselves;
/// if one did, only those would be fetched again.
fn trim_lost_tail(path: &Path, length: u64) -> Result<u64> {
    use std::io::{Read, Seek, SeekFrom};
    const PAGE: u64 = 4096;
    let mut file = std::fs::File::open(path)?;
    let mut buffer = vec![0u8; 256 * PAGE as usize];
    let mut end = length;
    let mut kept = None;
    while end > 0 && kept.is_none() {
        // The last page alone settles it for a healthy file.
        let size = if end == length { PAGE } else { buffer.len() as u64 }.min(end);
        let chunk = &mut buffer[..size as usize];
        file.seek(SeekFrom::Start(end - size))?;
        file.read_exact(chunk)?;
        kept = chunk.iter().rposition(|byte| *byte != 0).map(|last| end - size + last as u64 + 1);
        end -= size;
    }
    let kept = kept.unwrap_or(0);
    if length - kept < PAGE {
        return Ok(length);
    }
    std::fs::OpenOptions::new().write(true).open(path)?.set_len(kept)?;
    Ok(kept)
}
async fn correct(part: &Package, path: &Path) -> Result<bool> {
    Ok(checked_md5(path.to_path_buf()).await?.eq_ignore_ascii_case(&part.md5))
}
async fn verify_download(lines: &Lines, part: &Package, path: &Path, control: &Arc<Control>, connections: usize) -> Result<()> {
    if correct(part, path).await? || (mend(lines, part, path, control, connections).await? && correct(part, path).await?) {
        let _ = tokio::fs::remove_file(ledger_path(path)).await;
        return Ok(());
    }
    let _ = tokio::fs::remove_file(ledger_path(path)).await;
    tokio::fs::remove_file(path).await?;
    Err(Damaged.into())
}

fn ledger_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".blocks");
    name.into()
}
/// The hash of every block as it arrived, kept next to the download. The server only publishes a hash of the whole
/// part; with these a file that was damaged on the player's disk can be mended without downloading all of it again.
/// It is a help, not a requirement: without it, or without some of it, more is downloaded.
struct Ledger {
    file: Option<std::fs::File>,
    start: u64,
    length: u64,
    hash: Md5,
}
impl Ledger {
    fn open(path: &Path, offset: u64) -> Self {
        let path = ledger_path(path);
        let safe = std::fs::symlink_metadata(&path).map_or(true, |info| info.is_file() && !crate::paths::linked(&info));
        let mut options = std::fs::OpenOptions::new();
        options.create(true);
        if offset == 0 { options.write(true).truncate(true) } else { options.append(true) };
        Self { file: safe.then(|| options.open(path).ok()).flatten(), start: offset, length: 0, hash: Md5::new() }
    }
    fn add(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let (now, rest) = data.split_at(data.len().min((BLOCK - self.length) as usize));
            self.hash.update(now);
            self.length += now.len() as u64;
            if self.length == BLOCK {
                self.note();
            }
            data = rest;
        }
    }
    fn note(&mut self) {
        use std::io::Write;
        let hash = hex::encode(self.hash.finalize_reset());
        if let Some(file) = &mut self.file {
            // The line break first ends a line that a power cut left unfinished.
            let _ = file.write_all(format!("\n{} {} {hash}", self.start, self.length).as_bytes());
        }
        self.start += self.length;
        self.length = 0;
    }
}
impl Drop for Ledger {
    fn drop(&mut self) {
        if self.length > 0 {
            self.note();
        }
    }
}
/// The parts of the file that are not known to be as they arrived.
fn damaged_ranges(path: &Path, size: u64) -> Result<Vec<(u64, u64)>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut text = Vec::new();
    match std::fs::File::open(ledger_path(path)) {
        Ok(file) => file.take(16 * 1024 * 1024).read_to_end(&mut text)?,
        Err(_) => return Ok(vec![(0, size)]),
    };
    let mut noted: Vec<(u64, u64, &str)> = std::str::from_utf8(&text)
        .unwrap_or("")
        .lines()
        .filter_map(|line| {
            let mut words = line.split(' ');
            let (start, length) = (words.next()?.parse().ok()?, words.next()?.parse().ok()?);
            (length <= BLOCK && size.checked_sub(length)? >= start).then_some((start, length, words.next()?))
        })
        .collect();
    noted.sort_unstable();
    let mut file = std::fs::File::open(path)?;
    let mut buffer = Vec::new();
    let mut ranges = Vec::new();
    let mut good = 0;
    for (start, length, hash) in noted {
        buffer.resize(length as usize, 0);
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut buffer)?;
        if hex::encode(Md5::digest(&buffer)) == hash {
            if start > good {
                ranges.push((good, start));
            }
            good = good.max(start + length);
        }
    }
    if good < size {
        ranges.push((good, size));
    }
    Ok(ranges)
}
/// Downloads only what was damaged after it arrived. False when that is not known or everything is.
async fn mend(lines: &Lines, part: &Package, path: &Path, control: &Arc<Control>, connections: usize) -> Result<bool> {
    use tokio::io::AsyncSeekExt;
    let (file, size) = (path.to_path_buf(), part.size);
    let ranges = tokio::task::spawn_blocking(move || damaged_ranges(&file, size)).await??;
    if ranges.is_empty() || ranges == [(0, size)] {
        return Ok(false);
    }
    let blocks = Blocks::new(lines, part, None, true);
    let pieces = ranges.into_iter().flat_map(|(start, end)| {
        (start..end).step_by(BLOCK as usize).map(move |start| (start, BLOCK.min(end - start)))
    });
    let mut arriving = futures_util::stream::iter(pieces)
        .map(|(start, length)| {
            let blocks = &blocks;
            async move { (start, blocks.fetch(start, length).await) }
        })
        .buffer_unordered(connections);
    let mut file = tokio::fs::OpenOptions::new().write(true).open(path).await?;
    loop {
        let piece = tokio::select! { _ = control.cancelled() => return Err(Paused.into()), piece = arriving.next() => piece };
        match piece {
            None => break,
            Some((_, Err(error))) if error.is::<RangeIgnored>() => return Ok(false),
            Some((start, data)) => {
                file.seek(std::io::SeekFrom::Start(start)).await?;
                file.write_all(&data?.0).await?;
                file.flush().await?;
            }
        }
    }
    Ok(true)
}
/// Bytes of unfinished blocks, for the progress display. A block that is given up takes its bytes back.
struct Received {
    all: Arc<AtomicU64>,
    here: u64,
}
impl Drop for Received {
    fn drop(&mut self) {
        self.all.fetch_sub(self.here, Ordering::Relaxed);
    }
}
/// The speed limit, shared by all connections.
struct Pace {
    limit: Option<u64>,
    started: Instant,
    bytes: AtomicU64,
}
impl Pace {
    async fn after(&self, bytes: u64) {
        let bytes = self.bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if let Some(limit) = self.limit.filter(|n| *n > 0) {
            let due = Duration::from_secs_f64(bytes as f64 / limit as f64);
            if let Some(wait) = due.checked_sub(self.started.elapsed()) {
                tokio::time::sleep(wait).await;
            }
        }
    }
}
struct Blocks {
    lines: Lines,
    plain: bool,
    url: String,
    size: u64,
    pace: Pace,
    received: Arc<AtomicU64>,
}
impl Blocks {
    fn new(lines: &Lines, part: &Package, limit: Option<u64>, plain: bool) -> Self {
        Self {
            lines: lines.clone(),
            plain,
            url: part.url.clone(),
            size: part.size,
            pace: Pace { limit, started: Instant::now(), bytes: AtomicU64::new(0) },
            received: Arc::default(),
        }
    }
    fn length(&self, start: u64) -> u64 {
        BLOCK.min(self.size - start)
    }
    async fn fetch(&self, start: u64, length: u64) -> Result<(Vec<u8>, Received)> {
        let mut attempt = 0;
        loop {
            match self.fetch_once(start, length).await {
                Err(_) if attempt < 3 => tokio::time::sleep(Duration::from_millis(500 << attempt)).await,
                result => return result,
            }
            attempt += 1;
        }
    }
    async fn fetch_once(&self, start: u64, length: u64) -> Result<(Vec<u8>, Received)> {
        let range = format!("{start}-{}", start + length - 1);
        let response = self
            .lines
            .send(self.plain, |client| client.get(&self.url).header("Accept-Encoding", "identity").header("Range", format!("bytes={range}")))
            .await?;
        validate_url(response.url().as_str())?;
        let status = response.status();
        if status.is_success() && status != reqwest::StatusCode::PARTIAL_CONTENT {
            return Err(RangeIgnored(status.as_u16()).into());
        }
        if !status.is_success() {
            return Err(refused(status));
        }
        let expected = format!("bytes {range}/{}", self.size);
        if response.headers().get("content-range").and_then(|v| v.to_str().ok()) != Some(expected.as_str()) {
            bail!("The server returned an invalid resumed download.")
        }
        let mut data = Vec::with_capacity(length as usize);
        let mut received = Received { all: self.received.clone(), here: 0 };
        let mut stream = response.bytes_stream();
        while let Some(chunk) = tokio::time::timeout(Duration::from_secs(30), stream.next())
            .await
            .map_err(|_| Interrupted("The download stopped responding.".into()))?
        {
            let chunk = chunk?;
            if (data.len() + chunk.len()) as u64 > length {
                bail!("The server sent more data than expected.")
            }
            data.extend_from_slice(&chunk);
            received.here += chunk.len() as u64;
            received.all.fetch_add(chunk.len() as u64, Ordering::Relaxed);
            self.pace.after(chunk.len() as u64).await;
        }
        if data.len() as u64 != length {
            return Err(Interrupted("The download ended before the file was complete.".into()).into())
        }
        Ok((data, received))
    }
}
/// A block that is being fetched, possibly by two requests at once.
struct Running {
    since: Instant,
    left: usize,
    requests: Vec<AbortHandle>,
}
async fn download_blocks(
    lines: &Lines,
    part: &Package,
    path: &Path,
    limit: Option<u64>,
    control: &Arc<Control>,
    progress: &Progress,
    phase: &str,
    base: u64,
    total: u64,
    connections: usize,
    plain: bool,
) -> Result<()> {
    if part.size < 2 * BLOCK {
        return download_once(lines, part, path, limit, control, progress, phase, base, total, plain).await;
    }
    let mut written = resume_offset(part, path).await?;
    super::space::ensure_available(path, part.size - written)?;
    let mut file = tokio::fs::OpenOptions::new().create(true).append(true).open(path).await?;
    let mut ledger = Ledger::open(path, written);
    let blocks = Arc::new(Blocks::new(lines, part, limit, plain));
    // Dropping the set, on a pause or an error, ends every request.
    let mut requests = JoinSet::new();
    let mut running: HashMap<u64, Running> = HashMap::new();
    let mut waiting: BTreeMap<u64, (Vec<u8>, Received)> = BTreeMap::new();
    let mut next = written;
    let first = written;
    let mut shown = written;
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    while written < part.size {
        let request = |requests: &mut JoinSet<_>, start| {
            let blocks = blocks.clone();
            requests.spawn(async move { (start, blocks.fetch(start, blocks.length(start)).await) })
        };
        let (at_once, window) = if limit.is_none_or(|n| n == 0) && lines.multiplexed(plain) { (STREAMS, SHARED_WINDOW) } else { (connections, WINDOW) };
        while requests.len() < at_once && next < part.size && next < written + window {
            let handle = request(&mut requests, next);
            running.insert(next, Running { since: Instant::now(), left: 1, requests: vec![handle] });
            next += blocks.length(next);
        }
        if requests.len() < at_once && limit.is_none_or(|n| n == 0) {
            if let Some(first) = running.get_mut(&written) {
                if first.requests.len() == 1 && first.since.elapsed() > SLOW_BLOCK {
                    first.requests.push(request(&mut requests, written));
                    first.left += 1;
                }
            }
        }
        tokio::select! {
            _ = control.cancelled() => return Err(Paused.into()),
            _ = tick.tick() => {
                let now = written + blocks.received.load(Ordering::Relaxed);
                shown = shown.max(now.min(part.size));
                if shown > first {
                    progress(phase, base + shown, total);
                }
            }
            Some(done) = requests.join_next() => {
                let (start, result) = match done {
                    Ok(done) => done,
                    Err(error) if error.is_cancelled() => continue,
                    Err(error) => return Err(error.into()),
                };
                // Without an entry the other request for this block was first.
                let Some(block) = running.get_mut(&start) else { continue };
                match result {
                    Ok(block) => {
                        for other in running.remove(&start).unwrap().requests {
                            other.abort();
                        }
                        waiting.insert(start, block);
                    }
                    Err(error) => {
                        block.left -= 1;
                        if block.left == 0 {
                            return Err(error);
                        }
                    }
                }
                while let Some((data, received)) = waiting.remove(&written) {
                    file.write_all(&data).await?;
                    file.flush().await?;
                    ledger.add(&data);
                    written += data.len() as u64;
                    drop(received);
                }
            }
        }
    }
    drop((file, ledger));
    progress(phase, base + part.size, total);
    verify_download(lines, part, path, control, connections).await
}
async fn download_once(
    lines: &Lines,
    part: &Package,
    path: &Path,
    limit: Option<u64>,
    control: &Arc<Control>,
    progress: &Progress,
    phase: &str,
    base: u64,
    total: u64,
    plain: bool,
) -> Result<()> {
    if part.size == 0 {
        if !part
            .md5
            .eq_ignore_ascii_case("d41d8cd98f00b204e9800998ecf8427e")
        {
            bail!("Invalid empty-file hash.")
        }
        if let Ok(info) = tokio::fs::symlink_metadata(path).await {
            if !info.is_file() || crate::paths::linked(&info) {
                bail!("Unsafe empty-file cache path.")
            }
        }
        tokio::fs::File::create(path).await?.flush().await?;
        return Ok(());
    }
    let mut offset = resume_offset(part, path).await?;
    if offset == part.size {
        progress(phase, base + part.size, total);
        return verify_download(lines, part, path, control, 1).await;
    }
    super::space::ensure_available(path, part.size.saturating_sub(offset))?;
    let request = lines.send(plain, |client| {
        let request = client.get(&part.url).header("Accept-Encoding", "identity");
        if offset > 0 { request.header("Range", format!("bytes={offset}-")) } else { request }
    });
    let response = tokio::select! {_=control.cancelled()=>return Err(Paused.into()),response=request=>response?};
    validate_url(response.url().as_str())?;
    if response.status() == reqwest::StatusCode::PARTIAL_CONTENT {
        let value = response
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let expected = format!("bytes {offset}-");
        let parsed = value
            .strip_prefix(&expected)
            .and_then(|v| v.split_once('/'))
            .and_then(|(end, total)| Some((end.parse::<u64>().ok()?, total.parse::<u64>().ok()?)));
        if !parsed
            .is_some_and(|(end, total)| total == part.size && end.checked_add(1) == Some(part.size))
        {
            bail!("The server returned an invalid resumed download.")
        }
    } else if response.status().is_success() {
        if offset > 0 {
            // The server (or a proxy on the way) ignored the Range header. Truncating here would silently throw
            // away what was already downloaded; keep it and let the caller retry, usually over another route.
            return Err(RangeIgnored(response.status().as_u16()).into());
        }
    } else {
        return Err(refused(response.status()));
    }
    if response
        .content_length()
        .is_some_and(|n| n != part.size - offset)
    {
        bail!("The server returned an incorrect download size.")
    }
    super::space::ensure_available(path, part.size.saturating_sub(offset))?;
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(offset == 0)
        .append(offset > 0)
        .open(path)
        .await?;
    let mut ledger = Ledger::open(path, offset);
    let started = Instant::now();
    let initial = offset;
    let mut shown: Option<Instant> = None;
    let mut stream = response.bytes_stream();
    loop {
        let chunk = tokio::select! {_=control.cancelled()=>{file.flush().await?;return Err(Paused.into())},next=tokio::time::timeout(Duration::from_secs(30),stream.next())=>next.map_err(|_| Interrupted("The download stopped responding.".into()))?};
        let Some(chunk) = chunk else { break };
        let chunk = chunk?;
        offset = offset
            .checked_add(chunk.len() as u64)
            .context("Download size overflow")?;
        if offset > part.size {
            bail!("The server sent more data than expected.")
        }
        file.write_all(&chunk).await?;
        ledger.add(&chunk);
        // Chunks come far faster than anyone can read, and each report is drawn.
        if offset == part.size || shown.is_none_or(|at| at.elapsed() >= Duration::from_millis(100)) {
            shown = Some(Instant::now());
            progress(phase, base + offset, total);
        }
        if let Some(limit) = limit.filter(|n| *n > 0) {
            let expected = Duration::from_secs_f64((offset - initial) as f64 / limit as f64);
            if let Some(wait) = expected.checked_sub(started.elapsed()) {
                tokio::select! {_=control.cancelled()=>{file.flush().await?;return Err(Paused.into())},_=tokio::time::sleep(wait)=>{}}
            }
        }
    }
    file.flush().await?;
    drop((file, ledger));
    if offset != part.size {
        return Err(Interrupted("The download ended before the file was complete.".into()).into())
    }
    verify_download(lines, part, path, control, 1).await
}
/// What several downloads that run at once have done together, reported as one.
struct Together {
    files: std::sync::Mutex<Vec<Share>>,
    total: u64,
    progress: Progress,
}
#[derive(Clone, Copy, Default)]
struct Share {
    bytes: u64,
    running: bool,
    waiting: bool,
}
impl Together {
    fn change(&self, index: usize, change: impl FnOnce(&mut Share)) -> (bool, u64) {
        let mut files = self.files.lock().unwrap();
        change(&mut files[index]);
        // One file that lost its connection is no news while others still arrive.
        let mut running = files.iter().filter(|file| file.running).peekable();
        let waiting = running.peek().is_some() && running.all(|file| file.waiting);
        (waiting, files.iter().map(|file| file.bytes).sum())
    }
}
/// Downloads separate files as one transfer. Small ones arrive several at a time, because one after another most of the
/// time goes into asking for the next one. Large ones already use every connection. `finished` gets the index of each
/// complete file. After an error nothing new starts, but what is running still ends, so no write is left behind.
pub async fn files(
    lines: &Lines,
    wanted: &[(Package, PathBuf)],
    limit: Option<u64>,
    control: &Arc<Control>,
    progress: &Progress,
    phase: &str,
    mut finished: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let total = wanted.iter().try_fold(0u64, |n, (file, _)| n.checked_add(file.size)).context("Package size overflow")?;
    let together = Arc::new(Together { files: std::sync::Mutex::new(vec![Share::default(); wanted.len()]), total, progress: progress.clone() });
    let (small, large): (Vec<usize>, Vec<usize>) = (0..wanted.len()).partition(|index| wanted[*index].0.size < 2 * BLOCK);
    // The speed limit counts per file, so with one they take turns.
    let limited = limit.is_some_and(|n| n > 0);
    let failed = AtomicBool::new(false);
    let mut failure = None;
    let one = |index: usize| {
        let (together, failed) = (together.clone(), &failed);
        async move {
            if failed.load(Ordering::Relaxed) {
                return None;
            }
            let (file, path) = &wanted[index];
            together.change(index, |share| share.running = true);
            let own: Progress = {
                let (together, phase) = (together.clone(), phase.to_owned());
                Arc::new(move |now, bytes, _| {
                    let waits = now == "reconnecting";
                    let (waiting, done) = together.change(index, |share| (share.bytes, share.waiting) = (bytes, waits));
                    (together.progress)(if waiting { "reconnecting" } else { &phase }, done, together.total)
                })
            };
            let result = download(lines, file, path, limit, control, &own, phase, 0, file.size).await;
            together.change(index, |share| share.running = false);
            Some((index, result))
        }
    };
    for (group, alone) in [(small, limited), (large, true)] {
        let mut group = group.into_iter();
        let mut arriving = futures_util::stream::FuturesUnordered::new();
        loop {
            let at_once = if alone { 1 } else if lines.multiplexed(false) { STREAMS } else { CONNECTIONS };
            while arriving.len() < at_once {
                let Some(index) = group.next() else { break };
                arriving.push(one(index));
            }
            let Some(done) = arriving.next().await else { break };
            let Some((index, result)) = done else { continue };
            if let Err(error) = result.and_then(|()| finished(index)) {
                failed.store(true, Ordering::Relaxed);
                failure.get_or_insert(error);
            }
        }
    }
    failure.map_or(Ok(()), Err)
}
pub async fn parts(
    lines: &Lines,
    packages: &[Package],
    directory: &Path,
    limit: Option<u64>,
    control: &Arc<Control>,
    progress: &Progress,
    phase: &str,
) -> Result<Vec<PathBuf>> {
    if packages.is_empty() || packages.len() > 4096 {
        bail!("The update does not contain valid package parts.")
    }
    crate::paths::ensure_directory(directory)?;
    let total = packages
        .iter()
        .try_fold(0u64, |n, p| n.checked_add(p.size))
        .context("Package size overflow")?;
    let mut base = 0;
    let mut paths = Vec::new();
    for part in packages {
        let path = directory.join(format!("part-{}", part.md5));
        if part.md5.len() != 32 || !part.md5.bytes().all(|b| b.is_ascii_hexdigit()) {
            bail!("Invalid package hash.")
        }
        attempts(
            lines, part, &path, limit, control, progress, phase, base, total, connections(limit),
            // Between two parts the connection is known to work.
            if base > 0 { PATIENCE } else { FIRST_PATIENCE },
        )
        .await?;
        base += part.size;
        paths.push(path);
    }
    Ok(paths)
}
