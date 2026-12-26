use std::collections::HashSet;
mod md5_lookup;
pub(crate) use md5_lookup::ExpectedMd5;
pub use md5_lookup::Md5Lookup;

use std::path::{Path, PathBuf};

use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;

use crate::error::{Error, Result};

/// Size thresholds for adaptive chunk sizing.
const SMALL_FILE: u64 = 32 * 1024 * 1024; // 32 MiB
const MEDIUM_FILE: u64 = 256 * 1024 * 1024; // 256 MiB
const LARGE_FILE: u64 = 2 * 1024 * 1024 * 1024; // 2 GiB

/// Maximum retry attempts per chunk.
const MAX_RETRIES: u32 = 5;

/// Base delay for the first per-chunk retry backoff, in milliseconds.
const BACKOFF_BASE_MS: u64 = 500;

/// Upper bound on a single per-chunk backoff (before jitter), in milliseconds.
const BACKOFF_CAP_MS: u64 = 15_000;

/// Deterministic exponential backoff for retry `attempt` (1-based), capped.
///
/// Doubles each attempt from [`BACKOFF_BASE_MS`] up to [`BACKOFF_CAP_MS`]:
/// 500, 1000, 2000, 4000, ... ms. Jitter is added by the caller so this stays
/// pure and testable.
fn backoff_base_ms(attempt: u32) -> u64 {
    BACKOFF_BASE_MS
        .saturating_mul(1u64 << (attempt - 1))
        .min(BACKOFF_CAP_MS)
}

/// Auto-scale floor for parallel TCP connections on medium+ files.
/// 24 is the safe sweet spot: benched against 16 and 32 on a head-node
/// link to S3 us-east-1, results were within noise (cluster-bound), but
/// on a network with more headroom the extra parallel streams give better
/// aggregate throughput without triggering S3-side TCP fairness pushback
/// (a small regression appeared at 64).
const MEDIUM_FILE_CONNECTIONS: usize = 24;

/// Configuration for parallel chunked downloads.
#[derive(Clone)]
pub struct DownloadConfig {
    /// Number of parallel connections (default 8).
    pub connections: usize,
    /// Bytes per chunk (0 = adaptive sizing based on file size).
    pub chunk_size: u64,
    /// Overwrite existing files.
    pub force: bool,
    /// Verify MD5 checksum after download.
    pub validate: bool,
    /// Show progress bar.
    pub progress: bool,
    /// Attempt to resume interrupted downloads (default true).
    pub resume: bool,
    /// Auto-scale to [`MEDIUM_FILE_CONNECTIONS`] on medium+ files (default
    /// true). Tuned for NCBI S3; ENA's single Apache host chokes under that
    /// many parallel streams, so the ENA fast path sets this `false` and
    /// caps `connections` at [`crate::ena::ENA_MAX_CONNECTIONS`] instead.
    pub auto_scale_connections: bool,
    /// Shared HTTP client. When `None`, a fresh client is built per call.
    /// The orchestrator should pass the same client it uses for SDL/S3 so
    /// TLS sessions and connection pools are reused.
    pub client: Option<reqwest::Client>,
    /// Optional byte prefix to verify on cached files whose MD5 is unknown.
    /// When set, the size-match-skip path reads this many bytes from the
    /// existing file and rejects it on mismatch — catches stale/truncated
    /// temp files from prior interrupted runs that happen to match the
    /// expected size. Currently wired up by `download_sra` with the KAR
    /// archive magic (`NCBI.sra`) so a corrupt `.sracha-tmp-*.sra` cannot
    /// silently feed garbage to the VDB decoder.
    pub expected_prefix: Option<Vec<u8>>,
}

/// How many times to re-enter a resumable transfer, and how long to wait
/// between attempts.
///
/// The per-chunk retry loop in [`download_chunk`] rides out a host that is
/// briefly unhappy — a few seconds of backoff across [`MAX_RETRIES`]
/// attempts. It cannot ride out an outage measured in minutes, which is what
/// ENA produces during an instability window: one chunk burns its attempts,
/// its error aborts the whole file, and a multi-hour transfer that was nearly
/// finished exits with the user left to re-run it by hand.
///
/// This policy governs the outer loop, which waits far longer and then
/// resumes from the `.sracha-progress` sidecar. Completed chunks are not
/// re-fetched, so a retry costs only the bytes still missing.
#[derive(Debug, Clone)]
pub struct TransferRetryPolicy {
    /// Total whole-file attempts, including the first. `1` disables retrying.
    pub attempts: u32,
    /// Delay before the first resume; doubles on each subsequent attempt.
    pub base_delay: std::time::Duration,
    /// Upper bound on any single delay, before jitter.
    pub cap_delay: std::time::Duration,
}

impl Default for TransferRetryPolicy {
    fn default() -> Self {
        Self {
            attempts: 4,
            base_delay: std::time::Duration::from_secs(30),
            cap_delay: std::time::Duration::from_secs(300),
        }
    }
}

impl TransferRetryPolicy {
    /// Disable outer retries entirely.
    pub fn none() -> Self {
        Self {
            attempts: 1,
            ..Self::default()
        }
    }

    /// Deterministic exponential delay before `attempt` (1-based), capped.
    /// Jitter is added by the caller so this stays pure and testable.
    fn base_delay_for(&self, attempt: u32) -> std::time::Duration {
        let shift = attempt.saturating_sub(1).min(31);
        self.base_delay
            .saturating_mul(1u32 << shift)
            .min(self.cap_delay)
    }
}

/// Is `e` worth another whole-file attempt?
///
/// Only transport failures are, because those leave the partial file and its
/// sidecar intact for a resume. The others would either waste the wait or do
/// the wrong thing: a cancellation is the user's decision; a checksum
/// mismatch has already deleted the output, so "resuming" would silently
/// become a full re-download of a file we have no reason to think will hash
/// differently; and an I/O error is usually a full disk or bad permissions,
/// which waiting does not fix.
fn is_resumable_transfer_error(e: &Error) -> bool {
    matches!(e, Error::Http(_) | Error::Download { .. })
}

/// [`download_file`], re-entered on transport failure so a resumable transfer
/// survives an outage longer than the per-chunk retry budget.
///
/// Each retry resumes via the progress sidecar rather than starting over.
/// Retrying is skipped when `config.resume` is off, since every attempt would
/// then re-fetch the file from byte zero.
pub async fn download_file_with_retries(
    urls: &[String],
    expected_size: u64,
    expected_md5: Option<&str>,
    output_path: &Path,
    config: &DownloadConfig,
    policy: &TransferRetryPolicy,
) -> Result<DownloadResult> {
    let md5 = ExpectedMd5::Known(expected_md5);
    retry_download(urls, expected_size, md5, output_path, config, policy).await
}

/// The loop behind [`download_file_with_retries`].
async fn retry_download(
    urls: &[String],
    expected_size: u64,
    md5: ExpectedMd5<'_>,
    output_path: &Path,
    config: &DownloadConfig,
    policy: &TransferRetryPolicy,
) -> Result<DownloadResult> {
    let attempts = if config.resume {
        policy.attempts.max(1)
    } else {
        1
    };

    // `force` means "start fresh". That is right for the first attempt and
    // wrong for every later one: left set, it would delete the partial file
    // and sidecar each time, so each "resume" would restart from zero.
    let resume_config = if config.force {
        let mut c = config.clone();
        c.force = false;
        Some(c)
    } else {
        None
    };

    let mut last_error: Option<Error> = None;

    for attempt in 0..attempts {
        if attempt > 0 {
            let base = policy.base_delay_for(attempt);
            let delay = base
                + std::time::Duration::from_millis(crate::util::jitter_ms(
                    base.as_millis().min(u128::from(u64::MAX)) as u64,
                ));
            tracing::warn!(
                "transfer failed ({}); resuming {} in {:?} (attempt {}/{attempts})",
                last_error
                    .as_ref()
                    .map(|e| e.to_string())
                    .unwrap_or_default(),
                output_path.display(),
                delay,
                attempt + 1,
            );
            // The pause can run to minutes; say so rather than leaving a
            // stalled progress bar as the only sign of life.
            crate::status!(
                "warning: transfer interrupted — resuming in {}s (attempt {}/{attempts})",
                delay.as_secs(),
                attempt + 1,
            );
            tokio::time::sleep(delay).await;
        }

        let cfg = if attempt == 0 {
            config
        } else {
            resume_config.as_ref().unwrap_or(config)
        };

        match download_file_expecting(urls, expected_size, md5, output_path, cfg).await {
            Ok(result) => return Ok(result),
            Err(e) if is_resumable_transfer_error(&e) => last_error = Some(e),
            // Not worth another attempt — surface it now.
            Err(e) => return Err(e),
        }
    }

    Err(last_error.unwrap_or_else(|| Error::Download {
        accession: String::new(),
        message: "transfer failed with no error captured".into(),
    }))
}

impl Default for DownloadConfig {
    fn default() -> Self {
        Self {
            connections: 8,
            chunk_size: 0, // adaptive
            force: false,
            validate: true,
            progress: true,
            resume: true,
            auto_scale_connections: true,
            client: None,
            expected_prefix: None,
        }
    }
}

/// Result of a successful download.
pub struct DownloadResult {
    /// Path to the downloaded file.
    pub path: PathBuf,
    /// Size in bytes.
    pub size: u64,
    /// MD5 hex digest (if validation was performed).
    pub md5: Option<String>,
    /// Bytes actually transferred over the network this session.
    /// Zero when the file was already complete (skipped).
    pub bytes_transferred: u64,
}

/// Information gathered from probing the server.
struct ProbeResult {
    /// Whether the server supports HTTP Range requests.
    supports_range: bool,
    /// Content-Length reported by the server.
    content_length: Option<u64>,
}

/// A byte range for one chunk of the download.
#[derive(Debug, Clone, Copy)]
struct ChunkRange {
    start: u64,
    end: u64, // inclusive
}

impl ChunkRange {
    fn len(&self) -> u64 {
        self.end - self.start + 1
    }
}

/// Choose the chunk size based on file size (adaptive) or use the configured value.
fn effective_chunk_size(file_size: u64, config: &DownloadConfig) -> u64 {
    if config.chunk_size > 0 {
        return config.chunk_size;
    }
    // Adaptive sizing.
    if file_size < MEDIUM_FILE {
        8 * 1024 * 1024 // 8 MiB
    } else if file_size < LARGE_FILE {
        16 * 1024 * 1024 // 16 MiB
    } else {
        64 * 1024 * 1024 // 64 MiB
    }
}

/// Divide the file into byte-range chunks.
fn plan_chunks(file_size: u64, chunk_size: u64) -> Vec<ChunkRange> {
    let mut chunks = Vec::new();
    let mut offset = 0u64;
    while offset < file_size {
        let end = std::cmp::min(offset + chunk_size - 1, file_size - 1);
        chunks.push(ChunkRange { start: offset, end });
        offset = end + 1;
    }
    chunks
}

/// Probe the first URL with a HEAD request to check Range support and size.
async fn probe_url(client: &reqwest::Client, url: &str) -> Result<ProbeResult> {
    let resp = client.head(url).send().await?;

    if !resp.status().is_success() {
        return Err(Error::Download {
            accession: String::new(),
            message: format!("HEAD request failed with HTTP {}", resp.status()),
        });
    }

    let supports_range = resp
        .headers()
        .get(reqwest::header::ACCEPT_RANGES)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("bytes"));

    // reqwest's content_length() may return 0 for HEAD responses when the
    // body is empty. Read the raw header instead.
    let content_length = resp
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());

    Ok(ProbeResult {
        supports_range,
        content_length,
    })
}

/// Download a single chunk with retries and exponential backoff.
async fn download_chunk(
    client: &reqwest::Client,
    url: &str,
    chunk: ChunkRange,
    file: &std::sync::Arc<std::fs::File>,
    progress: Option<&indicatif::ProgressBar>,
) -> Result<()> {
    let mut last_error = None;

    for attempt in 0..MAX_RETRIES {
        if attempt > 0 {
            // Exponential backoff (500 ms → 15 s cap) with full jitter in
            // `0..base`. The jitter de-synchronizes the many concurrent chunk
            // retries so a struggling host (e.g. ENA refusing connections)
            // isn't hit by a thundering herd all backing off in lockstep.
            let base = backoff_base_ms(attempt);
            let delay = std::time::Duration::from_millis(base + crate::util::jitter_ms(base));
            tracing::warn!(
                "Retrying chunk {}-{} (attempt {}/{}), backoff {:?}",
                chunk.start,
                chunk.end,
                attempt + 1,
                MAX_RETRIES,
                delay,
            );
            tokio::time::sleep(delay).await;
        }

        match try_download_chunk(client, url, chunk, file, progress).await {
            Ok(()) => return Ok(()),
            Err(e) => {
                tracing::warn!(
                    "Chunk {}-{} attempt {} failed: {e}",
                    chunk.start,
                    chunk.end,
                    attempt + 1,
                );
                last_error = Some(e);
            }
        }
    }

    Err(last_error.unwrap_or_else(|| Error::Download {
        accession: String::new(),
        message: "chunk download failed with no error captured".into(),
    }))
}

/// Progress-bar credit for one chunk attempt, rolled back unless the attempt
/// completes.
///
/// A retried chunk re-fetches from byte zero, so bytes credited by a failed
/// attempt must not stay on the bar — otherwise a transfer that retries a lot
/// displays progress it has not made. That is what made a stalled 37 GiB ENA
/// download report `30.99 GiB/30.99 GiB  eta 0s` while chunks were still
/// outstanding, reading as a near-miss when it was nowhere close.
///
/// Rolling back in `Drop` covers every early return, including the `?` inside
/// the streaming loop.
struct ChunkTicks<'a> {
    pb: Option<&'a indicatif::ProgressBar>,
    credited: u64,
    committed: bool,
}

impl<'a> ChunkTicks<'a> {
    fn new(pb: Option<&'a indicatif::ProgressBar>) -> Self {
        Self {
            pb,
            credited: 0,
            committed: false,
        }
    }

    fn credit(&mut self, n: u64) {
        if let Some(pb) = self.pb {
            pb.inc(n);
            self.credited += n;
        }
    }

    /// The chunk landed — its bytes stay on the bar.
    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for ChunkTicks<'_> {
    fn drop(&mut self) {
        if !self.committed
            && let Some(pb) = self.pb
        {
            pb.dec(self.credited);
        }
    }
}

/// Single attempt to download a chunk.
///
/// Streams hyper's response pieces through a bounded mpsc into a
/// single `spawn_blocking` writer that uses `pwrite` on a shared
/// `std::fs::File` (opened once in `download_file`). Pieces are
/// coalesced into a 1 MiB buffer before each positional write, which
/// keeps syscall count near the chunk count instead of the piece
/// count (hyper emits ~16 KiB pieces, so at 70 MiB/s that's ~4500
/// syscalls/s without batching). The channel is bounded at 4 pieces
/// so backpressure throttles hyper when the disk writer falls
/// behind. Progress ticks are coalesced per 256 KiB to cut atomic
/// contention on the indicatif counter.
async fn try_download_chunk(
    client: &reqwest::Client,
    url: &str,
    chunk: ChunkRange,
    file: &std::sync::Arc<std::fs::File>,
    progress: Option<&indicatif::ProgressBar>,
) -> Result<()> {
    let range_header = format!("bytes={}-{}", chunk.start, chunk.end);
    let mut response = client
        .get(url)
        .header(reqwest::header::RANGE, &range_header)
        .send()
        .await?;

    // Require 206. A server that ignores Range and returns 200 with the
    // full body would be pwritten at `chunk.start` and silently corrupt
    // the output; the tail-length check only catches it afterward.
    let status = response.status();
    if status != reqwest::StatusCode::PARTIAL_CONTENT {
        return Err(Error::Download {
            accession: String::new(),
            message: format!("Range request returned HTTP {status} (expected 206)"),
        });
    }

    let (tx, mut rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(4);

    let writer_file = file.clone();
    let writer_start = chunk.start;
    let writer = tokio::task::spawn_blocking(move || -> std::io::Result<u64> {
        const WRITE_THRESHOLD: usize = 1 << 20; // 1 MiB
        let mut offset = writer_start;
        let mut total = 0u64;
        let mut buf: Vec<u8> = Vec::with_capacity(WRITE_THRESHOLD + 64 * 1024);
        while let Some(piece) = rx.blocking_recv() {
            total += piece.len() as u64;
            buf.extend_from_slice(&piece);
            if buf.len() >= WRITE_THRESHOLD {
                crate::util::write_all_at(&writer_file, &buf, offset)?;
                offset += buf.len() as u64;
                buf.clear();
            }
        }
        if !buf.is_empty() {
            crate::util::write_all_at(&writer_file, &buf, offset)?;
        }
        Ok(total)
    });

    // Feed the writer. Abort if it returned early (disk error) — dropping
    // `tx` closes the channel so the writer's `blocking_recv` returns None.
    const PB_TICK_THRESHOLD: u64 = 256 * 1024;
    let mut feed_error: Option<Error> = None;
    let mut pending_ticks = 0u64;
    // Credited through a guard so a failed attempt's bytes are rolled back
    // rather than left on the bar for the retry to double-count.
    let mut ticks = ChunkTicks::new(progress);
    while let Some(piece) = response.chunk().await? {
        let n = piece.len() as u64;
        if tx.send(piece).await.is_err() {
            feed_error = Some(Error::Download {
                accession: String::new(),
                message: format!(
                    "chunk {}-{}: writer task exited while receiving data",
                    chunk.start, chunk.end,
                ),
            });
            break;
        }
        pending_ticks += n;
        if pending_ticks >= PB_TICK_THRESHOLD {
            ticks.credit(pending_ticks);
            pending_ticks = 0;
        }
    }
    drop(tx);
    if pending_ticks > 0 {
        ticks.credit(pending_ticks);
    }

    let bytes_written = writer
        .await
        .map_err(|e| Error::Download {
            accession: String::new(),
            message: format!("writer task panicked: {e}"),
        })?
        .map_err(Error::Io)?;

    if let Some(err) = feed_error {
        return Err(err);
    }

    if bytes_written != chunk.len() {
        return Err(Error::Download {
            accession: String::new(),
            message: format!(
                "chunk {}-{}: expected {} bytes, got {bytes_written}",
                chunk.start,
                chunk.end,
                chunk.len(),
            ),
        });
    }

    // The chunk is on disk in full — its bytes stay counted.
    ticks.commit();
    Ok(())
}

/// Download a file as a single stream (fallback when server lacks Range support).
async fn download_single_stream(
    client: &reqwest::Client,
    url: &str,
    output_path: &Path,
    expected_size: u64,
    progress: Option<&indicatif::ProgressBar>,
) -> Result<()> {
    let mut response = client.get(url).send().await?;

    if !response.status().is_success() {
        return Err(Error::Download {
            accession: String::new(),
            message: format!("GET request failed with HTTP {}", response.status()),
        });
    }

    let mut file = tokio::fs::File::create(output_path).await?;
    let mut bytes_written = 0u64;

    while let Some(piece) = response.chunk().await? {
        file.write_all(&piece).await?;
        let n = piece.len() as u64;
        bytes_written += n;
        if let Some(pb) = progress {
            pb.inc(n);
        }
    }
    file.flush().await?;

    if expected_size > 0 && bytes_written != expected_size {
        return Err(Error::Download {
            accession: String::new(),
            message: format!("size mismatch: expected {expected_size} bytes, got {bytes_written}"),
        });
    }

    Ok(())
}

/// Compute the MD5 hex digest of a file.
///
/// Uses a single mmap pass on a blocking worker. MD5 is inherently
/// sequential, so we can't hash parallel chunks as they arrive — but we
/// can avoid the thousands of `tokio::fs` async reads that the previous
/// 64 KiB-buffer loop required. The downloaded bytes are still in the OS
/// page cache immediately after writing, so the mmap pass is effectively
/// a single CPU-bound MD5 over in-memory data.
pub(crate) async fn compute_md5(path: &Path) -> Result<String> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || -> Result<String> {
        let file = std::fs::File::open(&path).map_err(Error::Io)?;
        let mut hasher = Md5::new();
        // mmap::map fails on empty files; hash empty input directly.
        if file.metadata().map_err(Error::Io)?.len() > 0 {
            // SAFETY: the temp SRA file is owned by this process; nothing
            // else writes to it while we're hashing. UB on mutation
            // (concurrent truncate) is acceptable — we already treat such a
            // case as a fatal I/O error.
            let mmap = unsafe { memmap2::Mmap::map(&file).map_err(Error::Io)? };
            hasher.update(&mmap[..]);
        }
        let digest = hasher.finalize();
        Ok(digest.iter().map(|b| format!("{b:02x}")).collect())
    })
    .await
    .map_err(|e| Error::Download {
        accession: String::new(),
        message: format!("md5 task panicked: {e}"),
    })?
}

/// [`compute_md5`] with a spinner so a long verification pass is not silent.
async fn compute_md5_with_spinner(path: &Path, show: bool) -> Result<String> {
    let sp = (show && !crate::util::is_quiet()).then(|| {
        let sp = indicatif::ProgressBar::new_spinner();
        sp.set_message("verifying checksum");
        sp.enable_steady_tick(std::time::Duration::from_millis(120));
        sp
    });
    let out = compute_md5(path).await;
    if let Some(sp) = sp {
        sp.finish_and_clear();
    }
    out
}

/// Incrementally MD5 a chunked download as chunks complete.
///
/// MD5 is sequential, but chunks mostly finish in order, so the hasher
/// consumes each contiguous run of completed chunks as it appears (chunks
/// restored from a resume sidecar in `seed` count as completed). Receives
/// completed chunk indices on `rx`; returns the digest once every chunk has
/// been consumed, or `None` when the stream ended early (a failed download),
/// in which case the caller hashes the finished file instead.
async fn prefix_md5_task(
    mut rx: tokio::sync::mpsc::UnboundedReceiver<usize>,
    seed: HashSet<usize>,
    path: PathBuf,
    chunk_size: u64,
    file_size: u64,
    total_chunks: usize,
) -> Option<String> {
    let mut done = seed;
    let mut next = 0usize;
    let mut hasher = Some(Md5::new());
    let mut map: Option<std::sync::Arc<memmap2::Mmap>> = None;

    loop {
        let mut run = 0usize;
        while next + run < total_chunks && done.contains(&(next + run)) {
            run += 1;
        }
        if run > 0 {
            let h = hasher.take()?;
            let first = next;
            let m = map.clone();
            let p = path.clone();
            let (h, m) = tokio::task::spawn_blocking(move || {
                let m = match m {
                    Some(m) => m,
                    None => {
                        let f = std::fs::File::open(&p).ok()?;
                        // SAFETY: only completed chunks are read, and each
                        // is fully written before its index is sent. Other
                        // chunks are written through the same file but never
                        // overlap the ranges read here.
                        std::sync::Arc::new(unsafe { memmap2::Mmap::map(&f).ok()? })
                    }
                };
                let mut h = h;
                for i in first..first + run {
                    let start = i as u64 * chunk_size;
                    let end = (start + chunk_size).min(file_size);
                    h.update(m.get(start as usize..end as usize)?);
                }
                Some((h, m))
            })
            .await
            .ok()??;
            hasher = Some(h);
            map = Some(m);
            next += run;
        }
        if next >= total_chunks {
            break;
        }
        done.insert(rx.recv().await?);
        while let Ok(i) = rx.try_recv() {
            done.insert(i);
        }
    }
    let digest = hasher?.finalize();
    Some(digest.iter().map(|b| format!("{b:02x}")).collect())
}

/// Read the first `prefix.len()` bytes of `path` and compare to `prefix`.
///
/// Returns `false` when the file is shorter than `prefix` or the bytes
/// differ. Used to cheaply reject a size-matching cached file whose content
/// is clearly wrong (e.g. a truncated SRA written before the KAR header).
async fn prefix_matches(path: &Path, prefix: &[u8]) -> Result<bool> {
    use tokio::io::AsyncReadExt;
    let mut file = tokio::fs::File::open(path).await.map_err(Error::Io)?;
    let mut buf = vec![0u8; prefix.len()];
    match file.read_exact(&mut buf).await {
        Ok(_) => Ok(buf == prefix),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(false),
        Err(e) => Err(Error::Io(e)),
    }
}

/// The result for a file at `path` that is already complete, or `None` when
/// it is missing, partial or does not match.
///
/// A progress sidecar marks the file as partial whatever its size: the
/// parallel downloader preallocates the full length before writing.
async fn verify_existing(
    path: &Path,
    expected_size: u64,
    md5: ExpectedMd5<'_>,
    config: &DownloadConfig,
) -> Result<Option<DownloadResult>> {
    if expected_size == 0 || progress_path(path).exists() {
        return Ok(None);
    }
    match tokio::fs::metadata(path).await {
        Ok(meta) if meta.len() == expected_size => {}
        _ => return Ok(None),
    }
    let computed = if let Some(expected) = md5.get().await? {
        let computed = compute_md5(path).await?;
        if computed != expected {
            tracing::warn!("file exists at expected size but MD5 mismatch — re-downloading");
            return Ok(None);
        }
        Some(computed)
    } else if let Some(prefix) = config.expected_prefix.as_deref() {
        // No MD5 to cross-check — fall back to a cheap prefix probe. Catches
        // the common case of a truncated/garbage `.sracha-tmp-*.sra` left
        // behind by a crashed prior run.
        if !prefix_matches(path, prefix).await? {
            tracing::warn!(
                "file exists at expected size but header prefix mismatch — re-downloading: {}",
                path.display(),
            );
            return Ok(None);
        }
        None
    } else {
        None
    };
    tracing::info!("file already complete, skipping: {}", path.display());
    Ok(Some(DownloadResult {
        path: path.to_path_buf(),
        size: expected_size,
        md5: computed,
        bytes_transferred: 0,
    }))
}

// ---------------------------------------------------------------------------
// Staged downloads: `<name>.partial`, renamed once complete and verified
// ---------------------------------------------------------------------------

const PARTIAL_SUFFIX: &str = ".partial";

/// Where [`download_file_staged`] keeps the unfinished bytes of `output_path`.
pub fn partial_path(output_path: &Path) -> PathBuf {
    let mut name = output_path.as_os_str().to_owned();
    name.push(PARTIAL_SUFFIX);
    PathBuf::from(name)
}

/// [`download_file_with_retries`] for a user-facing output: `output_path`
/// only ever appears complete.
///
/// Bytes go to [`partial_path`], which is renamed onto `output_path` after the
/// size and MD5 checks. The partial file and its progress sidecar stay behind
/// on interruption or failure, and the next run resumes them. An incomplete
/// file found under `output_path` itself (sracha 0.13 and earlier wrote
/// there directly) is moved to the partial name first. With `force`, a
/// complete `output_path` survives until its replacement is ready.
///
/// On Unix, an advisory lock on the partial file makes a second process wait
/// for the first instead of writing the same file.
pub async fn download_file_staged(
    urls: &[String],
    expected_size: u64,
    expected_md5: Option<&str>,
    output_path: &Path,
    config: &DownloadConfig,
    policy: &TransferRetryPolicy,
) -> Result<DownloadResult> {
    let md5 = ExpectedMd5::Known(expected_md5);
    download_file_staged_expecting(urls, expected_size, md5, output_path, config, policy).await
}

/// [`download_file_staged`] for a digest that may still be pending.
pub(crate) async fn download_file_staged_expecting(
    urls: &[String],
    expected_size: u64,
    md5: ExpectedMd5<'_>,
    output_path: &Path,
    config: &DownloadConfig,
    policy: &TransferRetryPolicy,
) -> Result<DownloadResult> {
    if !config.force {
        if !config.resume && output_path.exists() {
            return Err(already_exists(output_path));
        }
        if let Some(done) = verify_existing(output_path, expected_size, md5, config).await? {
            return Ok(done);
        }
    }
    if let Some(parent) = output_path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let partial = partial_path(output_path);
    adopt_unfinished(output_path, &partial, config.force)?;

    let lock = lock_partial(&partial).await?;
    // Another process may have finished the file while we waited for it.
    if !config.force
        && let Some(done) = verify_existing(output_path, expected_size, md5, config).await?
    {
        remove_if_empty(&partial);
        return Ok(done);
    }
    if config.force || !config.resume {
        std::fs::File::create(&partial)?;
    }
    if std::fs::metadata(&partial).map_or(true, |m| m.len() == 0) {
        delete_progress(&progress_path(&partial));
    }

    let mut inner = config.clone();
    // Without resume, `download_file` refuses an existing file, and the
    // partial (just emptied) exists.
    inner.force |= !config.resume;
    let result = retry_download(urls, expected_size, md5, &partial, &inner, policy).await;
    let result = result.and_then(|done| {
        std::fs::rename(&partial, output_path)?;
        Ok(done)
    });

    match result {
        Ok(mut done) => {
            delete_progress(&progress_path(&partial));
            delete_progress(&progress_path(output_path));
            done.path = output_path.to_path_buf();
            Ok(done)
        }
        Err(e) => {
            // Where locking is unavailable, another process can rename the
            // partial file away while this one is still working on it.
            if lock.is_none()
                && !partial.exists()
                && let Some(done) = verify_existing(output_path, expected_size, md5, config).await?
            {
                return Ok(done);
            }
            remove_if_empty(&partial);
            Err(e)
        }
    }
}

fn already_exists(path: &Path) -> Error {
    Error::Download {
        accession: String::new(),
        message: format!(
            "output file already exists: {} (use --force to overwrite)",
            path.display()
        ),
    }
}

/// Move an incomplete file found under the final name, with its sidecar, to
/// the partial name so that it can be resumed. The caller has established that
/// `output` is not complete (or that `force` is set).
fn adopt_unfinished(output: &Path, partial: &Path, force: bool) -> Result<()> {
    if !output.is_file() {
        return Ok(());
    }
    let old_sidecar = progress_path(output);
    if force {
        // Only a sidecar proves the file incomplete; anything else stays
        // until the replacement is ready.
        if old_sidecar.exists() {
            std::fs::remove_file(output)?;
            delete_progress(&old_sidecar);
        }
        return Ok(());
    }
    // Sidecar first, by copy: a kill between these steps must not leave a
    // full-size partial file under either name without one.
    if old_sidecar.exists() {
        std::fs::copy(&old_sidecar, progress_path(partial))?;
    } else {
        delete_progress(&progress_path(partial));
    }
    match std::fs::rename(output, partial) {
        Ok(()) => tracing::info!(
            "moved unfinished {} to {} to resume it",
            output.display(),
            partial.display(),
        ),
        // Another process got there first.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    delete_progress(&old_sidecar);
    Ok(())
}

/// Remove a partial file that holds nothing worth resuming.
fn remove_if_empty(partial: &Path) {
    if std::fs::metadata(partial).is_ok_and(|m| m.len() == 0) {
        delete_progress(&progress_path(partial));
        let _ = std::fs::remove_file(partial);
    }
}

/// Take an exclusive advisory lock on the partial file, creating it if needed
/// and waiting for any other process that holds it. The OS drops the lock if
/// its holder dies. `None` when the filesystem cannot lock.
#[cfg(unix)]
async fn lock_partial(partial: &Path) -> Result<Option<std::fs::File>> {
    use std::os::unix::fs::MetadataExt;

    let mut announced = false;
    loop {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(partial)?;
        match file.try_lock() {
            Ok(()) => {
                // The previous holder may have renamed or removed the file
                // between our open and our lock.
                let inode = file.metadata()?.ino();
                if std::fs::metadata(partial).is_ok_and(|m| m.ino() == inode) {
                    return Ok(Some(file));
                }
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                if !announced {
                    crate::status!(
                        "waiting for another process to finish {}",
                        partial.display(),
                    );
                    announced = true;
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
            Err(std::fs::TryLockError::Error(e)) => {
                tracing::debug!("cannot lock {}: {e}", partial.display());
                return Ok(None);
            }
        }
    }
}

/// Windows locks are mandatory and would block the writers, so there is none.
#[cfg(not(unix))]
async fn lock_partial(_partial: &Path) -> Result<Option<std::fs::File>> {
    Ok(None)
}

// ---------------------------------------------------------------------------
// Download resume: progress sidecar
// ---------------------------------------------------------------------------

/// Tracks which chunks have been downloaded for resume support.
///
/// Persisted as a JSON sidecar file next to the download target.
#[derive(Serialize, Deserialize)]
struct DownloadProgress {
    /// URL used for the download (detect URL changes).
    url: String,
    /// Expected total file size.
    expected_size: u64,
    /// Chunk size used for planning.
    chunk_size: u64,
    /// Total number of planned chunks.
    total_chunks: usize,
    /// Indices of chunks that completed successfully.
    completed_chunks: HashSet<usize>,
    /// Expected MD5 digest of the completed file, when known. Refusing to
    /// resume when this changes prevents concatenating bytes from two
    /// different server-side objects (re-uploaded SRA, etc.).
    #[serde(default)]
    expected_md5: Option<String>,
}

/// Compute the path of the progress sidecar file.
pub(crate) fn progress_path(output_path: &Path) -> PathBuf {
    let filename = output_path
        .file_name()
        .map(|f| f.to_string_lossy().to_string())
        .unwrap_or_default();
    output_path.with_file_name(format!(".{filename}.sracha-progress"))
}

/// Load an existing progress sidecar, if present and parseable.
fn load_progress(path: &Path) -> Option<DownloadProgress> {
    let data = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&data).ok()
}

/// Save progress to the sidecar file on the tokio runtime.
async fn save_progress(path: &Path, progress: &DownloadProgress) -> std::io::Result<()> {
    let data = serde_json::to_string(progress)?;
    tokio::fs::write(path, data).await
}

/// Delete the progress sidecar file.
fn delete_progress(path: &Path) {
    let _ = std::fs::remove_file(path);
}

/// Create a progress bar for the download.
fn make_progress_bar(total_size: u64, output: &Path) -> indicatif::ProgressBar {
    // Temp files are `.sracha-tmp-<ACC>.sra`; recover `<ACC>` for the label.
    let name = output
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let acc = name
        .strip_prefix(".sracha-tmp-")
        .unwrap_or(&name)
        .trim_end_matches(PARTIAL_SUFFIX)
        .trim_end_matches(".sra");
    crate::pipeline::make_styled_pb(
        total_size,
        "  {prefix:<30} {elapsed_precise} [{bar:40.cyan}] {bytes}/{total_bytes}  {bytes_per_sec}  eta {eta}",
        &format!("{}download {acc}", crate::pipeline::order_tag(acc)),
    )
}

/// Download a file from one or more mirror URLs using parallel HTTP Range requests.
///
/// The downloader probes the first URL for Range support, plans byte-range chunks,
/// and downloads them in parallel with a semaphore limiting concurrency. Falls back
/// to a single-stream download when the server does not support Range requests.
///
/// ## Resume behavior
///
/// When `config.resume` is `true` (the default):
///
/// - If the output file already exists at the expected size with a matching MD5
///   (when available), the download is skipped entirely.
/// - If a `.sracha-progress` sidecar file exists from a previous interrupted
///   parallel download, only the remaining chunks are re-downloaded.
/// - For single-stream downloads (< 32 MiB), the existing file size is used
///   to resume via an HTTP Range request.
/// - On failure, partial files and progress sidecars are preserved for the
///   next attempt.
pub async fn download_file(
    urls: &[String],
    expected_size: u64,
    expected_md5: Option<&str>,
    output_path: &Path,
    config: &DownloadConfig,
) -> Result<DownloadResult> {
    let md5 = ExpectedMd5::Known(expected_md5);
    download_file_expecting(urls, expected_size, md5, output_path, config).await
}

/// [`download_file`] for a digest that may still be pending. A pending one is
/// awaited only where it is compared, so a fresh download runs beside it.
pub(crate) async fn download_file_expecting(
    urls: &[String],
    expected_size: u64,
    md5: ExpectedMd5<'_>,
    output_path: &Path,
    config: &DownloadConfig,
) -> Result<DownloadResult> {
    if urls.is_empty() {
        return Err(Error::Download {
            accession: String::new(),
            message: "no download URLs provided".into(),
        });
    }

    // Ensure parent directory exists.
    if let Some(parent) = output_path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    // ------------------------------------------------------------------
    // Resume / existing file checks.
    // ------------------------------------------------------------------
    if output_path.exists() && !config.force {
        if config.resume {
            if let Some(done) = verify_existing(output_path, expected_size, md5, config).await? {
                return Ok(done);
            }
            // Else: partial file or wrong size — fall through to resume logic below.
        } else {
            return Err(already_exists(output_path));
        }
    }

    if config.validate
        && let ExpectedMd5::Pending(lookup) = md5
    {
        lookup.start();
    }

    // Prefer a caller-supplied client so multi-accession runs reuse TLS
    // sessions and connection pools. Fall back to a fresh client only when
    // no shared one was provided (e.g. tests, ad-hoc callers).
    let client = match &config.client {
        Some(c) => c.clone(),
        None => crate::http::default_client(),
    };

    // Probe the first URL. When the caller already knows the file size
    // (always true via SDL's RunInfo), skip the HEAD and assume Range
    // support — `try_download_chunk` verifies per-chunk by requiring a
    // 206 response, and a 200 surfaces as a retryable error. NCBI's S3
    // and HTTPS mirrors reliably honor Range, so on the normal path this
    // saves one RTT per accession (material for multi-accession batches).
    let url = &urls[0];
    let probe = if expected_size > 0 {
        tracing::debug!("skipping HEAD; using caller-supplied size {expected_size}");
        ProbeResult {
            supports_range: true,
            content_length: Some(expected_size),
        }
    } else {
        tracing::debug!("probing URL: {url}");
        let p = probe_url(&client, url).await?;
        tracing::debug!(
            "probe result: range={}, content_length={:?}",
            p.supports_range,
            p.content_length,
        );
        p
    };

    let file_size = probe.content_length.unwrap_or(expected_size);
    if file_size == 0 {
        return Err(Error::Download {
            accession: String::new(),
            message: "cannot determine file size from server or caller".into(),
        });
    }

    let use_parallel = probe.supports_range && file_size >= SMALL_FILE;

    // Scale up connections for medium+ files (see MEDIUM_FILE_CONNECTIONS).
    // Callers that target a connection-sensitive host (ENA) disable this and
    // pass their own, gentler `connections` value.
    let connections = if config.auto_scale_connections && file_size >= MEDIUM_FILE {
        config.connections.max(MEDIUM_FILE_CONNECTIONS)
    } else {
        config.connections
    };

    let bytes_transferred: u64;
    // MD5 accumulated while the chunked download ran (see `prefix_md5_task`);
    // `None` falls back to a full pass over the finished file.
    let mut prefix_md5: Option<String> = None;

    if use_parallel {
        // --- Parallel chunked download (with resume support) ---
        let chunk_size = effective_chunk_size(file_size, config);
        let all_chunks = plan_chunks(file_size, chunk_size);
        let total_chunks = all_chunks.len();

        // Check for existing progress sidecar. `--force` means "start
        // fresh", so ignore any stale sidecar even when resume is on;
        // otherwise a prior run's completed-chunks record would
        // short-circuit the download and skew the progress bar total.
        let prog_path = progress_path(output_path);
        let prev_progress = if config.resume && !config.force {
            load_progress(&prog_path)
        } else {
            None
        };
        if config.force {
            delete_progress(&prog_path);
        }

        // Track whether we have a prior-MD5 mismatch so we also wipe the
        // partial file, not just the sidecar.
        let mut force_wipe_partial = false;
        let (chunks_to_download, mut progress): (Vec<(usize, ChunkRange)>, DownloadProgress) =
            if let Some(prev) = prev_progress {
                let current = match prev.expected_md5 {
                    Some(_) => md5.get().await?,
                    None => None,
                };
                let md5_changed = match (prev.expected_md5.as_deref(), current.as_deref()) {
                    (Some(a), Some(b)) => a != b,
                    _ => false,
                };
                if md5_changed {
                    tracing::warn!(
                        "progress sidecar MD5 {} != remote MD5 {} — restarting download",
                        prev.expected_md5.as_deref().unwrap_or("<none>"),
                        current.as_deref().unwrap_or("<none>"),
                    );
                    force_wipe_partial = true;
                }

                // expected_size + chunk_size matching implies total_chunks
                // matches — no need to check it separately.
                if !md5_changed
                    && prev.expected_size == file_size
                    && prev.chunk_size == chunk_size
                    && prev.url == *url
                {
                    // Valid progress file — resume from where we left off.
                    let remaining: Vec<(usize, ChunkRange)> = all_chunks
                        .into_iter()
                        .enumerate()
                        .filter(|(i, _)| !prev.completed_chunks.contains(i))
                        .collect();
                    tracing::info!(
                        "resuming download: {}/{} chunks remaining",
                        remaining.len(),
                        total_chunks,
                    );
                    (remaining, prev)
                } else {
                    tracing::debug!(
                        "progress sidecar parameters changed — starting fresh download",
                    );
                    let indexed: Vec<(usize, ChunkRange)> =
                        all_chunks.into_iter().enumerate().collect();
                    let progress = DownloadProgress {
                        url: url.clone(),
                        expected_size: file_size,
                        chunk_size,
                        total_chunks,
                        completed_chunks: HashSet::new(),
                        expected_md5: md5.peek(),
                    };
                    (indexed, progress)
                }
            } else {
                let indexed: Vec<(usize, ChunkRange)> =
                    all_chunks.into_iter().enumerate().collect();
                let progress = DownloadProgress {
                    url: url.clone(),
                    expected_size: file_size,
                    chunk_size,
                    total_chunks,
                    completed_chunks: HashSet::new(),
                    expected_md5: md5.peek(),
                };
                (indexed, progress)
            };

        if force_wipe_partial {
            let _ = tokio::fs::remove_file(output_path).await;
            delete_progress(&prog_path);
        }

        if chunks_to_download.is_empty() {
            tracing::info!("all chunks already downloaded — verifying");
            bytes_transferred = 0;
        } else {
            let already_done = progress.completed_chunks.len();
            tracing::debug!(
                "downloading {} of {} chunks ({} each) with {} connections",
                chunks_to_download.len(),
                total_chunks,
                crate::util::format_size(chunk_size),
                connections,
            );

            // Calculate bytes remaining for progress bar.
            let bytes_remaining: u64 = chunks_to_download.iter().map(|(_, c)| c.len()).sum();
            bytes_transferred = bytes_remaining;

            let pb: Option<std::sync::Arc<indicatif::ProgressBar>> = if config.progress {
                let pb = std::sync::Arc::new(make_progress_bar(bytes_remaining, output_path));
                if already_done > 0 {
                    // Show that we're resuming.
                    pb.set_message(format!("resuming ({already_done}/{total_chunks} cached)"));
                }
                Some(pb)
            } else {
                None
            };

            // The sidecar goes down before the file reaches its full size, so
            // that a full-size file with no sidecar is never a partial one,
            // even if the process is killed before the first periodic save.
            save_progress(&prog_path, &progress).await?;

            // Ensure the output file exists at exactly `file_size`. Fresh
            // downloads get a sparse zero-filled file; resumes verify the
            // partial file and extend/truncate if it drifted (user copied
            // something in, previous run died mid-preallocate, etc.).
            {
                let f = tokio::fs::OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(output_path)
                    .await?;
                if f.metadata().await?.len() != file_size {
                    f.set_len(file_size).await?;
                }
            }

            // Open one shared sync file handle for pwrite across all chunks.
            // Pays one `open` + one `spawn_blocking` for the whole download
            // instead of one per chunk — N opens saved where N = chunk count.
            let shared_file = {
                let path = output_path.to_path_buf();
                tokio::task::spawn_blocking(move || {
                    std::fs::OpenOptions::new().write(true).open(&path)
                })
                .await
                .map_err(|e| Error::Download {
                    accession: String::new(),
                    message: format!("file open task panicked: {e}"),
                })?
                .map_err(Error::Io)?
            };
            let shared_file = std::sync::Arc::new(shared_file);

            let semaphore = std::sync::Arc::new(Semaphore::new(connections));
            let client = std::sync::Arc::new(client);
            let url = std::sync::Arc::new(url.clone());

            // Channel for completed chunk indices (for progress sidecar updates).
            let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel::<usize>();

            // Hash the contiguous completed prefix while later chunks are
            // still downloading, so verification costs only the tail.
            let hash_prefix = config.validate && !matches!(md5, ExpectedMd5::Known(None));
            let (md5_tx, md5_task) = if hash_prefix {
                let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<usize>();
                let task = tokio::spawn(prefix_md5_task(
                    rx,
                    progress.completed_chunks.clone(),
                    output_path.to_path_buf(),
                    chunk_size,
                    file_size,
                    total_chunks,
                ));
                (Some(tx), Some(task))
            } else {
                (None, None)
            };

            let mut handles = Vec::with_capacity(chunks_to_download.len());

            for (chunk_idx, chunk) in chunks_to_download {
                let sem = semaphore.clone();
                let cli = client.clone();
                let u = url.clone();
                let f = shared_file.clone();
                let pb_clone = pb.clone();
                let tx = done_tx.clone();
                let md5_tx = md5_tx.clone();

                let handle = tokio::spawn(async move {
                    let _permit = sem.acquire().await.map_err(|e| Error::Download {
                        accession: String::new(),
                        message: format!("semaphore acquire failed: {e}"),
                    })?;

                    download_chunk(&cli, &u, chunk, &f, pb_clone.as_deref()).await?;

                    // Notify progress tracker.
                    let _ = tx.send(chunk_idx);
                    if let Some(m) = md5_tx {
                        let _ = m.send(chunk_idx);
                    }
                    Ok::<(), Error>(())
                });

                handles.push(handle);
            }
            // Drop our copy so the channel closes when all tasks finish.
            drop(done_tx);
            drop(md5_tx);

            // Collect completed chunk indices and save progress on a timer.
            // A 2 s interval is plenty for resume granularity on a file that
            // takes minutes to download, and avoids blocking the runtime on
            // per-chunk JSON serialization + sync write.
            let prog_path_clone = prog_path.clone();
            let progress_saver = tokio::spawn(async move {
                let mut flush = tokio::time::interval(std::time::Duration::from_secs(2));
                flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                // Skip the immediate first tick — nothing to save yet.
                flush.tick().await;
                let mut dirty = false;

                loop {
                    tokio::select! {
                        biased;
                        msg = done_rx.recv() => match msg {
                            Some(idx) => {
                                progress.completed_chunks.insert(idx);
                                dirty = true;
                            }
                            None => break,
                        },
                        _ = flush.tick() => {
                            if dirty {
                                let _ = save_progress(&prog_path_clone, &progress).await;
                                dirty = false;
                            }
                        }
                    }
                }
                // Final save on channel close.
                if dirty {
                    let _ = save_progress(&prog_path_clone, &progress).await;
                }
            });

            // Await all download tasks; collect errors.
            let mut first_error: Option<Error> = None;
            for handle in handles {
                match handle.await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        if first_error.is_none() {
                            first_error = Some(e);
                        }
                    }
                    Err(join_err) => {
                        if first_error.is_none() {
                            first_error = Some(Error::Download {
                                accession: String::new(),
                                message: format!("task panicked: {join_err}"),
                            });
                        }
                    }
                }
            }

            // Wait for progress saver to finish.
            let _ = progress_saver.await;
            if let Some(task) = md5_task {
                prefix_md5 = task.await.ok().flatten();
            }

            if let Some(pb) = &pb {
                if already_done > 0 {
                    pb.finish_with_message(format!(
                        "download complete (resumed, {already_done}/{total_chunks} cached)"
                    ));
                } else {
                    pb.finish_with_message("download complete");
                }
            }

            if let Some(e) = first_error {
                // Do NOT clean up partial file — preserve for resume.
                tracing::warn!(
                    "download failed; partial file and progress preserved for resume: {}",
                    output_path.display(),
                );
                return Err(e);
            }
        }

        // Download succeeded — clean up progress sidecar.
        delete_progress(&prog_path);
    } else {
        // --- Single-stream fallback (with resume support) ---
        // `--force` short-circuits resume: otherwise an already-complete
        // file on disk leaves `bytes_remaining = 0`, creating a
        // progress bar with `total = 0` that ticks to the real file
        // size (displays "X MiB/0 B") while the download re-runs.
        let existing_size = if config.resume && !config.force && output_path.exists() {
            tokio::fs::metadata(output_path).await?.len()
        } else {
            0
        };
        // Only a strictly partial file is resumable. A full-size file that
        // reached here failed its MD5/prefix check and is rewritten from
        // scratch, so it must count as a full transfer, not a cache hit.
        let existing_size = if existing_size < file_size {
            existing_size
        } else {
            0
        };

        let bytes_remaining = file_size.saturating_sub(existing_size);
        bytes_transferred = bytes_remaining;

        let pb: Option<std::sync::Arc<indicatif::ProgressBar>> = if config.progress {
            Some(std::sync::Arc::new(make_progress_bar(
                bytes_remaining,
                output_path,
            )))
        } else {
            None
        };

        if existing_size > 0 && existing_size < file_size && probe.supports_range {
            tracing::info!(
                "resuming single-stream download from byte {} ({} remaining)",
                existing_size,
                crate::util::format_size(bytes_remaining),
            );

            let range_header = format!("bytes={existing_size}-");
            let mut response = client
                .get(url)
                .header(reqwest::header::RANGE, &range_header)
                .send()
                .await?;

            let status = response.status();
            if !status.is_success() && status != reqwest::StatusCode::PARTIAL_CONTENT {
                return Err(Error::Download {
                    accession: String::new(),
                    message: format!("Range resume request failed with HTTP {status}"),
                });
            }

            // Defend against a server that silently returns the entire file
            // (status 200) when asked for a byte range: verify Content-Range
            // names exactly the bytes we asked for. If the header is missing
            // and the status isn't 206, refuse to append — otherwise the
            // tail would be concatenated onto the already-downloaded head
            // and the final MD5 check would flag it only at the very end.
            let content_range = response
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .map(String::from);
            let expected_end = file_size.saturating_sub(1);
            let expected_prefix = format!("bytes {existing_size}-{expected_end}/");
            match (status, content_range.as_deref()) {
                (reqwest::StatusCode::PARTIAL_CONTENT, Some(cr)) => {
                    if !cr.starts_with(&expected_prefix) {
                        return Err(Error::Download {
                            accession: String::new(),
                            message: format!(
                                "resume server returned Content-Range {cr:?}, expected prefix {expected_prefix:?}",
                            ),
                        });
                    }
                }
                (reqwest::StatusCode::PARTIAL_CONTENT, None) => {
                    return Err(Error::Download {
                        accession: String::new(),
                        message: "resume response is 206 but missing Content-Range header".into(),
                    });
                }
                _ => {
                    return Err(Error::Download {
                        accession: String::new(),
                        message: format!(
                            "resume server ignored Range header (status {status}); refusing to append full file to partial",
                        ),
                    });
                }
            }

            let mut file = tokio::fs::OpenOptions::new()
                .append(true)
                .open(output_path)
                .await?;

            let mut bytes_written = existing_size;
            while let Some(piece) = response.chunk().await? {
                file.write_all(&piece).await?;
                let n = piece.len() as u64;
                bytes_written += n;
                if let Some(ref pb) = pb {
                    pb.inc(n);
                }
            }
            file.flush().await?;

            if bytes_written != file_size {
                return Err(Error::Download {
                    accession: String::new(),
                    message: format!(
                        "size mismatch: expected {file_size} bytes, got {bytes_written}",
                    ),
                });
            }
        } else {
            tracing::debug!(
                "downloading {} in single stream (range support: {}, size < 32 MiB: {})",
                crate::util::format_size(file_size),
                probe.supports_range,
                file_size < SMALL_FILE,
            );

            download_single_stream(&client, url, output_path, file_size, pb.as_deref()).await?;
        }

        if let Some(pb) = &pb {
            if existing_size > 0 {
                pb.finish_with_message(format!(
                    "download complete (resumed from {})",
                    crate::util::format_size(existing_size),
                ));
            } else {
                pb.finish_with_message("download complete");
            }
        }
    }

    // Verify MD5 if requested.
    let expected = if config.validate {
        md5.get().await?
    } else {
        None
    };
    let md5_hex = if let Some(expected) = expected {
        let computed = match prefix_md5 {
            Some(h) => h,
            None => compute_md5_with_spinner(output_path, config.progress).await?,
        };
        if computed != expected {
            // Clean up the bad file.
            let _ = tokio::fs::remove_file(output_path).await;
            return Err(Error::ChecksumMismatch {
                expected,
                actual: computed,
            });
        }
        Some(computed)
    } else if config.validate {
        // Validate requested but no expected MD5 — compute anyway for the result.
        Some(compute_md5_with_spinner(output_path, config.progress).await?)
    } else {
        None
    };

    let metadata = tokio::fs::metadata(output_path).await?;

    Ok(DownloadResult {
        path: output_path.to_path_buf(),
        size: metadata.len(),
        md5: md5_hex,
        bytes_transferred,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn prefix_md5_for(
        order: &[usize],
        seed: &[usize],
        size: usize,
        chunk: u64,
    ) -> (Option<String>, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.bin");
        let data: Vec<u8> = (0..size).map(|i| (i * 31 % 251) as u8).collect();
        std::fs::write(&path, &data).unwrap();
        let total = plan_chunks(size as u64, chunk).len();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        for &i in order {
            tx.send(i).unwrap();
        }
        drop(tx);
        let got = prefix_md5_task(
            rx,
            seed.iter().copied().collect(),
            path.clone(),
            chunk,
            size as u64,
            total,
        )
        .await;
        (got, compute_md5(&path).await.unwrap())
    }

    #[tokio::test]
    async fn prefix_md5_matches_full_hash_out_of_order() {
        // 100 bytes in 7-byte chunks = 15 chunks (last one short).
        let order = [3, 0, 2, 1, 14, 5, 4, 13, 12, 6, 7, 8, 11, 10, 9];
        let (got, want) = prefix_md5_for(&order, &[], 100, 7).await;
        assert_eq!(got.as_deref(), Some(want.as_str()));
    }

    #[tokio::test]
    async fn prefix_md5_uses_resume_seed() {
        let order = [4, 5, 6, 7];
        let (got, want) = prefix_md5_for(&order, &[0, 1, 2, 3], 32, 4).await;
        assert_eq!(got.as_deref(), Some(want.as_str()));
    }

    #[tokio::test]
    async fn prefix_md5_is_none_when_chunks_missing() {
        let (got, _) = prefix_md5_for(&[0, 1, 3], &[], 32, 4).await;
        assert!(got.is_none());
    }

    #[test]
    fn test_plan_chunks_exact() {
        let chunks = plan_chunks(32, 8);
        assert_eq!(chunks.len(), 4);
        assert_eq!(chunks[0].start, 0);
        assert_eq!(chunks[0].end, 7);
        assert_eq!(chunks[1].start, 8);
        assert_eq!(chunks[1].end, 15);
        assert_eq!(chunks[3].start, 24);
        assert_eq!(chunks[3].end, 31);
    }

    #[test]
    fn test_plan_chunks_remainder() {
        let chunks = plan_chunks(30, 8);
        assert_eq!(chunks.len(), 4);
        assert_eq!(chunks[3].start, 24);
        assert_eq!(chunks[3].end, 29);
        assert_eq!(chunks[3].len(), 6);
    }

    #[test]
    fn test_plan_chunks_single() {
        let chunks = plan_chunks(5, 1024);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].start, 0);
        assert_eq!(chunks[0].end, 4);
    }

    #[test]
    fn test_effective_chunk_size_adaptive() {
        let config = DownloadConfig::default();
        // < 256 MiB => 8 MiB chunks
        assert_eq!(
            effective_chunk_size(100 * 1024 * 1024, &config),
            8 * 1024 * 1024
        );
        // < 2 GiB => 16 MiB chunks
        assert_eq!(
            effective_chunk_size(512 * 1024 * 1024, &config),
            16 * 1024 * 1024
        );
        // >= 2 GiB => 64 MiB chunks
        assert_eq!(
            effective_chunk_size(3 * 1024 * 1024 * 1024, &config),
            64 * 1024 * 1024
        );
    }

    #[test]
    fn test_effective_chunk_size_explicit() {
        let config = DownloadConfig {
            chunk_size: 4 * 1024 * 1024,
            ..Default::default()
        };
        assert_eq!(
            effective_chunk_size(1024 * 1024 * 1024, &config),
            4 * 1024 * 1024
        );
    }

    #[test]
    fn test_default_config() {
        let config = DownloadConfig::default();
        assert_eq!(config.connections, 8);
        assert_eq!(config.chunk_size, 0);
        assert!(!config.force);
        assert!(config.validate);
        assert!(config.progress);
        assert!(config.resume);
        assert!(config.auto_scale_connections);
    }

    #[test]
    fn test_backoff_base_ms_exponential() {
        // Doubles from BACKOFF_BASE_MS each attempt.
        assert_eq!(backoff_base_ms(1), 500);
        assert_eq!(backoff_base_ms(2), 1000);
        assert_eq!(backoff_base_ms(3), 2000);
        assert_eq!(backoff_base_ms(4), 4000);
        assert_eq!(backoff_base_ms(5), 8000);
    }

    #[test]
    fn test_chunk_ticks_rolled_back_when_attempt_fails() {
        // A failed attempt must leave the bar where it started: the retry
        // re-fetches the chunk from byte zero and credits it again, so
        // keeping the first attempt's bytes would double-count them.
        let pb = indicatif::ProgressBar::hidden();
        pb.set_length(1000);
        pb.set_position(100); // an earlier, completed chunk

        {
            let mut ticks = ChunkTicks::new(Some(&pb));
            ticks.credit(250);
            ticks.credit(150);
            assert_eq!(pb.position(), 500, "credits show while the attempt runs");
            // Dropped without commit — the attempt failed.
        }

        assert_eq!(
            pb.position(),
            100,
            "a failed attempt must not leave bytes on the bar"
        );
    }

    #[test]
    fn test_chunk_ticks_kept_when_attempt_commits() {
        let pb = indicatif::ProgressBar::hidden();
        pb.set_length(1000);

        {
            let mut ticks = ChunkTicks::new(Some(&pb));
            ticks.credit(400);
            ticks.commit();
        }

        assert_eq!(pb.position(), 400, "a completed chunk keeps its bytes");
    }

    #[test]
    fn test_chunk_ticks_without_progress_bar_is_inert() {
        // `--no-progress` passes None; crediting and rolling back must be
        // no-ops rather than panicking.
        let mut ticks = ChunkTicks::new(None);
        ticks.credit(1024);
        drop(ticks);
    }

    #[test]
    fn test_transfer_retry_policy_defaults() {
        let p = TransferRetryPolicy::default();
        assert_eq!(p.attempts, 4);
        assert_eq!(p.base_delay, std::time::Duration::from_secs(30));
        assert_eq!(p.cap_delay, std::time::Duration::from_secs(300));
        assert_eq!(TransferRetryPolicy::none().attempts, 1);
    }

    #[test]
    fn test_transfer_retry_delay_exponential_and_capped() {
        let p = TransferRetryPolicy::default();
        assert_eq!(p.base_delay_for(1), std::time::Duration::from_secs(30));
        assert_eq!(p.base_delay_for(2), std::time::Duration::from_secs(60));
        assert_eq!(p.base_delay_for(3), std::time::Duration::from_secs(120));
        assert_eq!(p.base_delay_for(4), std::time::Duration::from_secs(240));
        // Capped from here on, with no overflow from the shift.
        assert_eq!(p.base_delay_for(5), std::time::Duration::from_secs(300));
        assert_eq!(p.base_delay_for(64), std::time::Duration::from_secs(300));
        assert_eq!(
            p.base_delay_for(u32::MAX),
            std::time::Duration::from_secs(300)
        );
    }

    #[test]
    fn test_only_transport_errors_are_resumable() {
        assert!(is_resumable_transfer_error(&Error::Download {
            accession: String::new(),
            message: "connection reset".into(),
        }));

        // A cancellation is the user's call, a checksum mismatch already
        // deleted the output, and I/O errors (e.g. a full disk) don't heal
        // by waiting — none should burn a retry.
        assert!(!is_resumable_transfer_error(&Error::Cancelled {
            output_files: vec![],
        }));
        assert!(!is_resumable_transfer_error(&Error::ChecksumMismatch {
            expected: "a".into(),
            actual: "b".into(),
        }));
        assert!(!is_resumable_transfer_error(&Error::Io(
            std::io::Error::other("no space left on device"),
        )));
    }

    #[test]
    fn test_backoff_base_ms_capped() {
        // Never exceeds BACKOFF_CAP_MS, even far past MAX_RETRIES.
        assert_eq!(backoff_base_ms(6), 15_000);
        assert_eq!(backoff_base_ms(20), 15_000);
        assert_eq!(backoff_base_ms(60), 15_000); // no overflow from the shift
    }

    #[test]
    fn test_chunk_len() {
        let chunk = ChunkRange { start: 0, end: 99 };
        assert_eq!(chunk.len(), 100);

        let chunk = ChunkRange {
            start: 100,
            end: 199,
        };
        assert_eq!(chunk.len(), 100);
    }

    #[test]
    fn test_progress_path() {
        let path = std::path::Path::new("/tmp/SRR000001.sra");
        let prog = progress_path(path);
        assert_eq!(
            prog,
            std::path::PathBuf::from("/tmp/.SRR000001.sra.sracha-progress")
        );
    }

    #[tokio::test]
    async fn prefix_matches_accepts_exact_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("ok.sra");
        std::fs::write(&p, b"NCBI.sra<body>").unwrap();
        assert!(prefix_matches(&p, b"NCBI.sra").await.unwrap());
    }

    #[tokio::test]
    async fn prefix_matches_rejects_wrong_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("bad.sra");
        std::fs::write(&p, b"GARBAGE_<body>").unwrap();
        assert!(!prefix_matches(&p, b"NCBI.sra").await.unwrap());
    }

    #[tokio::test]
    async fn prefix_matches_rejects_too_short_file() {
        // Truncated temp file: shorter than the probe length.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("short.sra");
        std::fs::write(&p, b"NCB").unwrap();
        assert!(!prefix_matches(&p, b"NCBI.sra").await.unwrap());
    }

    #[test]
    fn test_progress_serde_roundtrip() {
        let mut completed = HashSet::new();
        completed.insert(0);
        completed.insert(2);
        completed.insert(5);

        let progress = DownloadProgress {
            url: "https://example.com/file".into(),
            expected_size: 1024 * 1024,
            chunk_size: 8192,
            total_chunks: 128,
            completed_chunks: completed,
            expected_md5: Some("d41d8cd98f00b204e9800998ecf8427e".into()),
        };

        let json = serde_json::to_string(&progress).unwrap();
        let restored: DownloadProgress = serde_json::from_str(&json).unwrap();

        assert_eq!(restored.url, progress.url);
        assert_eq!(restored.expected_size, progress.expected_size);
        assert_eq!(restored.chunk_size, progress.chunk_size);
        assert_eq!(restored.total_chunks, progress.total_chunks);
        assert_eq!(restored.completed_chunks, progress.completed_chunks);
    }

    #[tokio::test]
    async fn test_progress_save_load() {
        let tmp = tempfile::tempdir().unwrap();
        let prog_file = tmp.path().join(".test.sracha-progress");

        let mut completed = HashSet::new();
        completed.insert(1);
        completed.insert(3);

        let progress = DownloadProgress {
            url: "https://example.com/f".into(),
            expected_size: 999,
            chunk_size: 100,
            total_chunks: 10,
            completed_chunks: completed,
            expected_md5: None,
        };

        save_progress(&prog_file, &progress).await.unwrap();
        let loaded = load_progress(&prog_file).unwrap();
        assert_eq!(loaded.total_chunks, 10);
        assert!(loaded.completed_chunks.contains(&1));
        assert!(loaded.completed_chunks.contains(&3));
        assert!(!loaded.completed_chunks.contains(&0));

        delete_progress(&prog_file);
        assert!(load_progress(&prog_file).is_none());
    }
}
