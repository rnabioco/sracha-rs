//! Downloads the user keeps (`sracha fetch`, ENA FASTQ): nothing incomplete
//! may appear under the final name, and unfinished bytes must still resume.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sracha_core::download::{
    DownloadConfig, DownloadResult, TransferRetryPolicy, download_file, download_file_staged,
    partial_path,
};
use sracha_core::ena::{EnaFastqFile, EnaResolved};
use sracha_core::fastq::OutputSlot;
use sracha_core::pipeline::{PipelineConfig, download_ena_fastq};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// Above the parallel-download threshold: five 8 MiB chunks.
const CHUNK: u64 = 8 * 1024 * 1024;
const BIG: usize = 5 * CHUNK as usize;
const BAD: u64 = 2 * CHUNK;

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 31 + 7) as u8).collect()
}

fn md5_hex(bytes: &[u8]) -> String {
    use md5::{Digest, Md5};
    Md5::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn sidecar(path: &Path) -> PathBuf {
    let name = path.file_name().unwrap().to_str().unwrap();
    path.with_file_name(format!(".{name}.sracha-progress"))
}

/// Serves `Range` requests. The chunk starting at `fail` gets a 503, the one
/// starting at `stall` is delayed for a minute (`u64::MAX` = neither).
#[derive(Clone)]
struct Ranged {
    body: Arc<Vec<u8>>,
    fail: Arc<AtomicU64>,
    stall: Arc<AtomicU64>,
    starts: Arc<Mutex<Vec<u64>>>,
}

impl Ranged {
    async fn serve(body: &[u8]) -> (MockServer, Ranged, String) {
        let ranged = Ranged {
            body: Arc::new(body.to_vec()),
            fail: Arc::new(AtomicU64::new(u64::MAX)),
            stall: Arc::new(AtomicU64::new(u64::MAX)),
            starts: Arc::default(),
        };
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ranged.clone())
            .mount(&server)
            .await;
        let url = format!("{}/f", server.uri());
        (server, ranged, url)
    }

    fn requested(&self) -> Vec<u64> {
        std::mem::take(&mut self.starts.lock().unwrap())
    }
}

impl Respond for Ranged {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let last = self.body.len() as u64 - 1;
        let range = request
            .headers
            .get("range")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("bytes="))
            .and_then(|v| v.split_once('-'));
        let Some((start, end)) = range else {
            return ResponseTemplate::new(200).set_body_bytes(self.body.to_vec());
        };
        let start: u64 = start.parse().unwrap();
        let end = end.parse().unwrap_or(last).min(last);
        self.starts.lock().unwrap().push(start);
        if self.fail.load(Ordering::SeqCst) == start {
            return ResponseTemplate::new(503);
        }
        let response = ResponseTemplate::new(206)
            .append_header("Content-Range", format!("bytes {start}-{end}/{}", last + 1))
            .set_body_bytes(self.body[start as usize..=end as usize].to_vec());
        if self.stall.load(Ordering::SeqCst) == start {
            response.set_delay(Duration::from_secs(60))
        } else {
            response
        }
    }
}

fn config() -> DownloadConfig {
    DownloadConfig {
        connections: 4,
        chunk_size: CHUNK,
        progress: false,
        auto_scale_connections: false,
        ..Default::default()
    }
}

async fn staged(
    url: &str,
    body: &[u8],
    md5: bool,
    out: &Path,
    cfg: &DownloadConfig,
) -> sracha_core::error::Result<DownloadResult> {
    let md5 = md5.then(|| md5_hex(body));
    download_file_staged(
        &[url.to_string()],
        body.len() as u64,
        md5.as_deref(),
        out,
        cfg,
        &TransferRetryPolicy::none(),
    )
    .await
}

#[tokio::test]
async fn interrupted_transfer_leaves_nothing_under_the_final_name() {
    let body = payload(BIG);
    let (_server, ranged, url) = Ranged::serve(&body).await;
    ranged.stall.store(BAD, Ordering::SeqCst);

    let dir = tempfile::tempdir().unwrap();
    let run = EnaResolved {
        accession: "SRR0000001".into(),
        fastq_files: vec![EnaFastqFile {
            url,
            md5: md5_hex(&body),
            size: BIG as u64,
            slot: OutputSlot::Single,
        }],
        total_size: BIG as u64,
    };
    let cancelled = Arc::new(AtomicBool::new(false));
    let cfg = PipelineConfig {
        output_dir: dir.path().to_path_buf(),
        progress: false,
        cancelled: Some(cancelled.clone()),
        ..Default::default()
    };

    // Interrupt once the transfer has put something on disk.
    let watched = dir.path().to_path_buf();
    tokio::spawn(async move {
        while std::fs::read_dir(&watched).unwrap().next().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        cancelled.store(true, Ordering::SeqCst);
    });

    let result = download_ena_fastq(&run, &cfg).await;
    assert!(result.is_err(), "the run must be interrupted");
    let unfinished: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(".fastq.gz"))
        .collect();
    assert!(unfinished.is_empty(), "incomplete file at {unfinished:?}");
}

#[tokio::test]
async fn failed_download_keeps_a_partial_that_resumes() {
    let body = payload(BIG);
    let (_server, ranged, url) = Ranged::serve(&body).await;
    ranged.fail.store(BAD, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("SRR1.sra");
    let partial = partial_path(&out);

    assert!(staged(&url, &body, true, &out, &config()).await.is_err());
    assert!(!out.exists());
    assert!(partial.exists() && sidecar(&partial).exists());

    ranged.fail.store(u64::MAX, Ordering::SeqCst);
    ranged.requested();
    let done = staged(&url, &body, true, &out, &config()).await.unwrap();
    assert_eq!(done.path, out);
    assert_eq!(ranged.requested(), vec![BAD]);
    assert_eq!(std::fs::read(&out).unwrap(), body);
    assert!(!partial.exists() && !sidecar(&partial).exists());

    let again = staged(&url, &body, true, &out, &config()).await.unwrap();
    assert_eq!(again.bytes_transferred, 0);
    assert!(ranged.requested().is_empty());
    assert!(!partial.exists());
}

/// Earlier releases wrote to the final name; the file is full size from the
/// start, so only the sidecar says it is unfinished. No MD5 here, as when NCBI
/// supplies none.
#[tokio::test]
async fn partial_from_an_earlier_release_resumes() {
    let body = payload(BIG);
    let (_server, ranged, url) = Ranged::serve(&body).await;
    ranged.fail.store(BAD, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("SRR1.sra");
    let cfg = DownloadConfig {
        expected_prefix: Some(body[..8].to_vec()),
        ..config()
    };

    let urls = [url.clone()];
    assert!(
        download_file(&urls, BIG as u64, None, &out, &cfg)
            .await
            .is_err()
    );
    assert_eq!(std::fs::metadata(&out).unwrap().len(), BIG as u64);
    assert!(sidecar(&out).exists());

    ranged.fail.store(u64::MAX, Ordering::SeqCst);
    ranged.requested();
    staged(&url, &body, false, &out, &cfg).await.unwrap();
    assert_eq!(ranged.requested(), vec![BAD]);
    assert_eq!(std::fs::read(&out).unwrap(), body);
    assert!(!sidecar(&out).exists() && !partial_path(&out).exists());
}

/// Single-stream downloads never had a sidecar: the length is all there is.
#[tokio::test]
async fn short_file_from_an_earlier_release_is_appended_to() {
    let body = payload(4096);
    let (_server, ranged, url) = Ranged::serve(&body).await;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("SRR1.sra");
    std::fs::write(&out, &body[..1000]).unwrap();

    let done = staged(&url, &body, true, &out, &config()).await.unwrap();
    assert_eq!(done.bytes_transferred, 3096);
    assert_eq!(ranged.requested(), vec![1000]);
    assert_eq!(std::fs::read(&out).unwrap(), body);
}

#[tokio::test]
async fn force_keeps_the_old_file_until_its_replacement_is_ready() {
    let body = payload(BIG);
    let (_server, ranged, url) = Ranged::serve(&body).await;
    ranged.fail.store(BAD, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("SRR1.sra");
    std::fs::write(&out, b"previous").unwrap();
    let cfg = DownloadConfig {
        force: true,
        ..config()
    };

    assert!(staged(&url, &body, true, &out, &cfg).await.is_err());
    assert_eq!(std::fs::read(&out).unwrap(), b"previous");

    ranged.fail.store(u64::MAX, Ordering::SeqCst);
    ranged.requested();
    staged(&url, &body, true, &out, &cfg).await.unwrap();
    assert_eq!(ranged.requested().len(), 5, "--force starts over");
    assert_eq!(std::fs::read(&out).unwrap(), body);
}

#[tokio::test]
async fn no_resume_starts_the_partial_over() {
    let body = payload(BIG);
    let (_server, ranged, url) = Ranged::serve(&body).await;
    ranged.fail.store(BAD, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("SRR1.sra");
    let cfg = DownloadConfig {
        resume: false,
        ..config()
    };

    assert!(staged(&url, &body, true, &out, &cfg).await.is_err());
    ranged.fail.store(u64::MAX, Ordering::SeqCst);
    ranged.requested();
    staged(&url, &body, true, &out, &cfg).await.unwrap();
    assert_eq!(ranged.requested().len(), 5);
    assert!(
        staged(&url, &body, true, &out, &cfg).await.is_err(),
        "an existing output still needs --force"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn concurrent_downloads_of_one_file_transfer_it_once() {
    let body = payload(BIG);
    let (_server, ranged, url) = Ranged::serve(&body).await;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("SRR1.sra");
    let cfg = config();

    let (a, b) = tokio::join!(
        staged(&url, &body, true, &out, &cfg),
        staged(&url, &body, true, &out, &cfg),
    );
    let moved = a.unwrap().bytes_transferred + b.unwrap().bytes_transferred;
    assert_eq!(moved, BIG as u64);
    assert_eq!(ranged.requested().len(), 5);
    assert_eq!(std::fs::read(&out).unwrap(), body);
    assert!(!partial_path(&out).exists());
}
