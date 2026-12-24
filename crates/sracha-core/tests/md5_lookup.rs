//! A run resolved without its MD5: `download_sra` looks it up beside the
//! download and verifies the archive against it before returning.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sracha_core::download::Md5Lookup;
use sracha_core::error::Error;
use sracha_core::pipeline::{PipelineConfig, download_sra};
use sracha_core::sdl::{ResolvedAccession, ResolvedFile, ResolvedMirror};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

const BODY: &[u8] = b"NCBI.sra, then the rest of an archive";

fn md5_hex(bytes: &[u8]) -> String {
    use md5::{Digest, Md5};
    Md5::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

async fn server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(BODY.to_vec()))
        .mount(&server)
        .await;
    server
}

fn resolved(server: &MockServer) -> ResolvedAccession {
    ResolvedAccession {
        accession: "SRR0000001".into(),
        sra_file: ResolvedFile {
            mirrors: vec![ResolvedMirror {
                url: format!("{}/a", server.uri()),
                service: "s3".into(),
            }],
            size: BODY.len() as u64,
            md5: None,
            is_lite: false,
        },
        vdbcache_file: None,
        run_info: None,
    }
}

/// A lookup that answers `digest` after `delay`, or fails when it is `None`,
/// counting its requests.
fn lookup(digest: Option<String>, delay: Duration, calls: Arc<AtomicUsize>) -> Md5Lookup {
    Md5Lookup::new(move || {
        calls.fetch_add(1, Ordering::SeqCst);
        let digest = digest.clone();
        async move {
            tokio::time::sleep(delay).await;
            match digest {
                Some(d) => Ok(HashMap::from([("SRR0000001".to_string(), d)])),
                None => Err(Error::Sdl {
                    message: "unreachable".into(),
                }),
            }
        }
    })
    .for_accession("SRR0000001")
}

fn config(output_dir: &Path, md5_lookup: Md5Lookup) -> PipelineConfig {
    PipelineConfig {
        output_dir: output_dir.to_path_buf(),
        md5_lookup: Some(md5_lookup),
        ..Default::default()
    }
}

#[tokio::test]
async fn download_runs_while_the_lookup_is_pending() {
    let server = server().await;
    let dir = tempfile::tempdir().unwrap();
    let temp = dir.path().join(".sracha-tmp-SRR0000001.sra");
    let calls = Arc::new(AtomicUsize::new(0));
    let slow = lookup(Some(md5_hex(BODY)), Duration::from_secs(2), calls.clone());
    let (r, cfg) = (resolved(&server), config(dir.path(), slow));

    let download = download_sra(&r, &cfg);
    tokio::pin!(download);
    tokio::select! {
        _ = &mut download => panic!("returned before the digest was known"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    assert_eq!(std::fs::read(&temp).unwrap(), BODY, "download waited");

    let done = download.await.unwrap();
    assert_eq!(done.sra_md5, Some(md5_hex(BODY)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_late_digest_still_rejects_the_archive() {
    let server = server().await;
    let dir = tempfile::tempdir().unwrap();
    let wrong = lookup(
        Some(md5_hex(b"other")),
        Duration::from_millis(200),
        Arc::default(),
    );

    let result = download_sra(&resolved(&server), &config(dir.path(), wrong)).await;

    assert!(matches!(result, Err(Error::ChecksumMismatch { .. })));
    assert!(!dir.path().join(".sracha-tmp-SRR0000001.sra").exists());
}

#[tokio::test]
async fn a_failed_lookup_fails_the_download() {
    let server = server().await;
    let dir = tempfile::tempdir().unwrap();
    let broken = lookup(None, Duration::ZERO, Arc::default());

    let result = download_sra(&resolved(&server), &config(dir.path(), broken)).await;

    assert!(matches!(result, Err(Error::Sdl { .. })));
}

#[tokio::test]
async fn an_existing_archive_is_checked_against_the_looked_up_digest() {
    let server = server().await;
    let dir = tempfile::tempdir().unwrap();
    // Right size and magic, wrong content: only the digest can tell.
    let mut stale = BODY.to_vec();
    *stale.last_mut().unwrap() ^= 1;
    std::fs::write(dir.path().join(".sracha-tmp-SRR0000001.sra"), stale).unwrap();
    let right = lookup(Some(md5_hex(BODY)), Duration::ZERO, Arc::default());

    let done = download_sra(&resolved(&server), &config(dir.path(), right))
        .await
        .unwrap();

    assert!(done.bytes_transferred > 0);
    assert_eq!(std::fs::read(done.temp_path.unwrap()).unwrap(), BODY);
}
