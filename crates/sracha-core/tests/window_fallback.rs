//! `stream_window_or_download`: a spot window that cannot be streamed is
//! served by downloading the archive, after the caller's preflight agrees.
//!
//! Streaming is made to fail with a HEAD reply lacking `Accept-Ranges`.

use std::path::Path;

use sracha_core::error::Error;
use sracha_core::fastq::CompressionMode;
use sracha_core::pipeline::{PipelineConfig, stream_window_or_download};
use sracha_core::sdl::{ResolvedAccession, ResolvedFile, ResolvedMirror};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn serve_without_ranges(body: &[u8]) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(body.to_vec()))
        .mount(&server)
        .await;
    server
}

fn resolved(server: &MockServer, accession: &str, size: u64) -> ResolvedAccession {
    ResolvedAccession {
        accession: accession.into(),
        sra_file: ResolvedFile {
            mirrors: vec![ResolvedMirror {
                url: format!("{}/{accession}", server.uri()),
                service: "s3".into(),
            }],
            size,
            md5: None,
            is_lite: false,
        },
        vdbcache_file: None,
        run_info: None,
    }
}

fn config(output_dir: &Path) -> PipelineConfig {
    PipelineConfig {
        output_dir: output_dir.to_path_buf(),
        compression: CompressionMode::None,
        threads: 2,
        max_spot_id: Some(10),
        ..Default::default()
    }
}

async fn gets(server: &MockServer) -> usize {
    let requests = server.received_requests().await.unwrap();
    requests
        .iter()
        .filter(|r| r.method.as_str() == "GET")
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_preflight_downloads_nothing() {
    let server = serve_without_ranges(b"NCBI.sra").await;
    let dir = tempfile::tempdir().unwrap();
    let r = resolved(&server, "SRR0000001", 8);

    let result = stream_window_or_download(&r, &config(dir.path()), |e| {
        assert!(e.to_string().contains("Accept-Ranges"), "{e}");
        Err(Error::Pipeline("too big".into()))
    })
    .await;

    assert!(matches!(result, Err(Error::Pipeline(m)) if m == "too big"));
    assert_eq!(gets(&server).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn accepted_preflight_downloads_the_archive() {
    // Not a decodable archive: enough to show the download ran and its bytes
    // reached the decoder. The ignored test below decodes a real one.
    let body = b"NCBI.sra, but nothing else";
    let server = serve_without_ranges(body).await;
    let dir = tempfile::tempdir().unwrap();
    let r = resolved(&server, "SRR0000001", body.len() as u64);

    let result = stream_window_or_download(&r, &config(dir.path()), |_| Ok(())).await;

    assert!(result.is_err());
    assert_eq!(gets(&server).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore] // needs the SRR28588231 fixture (fetched by the other ignored tests)
async fn fallback_writes_the_window() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/SRR28588231.sra");
    let body = std::fs::read(&fixture).expect("SRR28588231 fixture");
    let server = serve_without_ranges(&body).await;
    let dir = tempfile::tempdir().unwrap();
    let r = resolved(&server, "SRR28588231", body.len() as u64);

    let stats = stream_window_or_download(&r, &config(dir.path()), |_| Ok(()))
        .await
        .unwrap();

    assert_eq!(stats.spots_read, 10);
    assert_eq!(stats.bytes_transferred, body.len() as u64);
    assert!(!stats.output_files.is_empty());
}
