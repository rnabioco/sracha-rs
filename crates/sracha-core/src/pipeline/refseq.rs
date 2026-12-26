//! Fetching external reference sequences for cSRA decode.
//!
//! Runs aligned to a public assembly keep only the chunk layout in their
//! REFERENCE table; the bases live in separate NCBI refseq objects named by
//! `REFERENCE.SEQ_ID` (e.g. `CM000663.1` = GRCh37 chr1). This module
//! resolves those accessions through SDL, downloads them into a shared
//! on-disk cache, and hands `sracha-vdb` local paths — the vdb crate never
//! does network I/O itself.
//!
//! The cache is deliberately *outside* the output directory: one GRCh37 set
//! (~780 MB across 24 objects) serves every human cSRA the user decodes.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::sync::Semaphore;

use crate::download::{
    DownloadConfig, TransferRetryPolicy, compute_md5, download_file_with_retries,
};
use crate::error::{Error, Result};
use crate::pipeline::PipelineConfig;
use crate::sdl::{FormatPreference, ResolvedFile, SdlClient, resolved_file_from_sdl};
use crate::vdb::kar::KarArchive;
use crate::vdb::refseq::{ExternalRefNeed, external_refs_needed, is_safe_seq_id};

/// KAR magic; refseq objects are KAR archives like any other SRA object.
const KAR_MAGIC: &[u8] = b"NCBI.sra";

/// How many refseq objects to download at once. Each download already fans
/// out over `config.connections` range requests, so a low number here keeps
/// NCBI happy without leaving bandwidth on the table.
const REFSEQ_DOWNLOAD_CONCURRENCY: usize = 2;

/// Resolve the directory external refseq objects are cached in.
///
/// `--refseq-cache` wins, then `$SRACHA_REFSEQ_DIR`, then the platform
/// cache dir. Never inside the output directory — the whole point is reuse
/// across accessions and runs.
pub fn refseq_cache_dir(override_dir: Option<&Path>) -> Result<PathBuf> {
    if let Some(dir) = override_dir {
        return Ok(dir.to_path_buf());
    }
    if let Some(dir) = std::env::var_os("SRACHA_REFSEQ_DIR") {
        return Ok(PathBuf::from(dir));
    }
    let base = if let Some(xdg) = std::env::var_os("XDG_CACHE_HOME") {
        PathBuf::from(xdg)
    } else if let Some(home) = std::env::var_os("HOME") {
        if cfg!(target_os = "macos") {
            PathBuf::from(home).join("Library/Caches")
        } else {
            PathBuf::from(home).join(".cache")
        }
    } else if let Some(local) = std::env::var_os("LOCALAPPDATA") {
        // Windows: %LOCALAPPDATA% is the per-user, non-roaming cache root.
        PathBuf::from(local)
    } else if let Some(profile) = std::env::var_os("USERPROFILE") {
        // Older/stripped Windows environments where LOCALAPPDATA is unset.
        PathBuf::from(profile).join("AppData").join("Local")
    } else {
        return Err(Error::Pipeline(
            "cannot locate a cache directory for external references — set \
             --refseq-cache or SRACHA_REFSEQ_DIR"
                .into(),
        ));
    };
    Ok(base.join("sracha").join("refseq"))
}

/// Discover, fetch, and return the local paths of every external reference
/// object `sra_path` needs.
///
/// Returns an empty vec when the archive embeds its reference bases (or
/// isn't a cSRA at all), so callers can invoke this unconditionally before
/// decode. Runs entirely in the async layer: rayon decode workers only ever
/// see local files.
pub async fn prepare_external_refseqs(
    sra_path: &Path,
    vdbcache_path: Option<&Path>,
    config: &PipelineConfig,
) -> Result<Vec<(String, PathBuf)>> {
    let needs = {
        let sra_path = sra_path.to_path_buf();
        let vdbcache_path = vdbcache_path.map(Path::to_path_buf);
        tokio::task::spawn_blocking(move || scan_needs(&sra_path, vdbcache_path.as_deref()))
            .await
            .map_err(|e| Error::Pipeline(format!("refseq scan panicked: {e}")))??
    };

    // Chunks that are entirely Ns address nothing external.
    let needs: Vec<ExternalRefNeed> = needs.into_iter().filter(|n| !n.all_n).collect();
    if needs.is_empty() {
        return Ok(Vec::new());
    }

    for need in &needs {
        if !is_safe_seq_id(&need.seq_id) {
            return Err(Error::Pipeline(format!(
                "refusing to fetch reference with unsafe SEQ_ID {:?}",
                need.seq_id
            )));
        }
    }

    let cache = refseq_cache_dir(config.refseq_cache_dir.as_deref())?;
    std::fs::create_dir_all(&cache).map_err(Error::Io)?;

    // Check the local cache first so fully-cached runs need zero network
    // roundtrips and work cleanly offline.
    let mut offline: Vec<(String, PathBuf)> = Vec::new();
    let mut accessions: Vec<String> = Vec::new();
    for need in &needs {
        if let Some(path) = cached_path_for(&cache, &need.seq_id) {
            offline.push((need.seq_id.clone(), path));
        } else {
            accessions.push(need.seq_id.clone());
        }
    }
    if accessions.is_empty() {
        return Ok(offline);
    }

    let client = SdlClient::with_client(
        config
            .http_client
            .clone()
            .unwrap_or_else(crate::http::default_client),
    );
    // Use the raw batched call, not `resolve_many`: refseq accessions have
    // no EUtils RunInfo, and the completeness-aware retry loop would burn
    // its whole backoff schedule waiting for metadata that never arrives.
    let response = client.resolve(&accessions, FormatPreference::Sra).await?;

    // (SEQ_ID, cache file name, file). A refseq object is cached under its
    // own accession; a WGS contig under its project container's name, so
    // every contig of one project shares a single download.
    let mut resolved: Vec<(String, String, ResolvedFile)> = Vec::new();
    let mut unresolved: Vec<String> = Vec::new();
    for acc in &accessions {
        let result = response
            .results
            .iter()
            .find(|r| r.bundle.as_deref() == Some(acc.as_str()));
        let entry = result
            .and_then(|r| r.find_sra_file())
            .map(|f| (acc.clone(), f))
            .or_else(|| {
                let f = result?.find_wgs_file()?;
                let name = f.name.clone().filter(|n| is_safe_seq_id(n))?;
                Some((name, f))
            })
            .and_then(|(name, f)| Some((name, resolved_file_from_sdl(f).ok()?)))
            .filter(|(_, f)| !f.mirrors.is_empty());
        match entry {
            Some((name, f)) => resolved.push((acc.clone(), name, f)),
            None => unresolved.push(acc.clone()),
        }
    }

    // A cached copy is as good as a resolvable one — stay usable offline.
    // A WGS contig is found through the sidecar naming its container.
    let mut missing: Vec<String> = Vec::new();
    for acc in unresolved {
        match cached_path_for(&cache, &acc) {
            Some(path) => offline.push((acc, path)),
            None => missing.push(acc),
        }
    }
    if !missing.is_empty() {
        return Err(Error::Pipeline(format!(
            "cannot locate {} external reference object(s) ({}) — they are \
             not in {} and SDL has no record of them",
            missing.len(),
            missing.join(", "),
            cache.display(),
        )));
    }

    let mut to_fetch: Vec<(String, ResolvedFile)> = Vec::new();
    for (_, name, f) in &resolved {
        if !is_cached(&cache.join(name), f.size) && !to_fetch.iter().any(|(n, _)| n == name) {
            to_fetch.push((name.clone(), f.clone()));
        }
    }

    if !to_fetch.is_empty() {
        let total: u64 = to_fetch.iter().map(|(_, f)| f.size).sum();
        crate::status!(
            "  fetching {} external reference object(s) ({}) into {}",
            to_fetch.len(),
            crate::util::format_size(total),
            cache.display(),
        );
        fetch_all(&to_fetch, &cache, config).await?;
    }

    let mut paths = offline;
    for (acc, name, _) in resolved {
        if name != acc {
            record_wgs_container(&cache, &acc, &name);
        }
        let path = cache.join(&name);
        paths.push((acc, path));
    }
    Ok(paths)
}

/// Sidecar mapping a WGS contig to the container it lives in, so a later
/// run can find the cached container without asking SDL.
fn wgs_sidecar(cache: &Path, acc: &str) -> PathBuf {
    cache.join(format!("{acc}.wgs"))
}

/// Best-effort: a missing sidecar only costs the offline fallback.
fn record_wgs_container(cache: &Path, acc: &str, container: &str) {
    let path = wgs_sidecar(cache, acc);
    if std::fs::read_to_string(&path).is_ok_and(|s| s.trim() == container) {
        return;
    }
    // Per-process temp name + rename, so a concurrent reader never sees a
    // half-written name.
    let tmp = cache.join(format!("{acc}.{}.wgs.tmp", std::process::id()));
    if std::fs::write(&tmp, container).is_ok() && std::fs::rename(&tmp, &path).is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
}

/// Local path of an already-cached object for `acc`, directly or through a
/// WGS sidecar.
fn cached_path_for(cache: &Path, acc: &str) -> Option<PathBuf> {
    let direct = cache.join(acc);
    if is_cached(&direct, 0) {
        return Some(direct);
    }
    let container = std::fs::read_to_string(wgs_sidecar(cache, acc)).ok()?;
    let container = container.trim();
    if !is_safe_seq_id(container) {
        return None;
    }
    let path = cache.join(container);
    is_cached(&path, 0).then_some(path)
}

/// Scan the archive (or its vdbcache, when REFERENCE lives there) for the
/// external references it needs.
fn scan_needs(sra_path: &Path, vdbcache_path: Option<&Path>) -> Result<Vec<ExternalRefNeed>> {
    let open = |p: &Path| -> Result<Vec<ExternalRefNeed>> {
        let file = std::fs::File::open(p)?;
        let mut archive = KarArchive::open(std::io::BufReader::new(file))?;
        Ok(external_refs_needed(&mut archive, p)?)
    };
    let from_main = open(sra_path)?;
    if !from_main.is_empty() {
        return Ok(from_main);
    }
    match vdbcache_path {
        Some(p) => open(p),
        None => Ok(from_main),
    }
}

/// Is this cache entry usable without re-downloading? Size match plus KAR
/// magic — a full md5 of ~780 MB on every run costs more than it catches.
/// `--verify` forces the download path, which does check md5.
fn is_cached(path: &Path, expected_size: u64) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if expected_size > 0 && meta.len() != expected_size {
        return false;
    }
    let mut buf = [0u8; 8];
    use std::io::Read;
    let Ok(mut f) = std::fs::File::open(path) else {
        return false;
    };
    f.read_exact(&mut buf).is_ok() && buf == KAR_MAGIC
}

async fn fetch_all(
    files: &[(String, ResolvedFile)],
    cache: &Path,
    config: &PipelineConfig,
) -> Result<()> {
    let sem = Arc::new(Semaphore::new(REFSEQ_DOWNLOAD_CONCURRENCY));
    let mut tasks = Vec::with_capacity(files.len());

    for (acc, file) in files {
        let permit = sem
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| Error::Pipeline(format!("refseq download semaphore closed: {e}")))?;
        let acc = acc.clone();
        let file = file.clone();
        let cache = cache.to_path_buf();
        let dl_config = DownloadConfig {
            connections: config.connections,
            chunk_size: 0,
            force: false,
            // A mismatch here deletes the file; `check_listed_md5` below
            // decides after a closer look.
            validate: false,
            // Per-object bars would interleave unreadably; the one-line
            // summary above already tells the user what is happening.
            progress: false,
            resume: config.resume,
            auto_scale_connections: true,
            client: config.http_client.clone(),
            expected_prefix: Some(KAR_MAGIC.to_vec()),
        };
        tasks.push(tokio::spawn(async move {
            let _permit = permit;
            let urls = mirror_urls(&file);
            // The cache is shared across processes (parallel `sracha get`s
            // fill it at once), so serialize per object with an advisory
            // lock: the first process downloads, the rest wake up to a
            // cached file. Without it, two processes share one `.partial`
            // and one can rename it away (ENOENT) or keep writing into it
            // after the rename (a corrupt cache entry).
            let final_path = cache.join(&acc);
            let lock = lock_object(&cache, &acc).await;
            if is_cached(&final_path, file.size) {
                return Ok::<Option<String>, Error>(None);
            }
            // Download to a sibling `.partial` and rename on success, so a
            // reader never sees a truncated object and an interrupted run
            // leaves a resumable file rather than a poisoned cache entry.
            // Under the lock the name can be shared (and so resumed by any
            // process). If locking is unsupported (some network
            // filesystems), use a per-process name instead: a duplicate
            // download then wins last via the atomic rename.
            let partial = match lock {
                Some(_) => cache.join(format!("{acc}.partial")),
                None => cache.join(format!("{acc}.{}.partial", std::process::id())),
            };
            download_file_with_retries(
                &urls,
                file.size,
                file.md5.as_deref(),
                &partial,
                &dl_config,
                &TransferRetryPolicy::default(),
            )
            .await
            .map_err(|e| Error::Pipeline(format!("external reference {acc}: {e}")))?;
            let sidecar = crate::download::progress_path(&partial);
            let md5_ok = match check_listed_md5(&partial, &file).await {
                Ok(ok) => ok,
                Err(e) => {
                    let _ = std::fs::remove_file(&partial);
                    let _ = std::fs::remove_file(&sidecar);
                    return Err(Error::Pipeline(format!("external reference {acc}: {e}")));
                }
            };
            std::fs::rename(&partial, &final_path).map_err(Error::Io)?;
            let _ = std::fs::remove_file(&sidecar);
            drop(lock);
            Ok((!md5_ok).then_some(acc))
        }));
    }

    let mut mislisted = Vec::new();
    for task in tasks {
        mislisted.extend(
            task.await
                .map_err(|e| Error::Pipeline(format!("refseq download panicked: {e}")))??,
        );
    }
    if !mislisted.is_empty() {
        crate::status!(
            "  warning: NCBI lists the wrong MD5 for {} external reference object(s) ({}); \
             using them because their size and internal checksums are correct",
            mislisted.len(),
            mislisted.join(", "),
        );
    }
    Ok(())
}

/// Compare a downloaded reference with the MD5 SDL lists for it.
///
/// SDL's MD5 is stale for some refseq objects (e.g. `CM001941.2`). So on a
/// mismatch, accept the file if it has the listed size and passes the MD5
/// manifests stored inside it, and return `false` so the caller can warn.
/// Anything else is the original [`Error::ChecksumMismatch`].
async fn check_listed_md5(path: &Path, file: &ResolvedFile) -> Result<bool> {
    let Some(expected) = file.md5.clone() else {
        return Ok(true);
    };
    let actual = compute_md5(path).await?;
    if actual == expected {
        return Ok(true);
    }
    let size_ok = file.size > 0 && std::fs::metadata(path)?.len() == file.size;
    let path = path.to_path_buf();
    let intact = tokio::task::spawn_blocking(move || -> Result<()> {
        let reader = std::io::BufReader::new(std::fs::File::open(path)?);
        Ok(KarArchive::open(reader)?.verify_md5_manifests()?)
    })
    .await
    .map_err(|e| Error::Pipeline(format!("reference check panicked: {e}")))?;
    match intact {
        Ok(()) if size_ok => Ok(false),
        other => {
            tracing::debug!("listed MD5 differs; size ok: {size_ok}, internal check: {other:?}");
            Err(Error::ChecksumMismatch { expected, actual })
        }
    }
}

/// Take an exclusive advisory lock on `<cache>/<acc>.lock`, waiting for any
/// other process that holds it. The OS drops the lock if its holder dies, so
/// there is no stale-lock cleanup. Lock files are left in place (empty), as
/// removing them would race with a waiter. `None` when locking fails.
async fn lock_object(cache: &Path, acc: &str) -> Option<std::fs::File> {
    let path = cache.join(format!("{acc}.lock"));
    let result = tokio::task::spawn_blocking(move || {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        file.lock()?;
        Ok::<_, std::io::Error>(file)
    })
    .await;
    match result {
        Ok(Ok(file)) => Some(file),
        Ok(Err(e)) => {
            tracing::debug!(
                "refseq {acc}: cache lock unavailable ({e}); using per-process partial"
            );
            None
        }
        Err(_) => None,
    }
}

/// Mirror URLs for a resolved file, cloud first — same preference order
/// `select_mirror` applies to the main SRA object.
fn mirror_urls(file: &ResolvedFile) -> Vec<String> {
    let mut mirrors: Vec<_> = file.mirrors.iter().collect();
    mirrors.sort_by_key(|m| crate::sdl::mirror_priority(&m.service));
    mirrors.into_iter().map(|m| m.url.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_dir_prefers_explicit_override() {
        let explicit = PathBuf::from("/tmp/explicit");
        assert_eq!(refseq_cache_dir(Some(&explicit)).unwrap(), explicit);
    }

    #[tokio::test]
    async fn lock_object_serializes_holders() {
        let dir = std::env::temp_dir().join(format!("sracha-lock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let first = lock_object(&dir, "X1").await.expect("lock");
        // A second handle must not get the lock while the first is held.
        let other = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.join("X1.lock"))
            .unwrap();
        assert!(matches!(
            other.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(first);
        assert!(other.try_lock().is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wgs_contig_found_offline_through_sidecar() {
        let dir = std::env::temp_dir().join(format!("sracha-wgs-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        assert!(cached_path_for(&dir, "JTFH01000001").is_none());
        // Sidecar alone is not enough: the container must be cached too.
        record_wgs_container(&dir, "JTFH01000001", "JTFH01.4");
        assert!(cached_path_for(&dir, "JTFH01000001").is_none());
        std::fs::write(dir.join("JTFH01.4"), b"NCBI.sra\0\0").unwrap();
        assert_eq!(
            cached_path_for(&dir, "JTFH01000001"),
            Some(dir.join("JTFH01.4"))
        );
        // A hostile sidecar can't point outside the cache.
        std::fs::write(dir.join("JTFH01000002.wgs"), "../../etc/passwd").unwrap();
        assert!(cached_path_for(&dir, "JTFH01000002").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Serve `body` with a listed MD5 that is wrong, and fetch it.
    async fn fetch_with_wrong_md5(body: Vec<u8>, cache: &Path) -> Result<()> {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};
        let server = MockServer::start().await;
        let file = ResolvedFile {
            mirrors: vec![crate::sdl::ResolvedMirror {
                url: format!("{}/JTFH01.4", server.uri()),
                service: "ncbi".into(),
            }],
            size: body.len() as u64,
            md5: Some("0".repeat(32)),
            is_lite: false,
        };
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
            .mount(&server)
            .await;
        let files = [("JTFH01.4".to_string(), file)];
        fetch_all(&files, cache, &PipelineConfig::default()).await
    }

    fn wgs_fixture() -> Vec<u8> {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        std::fs::read(dir.join("../sracha-vdb/tests/fixtures/JTFH01.4")).unwrap()
    }

    #[tokio::test]
    async fn wrong_listed_md5_is_accepted_when_file_is_intact() {
        let dir = tempfile::tempdir().unwrap();
        let body = wgs_fixture();
        fetch_with_wrong_md5(body.clone(), dir.path())
            .await
            .unwrap();
        assert_eq!(std::fs::read(dir.path().join("JTFH01.4")).unwrap(), body);
    }

    #[tokio::test]
    async fn damaged_reference_is_still_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let mut body = wgs_fixture();
        let last = body.len() - 1000;
        body[last] ^= 1;
        let err = fetch_with_wrong_md5(body, dir.path()).await.unwrap_err();
        assert!(err.to_string().contains("checksum mismatch"), "{err}");
        assert!(!dir.path().join("JTFH01.4").exists());
        assert!(!dir.path().join("JTFH01.4.partial").exists());
    }

    #[test]
    fn missing_cache_entry_is_not_reused() {
        assert!(!is_cached(Path::new("/nonexistent/CM000663.1"), 100));
    }
}
