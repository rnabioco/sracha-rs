//! Download of one resolved SRA object: the archive and, when the run has
//! one, its `.vdbcache` companion. Shared by `sracha get` and `sracha fetch`.

use std::path::{Path, PathBuf};

use crate::download::{
    DownloadConfig, DownloadResult, ExpectedMd5, Md5Lookup, TransferRetryPolicy,
    download_file_expecting, download_file_staged_expecting,
};
use crate::error::{Error, Result};
use crate::sdl::{ResolvedAccession, ResolvedFile};

/// KAR magic ("NCBI" + ".sra"). Guards the cached-file skip path when SDL
/// supplied no MD5, so a corrupt file from a crashed prior run can't feed
/// garbage to the VDB decoder.
const KAR_MAGIC: &[u8] = b"NCBI.sra";

/// One transferred file.
#[derive(Debug, Clone)]
pub struct ObjectTransfer {
    pub path: PathBuf,
    pub size: u64,
    /// MD5 computed or verified during the download.
    pub md5: Option<String>,
    /// Bytes moved over the network this session; 0 on a cache hit.
    pub bytes_transferred: u64,
    /// Service label of the mirror used (e.g. "s3").
    pub service: String,
}

/// Archive plus optional vdbcache, as downloaded.
#[derive(Debug, Clone)]
pub struct DownloadOutcome {
    pub archive: ObjectTransfer,
    /// Present when the resolved run has a `.vdbcache`; saved next to the
    /// archive as `<archive>.vdbcache`, the layout the cSRA decoder probes.
    pub vdbcache: Option<ObjectTransfer>,
}

/// Where the vdbcache for `archive_path` lives.
pub fn vdbcache_path_for(archive_path: &Path) -> PathBuf {
    crate::vdb::csra::vdbcache_sidecar_path(archive_path)
}

async fn download_one(
    accession: &str,
    file: &ResolvedFile,
    md5_lookup: Option<&Md5Lookup>,
    what: &str,
    dest: &Path,
    cfg: &DownloadConfig,
    staged: bool,
) -> Result<ObjectTransfer> {
    let mirror = file.preferred_mirror().ok_or_else(|| Error::Download {
        accession: accession.to_string(),
        message: format!("no {what} download mirrors available"),
    })?;
    tracing::info!(
        "{accession}: downloading {what} {} from [{}] to {}",
        crate::util::format_size(file.size),
        mirror.service,
        dest.display(),
    );
    let cfg = DownloadConfig {
        expected_prefix: Some(KAR_MAGIC.to_vec()),
        ..cfg.clone()
    };
    let urls = std::slice::from_ref(&mirror.url);
    let expected = match (file.md5.as_deref(), md5_lookup) {
        (None, Some(lookup)) => ExpectedMd5::Pending(lookup),
        (md5, _) => ExpectedMd5::Known(md5),
    };
    let DownloadResult {
        path,
        size,
        md5,
        bytes_transferred,
    } = if staged {
        let once = TransferRetryPolicy::none();
        download_file_staged_expecting(urls, file.size, expected, dest, &cfg, &once).await?
    } else {
        download_file_expecting(urls, file.size, expected, dest, &cfg).await?
    };
    Ok(ObjectTransfer {
        path,
        size,
        md5,
        bytes_transferred,
        service: mirror.service.clone(),
    })
}

/// Download the archive of `resolved` to `archive_path`, plus its vdbcache
/// (if any) to `<archive_path>.vdbcache`. Mirror choice is
/// [`ResolvedFile::preferred_mirror`]; `cfg.expected_prefix` is overridden
/// with the KAR magic for both files.
pub async fn download_sra_object(
    resolved: &ResolvedAccession,
    archive_path: &Path,
    cfg: &DownloadConfig,
) -> Result<DownloadOutcome> {
    download_sra_object_with(resolved, archive_path, cfg, None).await
}

/// [`download_sra_object`] for a run resolved without its archive MD5:
/// `md5_lookup` supplies it while the download runs, and the archive is still
/// verified against it before this returns.
pub async fn download_sra_object_with(
    resolved: &ResolvedAccession,
    archive_path: &Path,
    cfg: &DownloadConfig,
    md5_lookup: Option<&Md5Lookup>,
) -> Result<DownloadOutcome> {
    download_objects(resolved, archive_path, cfg, md5_lookup, false).await
}

/// [`download_sra_object_with`] for an archive the user keeps (`sracha
/// fetch`): each file appears under its name only once complete, as described
/// on [`download_file_staged`](crate::download::download_file_staged).
pub async fn fetch_sra_object_with(
    resolved: &ResolvedAccession,
    archive_path: &Path,
    cfg: &DownloadConfig,
    md5_lookup: Option<&Md5Lookup>,
) -> Result<DownloadOutcome> {
    download_objects(resolved, archive_path, cfg, md5_lookup, true).await
}

async fn download_objects(
    resolved: &ResolvedAccession,
    archive_path: &Path,
    cfg: &DownloadConfig,
    md5_lookup: Option<&Md5Lookup>,
    staged: bool,
) -> Result<DownloadOutcome> {
    let acc = &resolved.accession;
    // The vdbcache is independent of the archive and small (tens of MiB),
    // so fetch both at once instead of tacking it on after the archive.
    // It gets a modest slice of the connection budget and no progress bar
    // of its own (two bars would fight over the terminal).
    let archive_fut = download_one(
        acc,
        &resolved.sra_file,
        md5_lookup,
        "archive",
        archive_path,
        cfg,
        staged,
    );
    let vdbcache_fut = async {
        match &resolved.vdbcache_file {
            Some(vdb) => {
                let side_cfg = DownloadConfig {
                    connections: (cfg.connections / 4).max(2),
                    progress: false,
                    ..cfg.clone()
                };
                download_one(
                    acc,
                    vdb,
                    None,
                    "vdbcache",
                    &vdbcache_path_for(archive_path),
                    &side_cfg,
                    staged,
                )
                .await
                .map(Some)
            }
            None => Ok(None),
        }
    };
    // Wait for both before surfacing an error so neither is cancelled
    // mid-write; partial files resume on the next run either way.
    let (archive, vdbcache) = tokio::join!(archive_fut, vdbcache_fut);
    let (archive, vdbcache) = (archive?, vdbcache?);
    Ok(DownloadOutcome { archive, vdbcache })
}
