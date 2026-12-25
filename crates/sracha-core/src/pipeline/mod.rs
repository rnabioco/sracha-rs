//! Pipeline orchestration for the `sracha get` command.
//!
//! Implements a full-download approach:
//!
//! 1. **Phase 1 -- Download**: Use the parallel chunked downloader to fetch the
//!    full SRA file to a temporary location.
//! 2. **Phase 2 -- Parse + Output**: Open the downloaded file as a KAR archive,
//!    create a VdbCursor to read SEQUENCE table columns, decode VDB blobs, and
//!    write FASTQ output.
//! 3. **Phase 3 -- Cleanup + Report**: Delete the temp file and print stats.

use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rayon::prelude::*;

use crate::compress::{DEFAULT_BLOCK_SIZE, ParGzWriter};
use crate::download::{DownloadConfig, TransferRetryPolicy, download_file_staged};
use crate::error::{Error, Result};
use crate::fastq::{
    CompressionMode, FastqConfig, IntegrityDiag, OutputSlot, QUALITY_HISTOGRAM_BINS, SplitMode,
    output_filename,
};
use crate::sdl::ResolvedAccession;
use crate::vdb::cursor::{CursorOpenOptions, VdbCursor};
use crate::vdb::kar::KarArchive;
use crate::vdb::kdb::ColumnData;

/// Output bytes for one (blob, slot) pair, plus the number of records the
/// buffer holds. Returned from `decode_blob_to_fastq` so the writer can do
/// one `write_all` per slot per blob instead of one per record.
pub(crate) struct BlobSlotOutput {
    pub(crate) slot: OutputSlot,
    pub(crate) bytes: Vec<u8>,
    pub(crate) records: u64,
}

mod config;
pub use config::{PipelineConfig, PipelineStats};

// ---------------------------------------------------------------------------
// Completion marker — skip re-decode when output files already exist.
// ---------------------------------------------------------------------------

mod blob_decode;
mod file_thread;
mod marker;
mod object;
pub mod refseq;
mod validate;
use blob_decode::{
    BlobDecodeCtx, RawBlobData, decode_blob_to_fastq, decode_raw, decode_zip_encoding,
};
use file_thread::FileThread;
use marker::{
    StatsEntry, check_completion_marker, marker_path, write_completion_marker, write_stats_file,
};
pub use object::{
    DownloadOutcome, ObjectTransfer, download_sra_object, download_sra_object_with,
    fetch_sra_object_with, vdbcache_path_for,
};
pub use validate::{ValidationResult, run_validate};

// ---------------------------------------------------------------------------
// Log-friendly progress target for non-TTY output (e.g. SLURM logs).
// ---------------------------------------------------------------------------

/// A [`TermLike`](indicatif::TermLike) adapter that prints each progress update
/// as a new line to stderr. Cursor movement and clearing are no-ops.
#[derive(Debug)]
pub(crate) struct LogTarget;

impl indicatif::TermLike for LogTarget {
    fn width(&self) -> u16 {
        80
    }

    fn move_cursor_up(&self, _n: usize) -> std::io::Result<()> {
        Ok(())
    }

    fn move_cursor_down(&self, _n: usize) -> std::io::Result<()> {
        Ok(())
    }

    fn move_cursor_right(&self, _n: usize) -> std::io::Result<()> {
        Ok(())
    }

    fn move_cursor_left(&self, _n: usize) -> std::io::Result<()> {
        Ok(())
    }

    fn write_line(&self, s: &str) -> std::io::Result<()> {
        eprintln!("{s}");
        Ok(())
    }

    fn write_str(&self, _s: &str) -> std::io::Result<()> {
        Ok(())
    }

    fn clear_line(&self) -> std::io::Result<()> {
        Ok(())
    }

    fn flush(&self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The process-wide [`indicatif::MultiProgress`] all bars and spinners share,
/// so concurrent bars never overwrite each other.
pub fn multi_progress() -> &'static indicatif::MultiProgress {
    static MULTI: std::sync::OnceLock<indicatif::MultiProgress> = std::sync::OnceLock::new();
    MULTI.get_or_init(indicatif::MultiProgress::new)
}

static ACCESSION_ORDER: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();

/// Record the run order so progress bars can be tagged `[i/N]`.
/// Only set when more than one accession will be processed.
pub fn set_accession_order(accessions: &[String]) {
    if accessions.len() > 1 {
        let _ = ACCESSION_ORDER.set(accessions.to_vec());
    }
}

/// `"[i/N] "` for a known accession in a multi-run job, else `""`.
pub(crate) fn order_tag(accession: &str) -> String {
    ACCESSION_ORDER
        .get()
        .and_then(|v| v.iter().position(|a| a == accession).map(|i| (i, v.len())))
        .map(|(i, n)| format!("[{}/{n}] ", i + 1))
        .unwrap_or_default()
}

/// Create a progress bar with the project's standard style.
///
/// On a TTY every bar is registered with one shared [`indicatif::MultiProgress`]
/// so concurrent bars (e.g. a prefetch download overlapping a decode) stack on
/// separate lines instead of overwriting each other. `prefix` labels the bar
/// (use `{prefix}` in the template) so users can tell which accession it is.
pub(crate) fn make_styled_pb(total: u64, template: &str, prefix: &str) -> indicatif::ProgressBar {
    use std::io::IsTerminal;
    let pb = if crate::util::is_quiet() {
        indicatif::ProgressBar::with_draw_target(
            Some(total),
            indicatif::ProgressDrawTarget::hidden(),
        )
    } else if std::io::stderr().is_terminal() {
        multi_progress().add(indicatif::ProgressBar::new(total))
    } else {
        let target = indicatif::ProgressDrawTarget::term_like_with_hz(Box::new(LogTarget), 1);
        indicatif::ProgressBar::with_draw_target(Some(total), target)
    };
    pb.set_style(
        indicatif::ProgressStyle::default_bar()
            .template(template)
            .expect("valid progress bar template")
            .progress_chars("━╸─"),
    );
    pb.set_prefix(prefix.to_string());
    pb
}

// ---------------------------------------------------------------------------
// Output writer
// ---------------------------------------------------------------------------

/// An output writer that handles gzip, zstd, plain, or stdout output.
enum OutputWriter {
    Gz(ParGzWriter<std::io::BufWriter<std::fs::File>>),
    Zstd(zstd::stream::write::Encoder<'static, std::io::BufWriter<std::fs::File>>),
    Plain(FileThread),
    Stdout(std::io::BufWriter<std::io::Stdout>),
}

impl OutputWriter {
    /// Write a chunk the caller is done with: taking it by value lets plain
    /// output hand it to the file's thread without copying.
    fn write_owned(&mut self, data: Vec<u8>) -> std::io::Result<()> {
        match self {
            OutputWriter::Gz(w) => w.write_all(&data),
            OutputWriter::Zstd(w) => w.write_all(&data),
            OutputWriter::Plain(w) => w.write_owned(data),
            OutputWriter::Stdout(w) => w.write_all(&data),
        }
    }

    fn finish(self) -> std::io::Result<()> {
        match self {
            OutputWriter::Gz(w) => {
                w.finish()?;
                Ok(())
            }
            OutputWriter::Zstd(w) => {
                w.finish()?;
                Ok(())
            }
            OutputWriter::Plain(w) => w.finish(),
            OutputWriter::Stdout(mut w) => {
                w.flush()?;
                Ok(())
            }
        }
    }
}

/// Build the output writer for a given (accession, slot), returning the
/// writer along with the final and in-flight (`*.partial`) paths. Extracted
/// from `decode_and_write` so the writer thread body is readable at a
/// glance; behavior is unchanged. Callers are responsible for recording
/// `(final_path, tmp_path)` so the post-decode rename logic can promote
/// partial files into place.
fn create_output_writer_for_slot(
    accession: &str,
    slot: OutputSlot,
    config: &PipelineConfig,
    compress_pool: &Option<Arc<rayon::ThreadPool>>,
) -> Result<(OutputWriter, PathBuf, PathBuf)> {
    let filename = output_filename(
        accession,
        slot,
        config.fasta,
        &config.compression,
        config.paired_suffix,
    );
    let out_dir = config.accession_output_dir(accession);
    let final_path = out_dir.join(&filename);
    let tmp_path = out_dir.join(format!("{filename}.partial"));

    let file = std::fs::File::create(&tmp_path)?;
    let buf = std::io::BufWriter::with_capacity(256 * 1024, file);

    let writer = match config.compression {
        CompressionMode::Gzip { level } => OutputWriter::Gz(ParGzWriter::new(
            buf,
            level,
            DEFAULT_BLOCK_SIZE,
            compress_pool
                .clone()
                .ok_or_else(|| Error::Pipeline("gzip thread pool missing".into()))?,
        )),
        CompressionMode::Zstd { level, threads } => {
            let mut encoder = zstd::stream::write::Encoder::new(buf, level)
                .map_err(|e| Error::Pipeline(format!("zstd encoder: {e}")))?;
            encoder
                .multithread(threads)
                .map_err(|e| Error::Pipeline(format!("zstd threads: {e}")))?;
            OutputWriter::Zstd(encoder)
        }
        CompressionMode::None => OutputWriter::Plain(FileThread::spawn(buf)?),
    };

    Ok((writer, final_path, tmp_path))
}

/// Dedicated thread pool for parallel gzip compression; `None` unless the
/// output is gzip. One sizing rule for every decode path: twice the decode
/// threads, capped at the hardware thread count.
fn make_compress_pool(config: &PipelineConfig) -> Result<Option<Arc<rayon::ThreadPool>>> {
    if !matches!(config.compression, CompressionMode::Gzip { .. }) {
        return Ok(None);
    }
    let max_hw = std::thread::available_parallelism().map_or(usize::MAX, |p| p.get());
    let compress_threads = (config.threads.max(1) * 2).min(max_hw);
    Ok(Some(Arc::new(
        rayon::ThreadPoolBuilder::new()
            .num_threads(compress_threads)
            .thread_name(|i| format!("pargz-{i}"))
            .build()
            .map_err(|e| Error::Pipeline(format!("failed to build gzip thread pool: {e}")))?,
    )))
}

// ---------------------------------------------------------------------------
// Mirror selection
// ---------------------------------------------------------------------------

/// Legacy sequencing platforms with complex read structures that sracha
/// does not support. Modern short-read (Illumina, BGISEQ, DNBSEQ, Element,
/// Ultima) and long-read (PacBio, Nanopore) platforms are allowed.
pub const UNSUPPORTED_PLATFORMS: &[&str] =
    &["LS454", "ABI_SOLID", "ION_TORRENT", "HELICOS", "CAPILLARY"];

pub fn is_unsupported_platform(platform: &str) -> bool {
    UNSUPPORTED_PLATFORMS.contains(&platform)
}

/// Where [`resolve_fallback_read_lengths`] got its answer, for logging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadLenSource {
    /// The archive's own static `col/READ_LEN/row` metadata node.
    VdbMetadata,
    /// Derived from the EUtils RunInfo `avgLength` and library layout.
    EutilsAverage,
}

/// Pick per-read lengths for an archive with no physical `READ_LEN` column.
///
/// The archive's own static read structure wins over the EUtils RunInfo
/// average. RunInfo carries only `avgLength` plus a SINGLE/PAIRED layout, so
/// it can never describe more than two reads and always splits the spot
/// evenly. That silently scrambles any run whose reads differ in length —
/// 10x-style barcode/UMI + cDNA + sample index layouts get cut at the wrong
/// offsets rather than at the submitted boundaries (issue #84). Where both
/// sources exist they agree on the total spot length, so preferring the
/// metadata only refines where the split points fall.
fn resolve_fallback_read_lengths(
    metadata_lengths: Option<Vec<u32>>,
    api_lengths: Option<&[u32]>,
) -> Option<(Vec<u32>, ReadLenSource)> {
    if let Some(lens) = metadata_lengths.filter(|v| !v.is_empty()) {
        return Some((lens, ReadLenSource::VdbMetadata));
    }
    api_lengths
        .filter(|v| !v.is_empty())
        .map(|v| (v.to_vec(), ReadLenSource::EutilsAverage))
}

/// Map a raw `sracha_vdb::Error::BlobIntegrity` from `decode_blob` into the
/// user-facing [`Error::IntegrityFailure`], attaching the accession and the
/// shared [`crate::error::BLOB_INTEGRITY_GUIDANCE`] text. Passes other errors
/// through unchanged.
fn wrap_blob_integrity(accession: &str, err: Error) -> Error {
    match err {
        Error::Vdb(sracha_vdb::Error::BlobIntegrity {
            kind,
            stored,
            computed,
        }) => Error::IntegrityFailure {
            accession: accession.to_string(),
            summary: format!(
                "per-blob {kind} mismatch during decode (stored={stored}, computed={computed}). {}",
                crate::error::BLOB_INTEGRITY_GUIDANCE,
            ),
        },
        other => other,
    }
}

/// Return the canonical `.sra.vdbcache` sidecar path if it exists on disk
/// next to `sra_path`. Both cSRA dispatch sites (`run_fastq` for local
/// files, `decode_sra` for `sracha get`) need the same probe.
fn csra_vdbcache_path(sra_path: &std::path::Path) -> Option<PathBuf> {
    let candidate = crate::vdb::csra::vdbcache_sidecar_path(sra_path);
    candidate.exists().then_some(candidate)
}

/// Validate that the blob row-id ranges on a column form a contiguous,
/// monotonic cover of the expected spot range.
///
/// Catches corrupt KDB indexes that would otherwise silently skip or
/// duplicate spots. `expected_spots` is from RunInfo when available; if
/// absent we only check internal consistency (monotonic, non-overlapping,
/// non-empty).
fn validate_blob_ranges(
    accession: &str,
    blobs: &[crate::vdb::kdb::BlobLoc],
    expected_spots: Option<u64>,
) -> Result<()> {
    if blobs.is_empty() {
        return Ok(());
    }

    let first_id = blobs[0].start_id;
    let mut prev_end: i64 = first_id;
    for (i, blob) in blobs.iter().enumerate() {
        if blob.id_range == 0 {
            // Synthetic single-blob columns (id_range=0 means "covers all
            // rows") are legal — skip range bookkeeping for those.
            continue;
        }
        if blob.start_id < prev_end {
            return Err(Error::Pipeline(format!(
                "{accession}: blob {i} start_id {} overlaps previous end {prev_end}",
                blob.start_id,
            )));
        }
        if blob.start_id > prev_end {
            return Err(Error::Pipeline(format!(
                "{accession}: blob {i} start_id {} leaves a gap from {prev_end}",
                blob.start_id,
            )));
        }
        prev_end = blob.start_id + blob.id_range as i64;
    }

    let covered = (prev_end - first_id) as u64;
    if let Some(expected) = expected_spots
        && covered != expected
    {
        return Err(Error::Pipeline(format!(
            "{accession}: blob ranges cover {covered} rows, RunInfo expects {expected}",
        )));
    }
    Ok(())
}

/// Decode VDB columns from a local SRA file, format FASTQ, and write to
/// output files.
///
/// This opens the SRA file as a KAR archive, creates a VdbCursor for the
/// SEQUENCE table, bulk-decompresses each column, and iterates through spots
/// to produce FASTQ output.
///
/// Blobs are processed in batches: raw bytes are read sequentially (I/O),
/// then all blobs in the batch are decoded in parallel via rayon, and
/// finally FASTQ output is written sequentially to preserve order.
fn decode_and_write(
    sra_path: &std::path::Path,
    accession: &str,
    config: &PipelineConfig,
    is_lite: bool,
    diag: &IntegrityDiag,
) -> Result<(u64, u64, Vec<PathBuf>)> {
    let file = std::fs::File::open(sra_path)?;
    let mut archive = KarArchive::open(std::io::BufReader::new(file))?;
    decode_and_write_archive(
        &mut archive,
        ColumnData::Local(sra_path),
        accession,
        config,
        is_lite,
        diag,
    )
}

fn decode_and_write_archive<R: std::io::Read + std::io::Seek>(
    archive: &mut KarArchive<R>,
    data: ColumnData<'_>,
    accession: &str,
    config: &PipelineConfig,
    is_lite: bool,
    diag: &IntegrityDiag,
) -> Result<(u64, u64, Vec<PathBuf>)> {
    let is_ranged = matches!(data, ColumnData::Ranged);
    // PacBio/Nanopore databases expose their CCS / consensus reads in a
    // CONSENSUS table; fasterq-dump reads it by default in preference to
    // SEQUENCE (`insp_db_type()`). Mirror that so our FASTQ matches.
    let table = if crate::vdb::cursor::archive_has_consensus_table(archive) {
        "CONSENSUS"
    } else {
        "SEQUENCE"
    };
    if table != "SEQUENCE" {
        tracing::info!("{accession}: reading reads from {table} table");
    }
    // Check platform — reject legacy platforms with complex read structures.
    //
    // This runs before the cursor opens, not after. The cursor requires a
    // physical READ column, and ABI SOLiD archives have none: colorspace
    // reads live in CSREAD/ALTCSREAD. Checking after the open meant SOLiD
    // runs died in the column probe with "SEQUENCE table not found in KAR
    // archive", telling the user their file was broken when it was merely
    // an encoding sracha declines (issue #109). The platform lives in
    // `md/cur`, which every archive carries, so asking first costs one
    // small metadata read and gives every declined platform the same
    // message.
    if let Some(platform) = crate::vdb::cursor::archive_platform(archive, table)
        && is_unsupported_platform(&platform)
    {
        return Err(Error::UnsupportedPlatform { platform });
    }

    let fastq_config = FastqConfig::from(config);
    let need_names = match fastq_config.seq_defline.as_ref() {
        None => true,
        Some(t) => {
            t.uses_spot_name()
                || (!fastq_config.fasta
                    && fastq_config
                        .qual_defline
                        .as_ref()
                        .is_some_and(|q| q.uses_spot_name()))
        }
    };
    let need_spot_group = [&fastq_config.seq_defline, &fastq_config.qual_defline]
        .into_iter()
        .flatten()
        .any(|t| t.uses_spot_group());

    let open_opts = CursorOpenOptions {
        load_quality: !fastq_config.fasta,
        load_names: need_names,
        load_read_filter: fastq_config.read_filter.is_some() || is_lite,
        load_spot_group: need_spot_group,
    };

    let mut cursor = VdbCursor::open_table_with_data(archive, data, table, &open_opts)?;

    // Detect SRA-lite from actual file: the QUALITY column is absent
    // (classic variant) or the VDB metadata carries the `SOFTWARE/delite`
    // stamp (delite-processed variant — QUALITY column is present but
    // contains only synthesized Q3/Q30 placeholder bytes that don't match
    // fasterq-dump's output). Both cases mean we should synthesize quality
    // ourselves rather than echo the stored bytes.
    let is_lite = is_lite || !cursor.has_quality() || cursor.is_sra_lite_schema();

    // Validate blob locator ranges on the authoritative (READ) column before
    // decoding: row IDs must be monotonic, non-overlapping, and — when
    // RunInfo is available — cover exactly [first_id, first_id + spots).
    // A corrupt KDB index is the only way these can fail, and the failure
    // mode is silent duplication / skipped spots, so catch it up front.
    validate_blob_ranges(
        accession,
        cursor.read_col().blobs(),
        config.run_info.as_ref().and_then(|ri| ri.spots),
    )?;

    // Spot window (`-N`/`-X`): only the blobs overlapping it are decoded.
    let spot_range = config.spot_range();
    let windowed = spot_range.is_some();

    // Load Illumina name format templates from skey index (only when deflines
    // actually emit spot names).
    let (name_templates, name_spot_starts): (Vec<Vec<u8>>, Vec<i64>) =
        if need_names && cursor.has_illumina_name_parts() {
            VdbCursor::load_name_templates(archive)
        } else {
            (Vec::new(), Vec::new())
        };

    // Native long-read names (PacBio/ONT GenericFastq runs): when there is no
    // physical NAME column and no Illumina X/Y reconstruction, the read id
    // (e.g. `m84161_.../208934487/ccs`, or an ONT UUID) lives in the skey text
    // index. Recover one name per spot so default deflines carry the native id
    // (matching fasterq-dump) instead of falling back to the spot number.
    let skey_spot_names: Option<Vec<Vec<u8>>> =
        if need_names && cursor.name_col().is_none() && !cursor.has_illumina_name_parts() {
            VdbCursor::load_skey_spot_names(archive)
        } else {
            None
        };
    if let Some(ref names) = skey_spot_names {
        tracing::info!(
            "{accession}: reconstructed {} native read names from skey index",
            names.len()
        );
    }

    // ------------------------------------------------------------------
    // Batch-parallel blob decode and FASTQ output.
    //
    // For each batch of blobs:
    //   1. Read raw bytes sequentially (disk I/O, ColumnReader is !Send).
    //   2. Decode all blobs in the batch in parallel (CPU-bound, rayon).
    //   3. Write FASTQ output sequentially (I/O, preserves order).
    // ------------------------------------------------------------------

    // Build a scoped rayon thread pool with the requested thread count.
    let num_threads = config.threads;
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .build()
        .map_err(|e| Error::Pipeline(format!("failed to build rayon thread pool: {e}")))?;

    let compress_pool = make_compress_pool(config)?;

    tracing::debug!("{accession}: using {num_threads} threads for decode");

    // Create output directory (not needed for stdout mode).
    if !config.stdout {
        std::fs::create_dir_all(config.accession_output_dir(accession))?;
    }

    // Lazily create output writers as we encounter different output slots.
    // Writers create `<name>.partial` files on disk; only after the full
    // decode + integrity checks pass do we atomically rename them to their
    // final `<name>` so consumers never see a half-written FASTQ file.
    let mut writers: HashMap<OutputSlot, OutputWriter> = HashMap::new();
    // (final_path, tmp_path). `tmp_path` is what's on disk during writing.
    let mut output_paths: Vec<(PathBuf, PathBuf)> = Vec::new();

    // For stdout mode, create a single writer up front. All output slots
    // write to this shared writer (interleaved, uncompressed).
    let mut stdout_writer: Option<OutputWriter> = if config.stdout {
        Some(OutputWriter::Stdout(std::io::BufWriter::with_capacity(
            256 * 1024,
            std::io::stdout(),
        )))
    } else {
        None
    };

    let spots_read = std::sync::atomic::AtomicU64::new(0);
    let mut reads_written: u64 = 0;
    let mut per_slot_counts: std::collections::HashMap<OutputSlot, u64> =
        std::collections::HashMap::new();

    // Capture column metadata before the batch loop. These are Copy/Clone
    // types that can be shared with rayon closures.
    let read_cs = cursor.read_col().meta().checksum_type;
    let num_blobs = cursor.read_col().blob_count();

    let has_quality = cursor.quality_col().is_some();
    let quality_blob_count = cursor.quality_col().map_or(0, |c| c.blob_count());
    let quality_cs = cursor.quality_col().map_or(0, |c| c.meta().checksum_type);

    let has_read_len = cursor.read_len_col().is_some();
    let read_len_blob_count = cursor.read_len_col().map_or(0, |c| c.blob_count());
    let read_len_cs = cursor.read_len_col().map_or(0, |c| c.meta().checksum_type);

    let has_name = cursor.name_col().is_some();
    let name_blob_count = cursor.name_col().map_or(0, |c| c.blob_count());
    let name_cs = cursor.name_col().map_or(0, |c| c.meta().checksum_type);

    let has_read_type = cursor.read_type_col().is_some();
    let read_type_blob_count = cursor.read_type_col().map_or(0, |c| c.blob_count());
    let read_type_cs = cursor.read_type_col().map_or(0, |c| c.meta().checksum_type);

    // READ_FILTER drives `--read-filter` and the SRA-lite reject quality;
    // SPOT_GROUP is only read when a defline template uses `$sg`. Neither
    // column is touched otherwise.
    let has_read_filter =
        (fastq_config.read_filter.is_some() || is_lite) && cursor.read_filter_col().is_some();
    let read_filter_cs = cursor
        .read_filter_col()
        .map_or(0, |c| c.meta().checksum_type);
    let has_spot_group = [&fastq_config.seq_defline, &fastq_config.qual_defline]
        .into_iter()
        .flatten()
        .any(|t| t.uses_spot_group())
        && cursor.spot_group_col().is_some();
    let spot_group_cs = cursor
        .spot_group_col()
        .map_or(0, |c| c.meta().checksum_type);

    let has_altread = cursor.altread_col().is_some();
    let has_illumina_name_parts = cursor.has_illumina_name_parts();
    let _altread_blob_count = cursor.altread_col().map_or(0, |c| c.blob_count());
    let altread_cs = cursor.altread_col().map_or(0, |c| c.meta().checksum_type);
    let x_blob_count = cursor.x_col().map_or(0, |c| c.blob_count());
    let x_cs = cursor.x_col().map_or(0, |c| c.meta().checksum_type);
    let y_blob_count = cursor.y_col().map_or(0, |c| c.blob_count());
    let y_cs = cursor.y_col().map_or(0, |c| c.meta().checksum_type);
    let has_name_fmt = cursor.name_fmt_col().is_some();
    let name_fmt_cs = cursor.name_fmt_col().map_or(0, |c| c.meta().checksum_type);

    let metadata_reads_per_spot = cursor.metadata_reads_per_spot();

    // For files without READ_LEN, determine the fixed spot length from
    // blob 0's page map or, for v1 blobs (no page map), the row_length
    // encoded in the blob header.
    let fixed_spot_len: Option<u32> = if !has_read_len && num_blobs > 0 {
        cursor.fetch_first_read_blob(archive)?;
        let blob0_info = &cursor.read_col().blobs()[0];
        let blob0_raw = cursor.read_col().read_raw_blob_slice(blob0_info.start_id)?;
        let blob0_id_range = blob0_info.id_range as u64;
        let decoded = decode_raw(blob0_raw, read_cs, blob0_id_range)?;
        decoded
            .page_map
            .as_ref()
            .and_then(|pm| pm.lengths.iter().copied().find(|&l| l > 0 && l <= 100_000))
            .or(decoded
                .row_length
                .map(|rl| rl as u32)
                .filter(|&l| l > 0 && l <= 100_000))
    } else {
        None
    };
    if let Some(fsl) = fixed_spot_len {
        tracing::debug!("fixed_spot_len={fsl} (from blob 0)");
    }

    // Fallback per-read lengths (from VDB metadata or the NCBI EUtils API).
    // Only used when READ_LEN column is absent. Cloned once here so rayon
    // closures can borrow it without moving the config.
    // Captured before the cursor is consumed; compared once the run ends.
    let expected_bio_bases: Option<u64> = cursor.bio_base_count();
    let expected_spots: u64 = cursor.spot_count();
    // Scoped to `table`, not always SEQUENCE — see #123. A PacBio archive's
    // SEQUENCE histogram describes raw subreads while the converter emits
    // CONSENSUS.
    let expected_quality_hist: Option<Vec<u64>> = if config.verify {
        cursor.quality_histogram().map(|h| h.to_vec())
    } else {
        None
    };

    let fallback_read_lengths: Option<Vec<u32>> = if !has_read_len {
        let picked = resolve_fallback_read_lengths(
            cursor.metadata_read_lengths(),
            config
                .run_info
                .as_ref()
                .map(|ri| ri.avg_read_len.as_slice()),
        );
        match &picked {
            Some((lens, ReadLenSource::VdbMetadata)) => tracing::debug!(
                "{accession}: no physical READ_LEN; per-read lengths {lens:?} \
                 from static VDB metadata",
            ),
            Some((lens, ReadLenSource::EutilsAverage)) => tracing::warn!(
                "{accession}: no physical READ_LEN column and no static read \
                 structure in the archive metadata; splitting each spot as \
                 {lens:?} from the NCBI EUtils average. This is a guess — if \
                 the run's reads differ in length the split points will be \
                 wrong.",
            ),
            None => {}
        }
        picked.map(|(lens, _)| lens)
    } else {
        None
    };
    // When the physical READ_TYPE column is absent (common in old
    // DDBJ submissions), read types come from schema metadata. Without
    // this fallback, pipeline defaults every read to biological (0),
    // so technical reads in runs like DRR000065 leak into the output —
    // fasterq-dump filters them (driven by the same metadata), and the
    // outputs diverge at spot count and file count.
    let fallback_read_types: Option<Vec<u8>> = if !has_read_type {
        cursor.metadata_read_types()
    } else {
        None
    };

    tracing::debug!(
        "{accession}: has_read_len={has_read_len} (blobs={read_len_blob_count}), \
         has_read_type={has_read_type} (blobs={read_type_blob_count}), \
         has_name={has_name}, has_quality={has_quality}, \
         metadata_rps={metadata_reads_per_spot:?}, fallback_read_lengths={fallback_read_lengths:?}",
    );
    tracing::debug!("{accession}: streaming decode of {num_blobs} blobs (batch-parallel)",);

    let decode_pb = if config.progress {
        Some(make_styled_pb(
            num_blobs as u64,
            "  {prefix:<30} {elapsed_precise} [{bar:40.cyan}] {pos}/{len} blobs  {per_sec}  eta {eta}",
            &format!("{}decode {accession}", order_tag(accession)),
        ))
    } else {
        None
    };

    // Number of blobs per parallel-decode batch.
    //
    // Each decoded blob holds its formatted FASTQ output in memory until the
    // writer drains it, so `batch_size` — together with `QUEUED_BATCHES` —
    // bounds peak RSS *independent of run size*. A fixed 1024-blob batch let
    // large full-quality runs (multi-MiB blob outputs) buffer tens of GiB
    // before the writer saw the first byte (issue #54: SRR36401016 used
    // 19.4 GiB at `-t 1`).
    //
    // Scale modestly with thread count so the decode pool stays busy between
    // per-batch barriers on many-core machines, but cap it so memory stays in
    // the low-GiB range. Peak formatted-output RSS is roughly
    // `(QUEUED_BATCHES + 2) * batch_size * avg_blob_output_bytes`.
    let batch_size = (num_threads * 8).clamp(64, 256);

    /// Decode batches the producer may queue ahead of the writer. One batch of
    /// slack lets the decode pool work on batch N+1 while the writer drains
    /// batch N; more than that mostly inflates RSS on large runs (issue #54).
    const QUEUED_BATCHES: usize = 1;

    // ------------------------------------------------------------------
    // Pipelined decode → write.
    //
    // A crossbeam channel decouples the decode loop (producer) from the
    // write loop (consumer).  While the writer drains batch N, the
    // decode pool is already working on batch N+1.
    // ------------------------------------------------------------------
    type FormattedBlob = (Vec<BlobSlotOutput>, u64);
    // Bounded channel gives the decode pool one batch of slack while the writer
    // drains the previous batch. Capacity is the dominant lever on formatted
    // FASTQ queued ahead of the writer — the main RSS source on large
    // full-quality runs (issue #54) — so keep it tight.
    let (batch_tx, batch_rx) =
        crossbeam_channel::bounded::<Vec<Result<FormattedBlob>>>(QUEUED_BATCHES);

    // Rebind the shared state the writer thread touches as explicit
    // `&mut` / `&` references BEFORE the scope, then the writer's `move`
    // closure captures each reference (a copy) plus `batch_rx` by value.
    // Moving the receiver into the writer is what matters: if we captured
    // it by reference, the `Receiver` would stay owned by this stack frame
    // and dropping it on writer exit would be impossible — meaning a
    // writer that returns `Err` early could not disconnect the channel,
    // and the decode loop would deadlock on a full `batch_tx.send()`
    // (see #20).
    let writers_ref = &mut writers;
    let output_paths_ref = &mut output_paths;
    let reads_written_ref = &mut reads_written;
    let per_slot_counts_ref = &mut per_slot_counts;
    let stdout_writer_ref = &mut stdout_writer;
    let spots_read_ref = &spots_read;
    let decode_pb_ref = &decode_pb;
    let write_result: Result<()> = std::thread::scope(|scope| {
        // ---- Writer thread ----
        let writer_handle = scope.spawn(move || -> Result<()> {
            let mut blob_counter: usize = 0;
            while let Ok(formatted_batches) = batch_rx.recv() {
                for result in formatted_batches {
                    let (slot_outputs, num_spots) = result?;

                    // One write_all per (slot, blob) instead of per record —
                    // orders of magnitude fewer write calls, and the Vec<u8>
                    // allocation happens at most 4× per blob, not per record.
                    for slot_out in slot_outputs {
                        let writer = if let Some(sw) = stdout_writer_ref {
                            sw
                        } else {
                            match writers_ref.entry(slot_out.slot) {
                                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                                std::collections::hash_map::Entry::Vacant(v) => {
                                    let (writer, final_path, tmp_path) =
                                        create_output_writer_for_slot(
                                            accession,
                                            slot_out.slot,
                                            config,
                                            &compress_pool,
                                        )?;
                                    output_paths_ref.push((final_path, tmp_path));
                                    v.insert(writer)
                                }
                            }
                        };

                        writer.write_owned(slot_out.bytes).map_err(Error::Io)?;
                        *reads_written_ref += slot_out.records;
                        *per_slot_counts_ref.entry(slot_out.slot).or_insert(0) += slot_out.records;
                    }

                    spots_read_ref.fetch_add(num_spots, std::sync::atomic::Ordering::Relaxed);
                    blob_counter += 1;

                    if let Some(pb) = decode_pb_ref.as_ref() {
                        pb.inc(1);
                    }

                    if blob_counter.is_multiple_of(50) || blob_counter == num_blobs {
                        tracing::debug!(
                            "{accession}: decoded {blob_counter}/{num_blobs} blobs, \
                             {} spots so far",
                            spots_read_ref.load(std::sync::atomic::Ordering::Relaxed),
                        );
                    }
                }
            }
            Ok(())
        });

        // Per-call immutable context reused across every blob decode.
        // The SEQUENCE schema always exposes a (possibly virtual) NAME column,
        // so its default deflines carry a name field; the CONSENSUS table has
        // none, so fasterq-dump omits it there.
        let decode_ctx = BlobDecodeCtx {
            run_name: accession,
            config: &fastq_config,
            diag,
            is_lite,
            read_cs,
            has_name_column: table != "CONSENSUS",
            skey_spot_names: skey_spot_names.as_deref(),
            verify_quality: expected_quality_hist.is_some(),
        };

        // ---- Decode loop (main thread) ----
        //
        // `cumulative_spots` tracks the total number of spots in blobs 0..blob_idx
        // so each batch can compute `spots_before_per_blob` deterministically
        // from blob metadata alone. Reading `spots_read` here would race with
        // the writer thread on archives with more than `batch_size`
        // blobs — the bounded channel lets the decoder queue batches ahead
        // of the writer, and the writer's fetch_add on
        // `spots_read` doesn't happen until it has processed a batch.
        // DRR045255 (3658 blobs) used to emit `spots_before=0` for batch 2
        // onwards, resetting the FASTQ defline spot number to 1.
        let (first_blob, end_blob, spots_skipped) = match spot_range {
            Some((first, last)) => blob_window(
                &cursor
                    .read_col()
                    .blobs()
                    .iter()
                    .map(|b| b.id_range)
                    .collect::<Vec<_>>(),
                first,
                last,
            ),
            None => (0, num_blobs, 0),
        };
        let mut cumulative_spots: u64 = spots_skipped;
        let mut blob_idx: usize = first_blob;
        while blob_idx < end_blob {
            if let Some(ref flag) = config.cancelled
                && flag.load(Ordering::Relaxed)
            {
                break;
            }

            let batch_end = if is_ranged {
                // On HTTP range-backed archives, size each batch to ~500k–1M
                // spots (capped at 512 blobs) so every S3 Range GET is large
                // enough to amortize latency (~15–60 MiB) while keeping RSS
                // small and allowing fast early-stop on SIGPIPE or `-X`.
                const TARGET_SPOTS_PER_REMOTE_BATCH: u64 = 1_000_000;
                const MAX_BLOBS_PER_REMOTE_BATCH: usize = 512;
                let blobs = cursor.read_col().blobs();
                let mut end = blob_idx;
                let mut acc_spots = 0u64;
                while end < end_blob && (end - blob_idx) < MAX_BLOBS_PER_REMOTE_BATCH {
                    let n = u64::from(blobs[end].id_range);
                    if end > blob_idx && acc_spots + n > TARGET_SPOTS_PER_REMOTE_BATCH {
                        break;
                    }
                    acc_spots += n;
                    end += 1;
                    if acc_spots >= TARGET_SPOTS_PER_REMOTE_BATCH {
                        break;
                    }
                }
                end.max((blob_idx + 1).min(end_blob))
            } else {
                (blob_idx + batch_size).min(end_blob)
            };

            if is_ranged && let Err(e) = cursor.fetch_batch_windows(archive, blob_idx..batch_end) {
                let _ = batch_tx.send(vec![Err(e.into())]);
                break;
            }

            let blob_id_ranges: Vec<u32> = (blob_idx..batch_end)
                .map(|bi| cursor.read_col().blobs()[bi].id_range)
                .collect();
            let (spots_before_per_blob, batch_spots) =
                spots_before_per_blob_in_batch(cumulative_spots, &blob_id_ranges);
            cumulative_spots += batch_spots;

            let formatted_batches: Vec<Result<FormattedBlob>> = pool.install(|| {
                (blob_idx..batch_end)
                    .into_par_iter()
                    .enumerate()
                    .map(|(i, bi)| {
                        let read_blob = &cursor.read_col().blobs()[bi];
                        let read_raw = cursor.read_col().read_raw_blob_slice(read_blob.start_id)?;
                        let read_id_range = read_blob.id_range as u64;
                        let read_start_id = read_blob.start_id;

                        let (q_raw, q_id_range): (&[u8], u64) =
                            if has_quality && bi < quality_blob_count {
                                let qcol = cursor.quality_col().unwrap();
                                let qblob = &qcol.blobs()[bi];
                                (
                                    qcol.read_raw_blob_slice(qblob.start_id)?,
                                    qblob.id_range as u64,
                                )
                            } else {
                                (&[], 0)
                            };

                        // READ_LEN by row id, not blob index: READ_LEN's
                        // blobs may span more rows than READ's (DRR023226:
                        // 4,726 vs 4,908 blobs), so index pairing fetches
                        // the wrong lengths and overruns the READ buffer
                        // mid-blob, dropping every spot afterward. Mirrors
                        // the ALTREAD pattern below.
                        let (rl_raw, rl_id_range, rl_start_id): (&[u8], u64, i64) = if has_read_len
                        {
                            let rlcol = cursor.read_len_col().unwrap();
                            match rlcol.find_blob(read_start_id) {
                                Some(blob) => (
                                    rlcol.read_raw_blob_slice(blob.start_id)?,
                                    blob.id_range as u64,
                                    blob.start_id,
                                ),
                                None => (&[], 0, 0),
                            }
                        } else {
                            (&[], 0, 0)
                        };

                        let (n_raw, n_id_range): (&[u8], u64) = if has_name && bi < name_blob_count
                        {
                            let ncol = cursor.name_col().unwrap();
                            let nblob = &ncol.blobs()[bi];
                            (
                                ncol.read_raw_blob_slice(nblob.start_id)?,
                                nblob.id_range as u64,
                            )
                        } else {
                            (&[], 0)
                        };

                        // READ_TYPE by row id, not blob index: its blobs can
                        // be coarser than READ's (SRR18959644 stores READ in
                        // 43,415 blobs of 1,024 rows but READ_TYPE in 21,709
                        // of 2,048), and that run's read types flip halfway
                        // through, so index pairing reads the wrong half.
                        let (rt_raw, rt_id_range, rt_start_id): (&[u8], u64, i64) = if has_read_type
                        {
                            let rtcol = cursor.read_type_col().unwrap();
                            match rtcol.find_blob(read_start_id) {
                                Some(rtblob) => (
                                    rtcol.read_raw_blob_slice(rtblob.start_id)?,
                                    rtblob.id_range as u64,
                                    rtblob.start_id,
                                ),
                                None => (&[], 0, 0),
                            }
                        } else {
                            (&[], 0, 0)
                        };

                        // READ_FILTER and SPOT_GROUP, by row id like READ_TYPE.
                        let (rf_raw, rf_id_range, rf_start_id): (&[u8], u64, i64) =
                            if has_read_filter {
                                let col = cursor.read_filter_col().unwrap();
                                match col.find_blob(read_start_id) {
                                    Some(blob) => (
                                        col.read_raw_blob_slice(blob.start_id)?,
                                        blob.id_range as u64,
                                        blob.start_id,
                                    ),
                                    None => (&[], 0, 0),
                                }
                            } else {
                                (&[], 0, 0)
                            };
                        let (sg_raw, sg_id_range, sg_start_id): (&[u8], u64, i64) =
                            if has_spot_group {
                                let col = cursor.spot_group_col().unwrap();
                                match col.find_blob(read_start_id) {
                                    Some(blob) => (
                                        col.read_raw_blob_slice(blob.start_id)?,
                                        blob.id_range as u64,
                                        blob.start_id,
                                    ),
                                    None => (&[], 0, 0),
                                }
                            } else {
                                (&[], 0, 0)
                            };

                        // ALTREAD column: 4na ambiguity mask (also triggers
                        // Illumina name reconstruction when X + Y present).
                        //
                        // ALTREAD and READ can have *different blob
                        // boundaries*. E.g. DRR035866 has READ in 51 blobs
                        // of 4096 rows each, but ALTREAD in 50 blobs of
                        // 8192 rows each. Pairing by index (`col.blobs()[bi]`)
                        // fetches the wrong ALTREAD blob for most READ
                        // blobs and yields 4na overlays at totally unrelated
                        // row positions. Look up the ALTREAD blob that
                        // actually covers READ blob `bi`'s starting row id.
                        let (alt_raw, alt_id_range, alt_start_id): (&[u8], u64, i64) =
                            if has_altread {
                                let col = cursor.altread_col().unwrap();
                                match col.find_blob(read_start_id) {
                                    Some(blob) => (
                                        col.read_raw_blob_slice(blob.start_id)?,
                                        blob.id_range as u64,
                                        blob.start_id,
                                    ),
                                    None => (&[], 0, 0),
                                }
                            } else {
                                (&[], 0, 0)
                            };
                        let (xr, xi): (&[u8], u64) = if has_illumina_name_parts && bi < x_blob_count
                        {
                            let col = cursor.x_col().unwrap();
                            let blob = &col.blobs()[bi];
                            (
                                col.read_raw_blob_slice(blob.start_id)?,
                                blob.id_range as u64,
                            )
                        } else {
                            (&[], 0)
                        };
                        let (yr, yi): (&[u8], u64) = if has_illumina_name_parts && bi < y_blob_count
                        {
                            let col = cursor.y_col().unwrap();
                            let blob = &col.blobs()[bi];
                            (
                                col.read_raw_blob_slice(blob.start_id)?,
                                blob.id_range as u64,
                            )
                        } else {
                            (&[], 0)
                        };
                        // NAME_FMT by row id — its blob layout doesn't
                        // necessarily align 1:1 with READ's, similar to
                        // ALTREAD.
                        let (nfr, nfi): (&[u8], u64) = if has_name_fmt {
                            let col = cursor.name_fmt_col().unwrap();
                            match col.find_blob(read_start_id) {
                                Some(blob) => (
                                    col.read_raw_blob_slice(blob.start_id)?,
                                    blob.id_range as u64,
                                ),
                                None => (&[], 0),
                            }
                        } else {
                            (&[], 0)
                        };

                        let raw = RawBlobData {
                            read_raw,
                            read_id_range,
                            read_start_id,
                            quality_raw: q_raw,
                            quality_id_range: q_id_range,
                            quality_cs,
                            read_len_raw: rl_raw,
                            read_len_id_range: rl_id_range,
                            read_len_start_id: rl_start_id,
                            read_len_cs,
                            name_raw: n_raw,
                            name_id_range: n_id_range,
                            name_cs,
                            read_type_raw: rt_raw,
                            read_type_id_range: rt_id_range,
                            read_type_start_id: rt_start_id,
                            read_type_cs,
                            read_filter_raw: rf_raw,
                            read_filter_id_range: rf_id_range,
                            read_filter_start_id: rf_start_id,
                            read_filter_cs,
                            has_read_filter,
                            spot_group_raw: sg_raw,
                            spot_group_id_range: sg_id_range,
                            spot_group_start_id: sg_start_id,
                            spot_group_cs,
                            has_spot_group,
                            altread_raw: alt_raw,
                            altread_id_range: alt_id_range,
                            altread_start_id: alt_start_id,
                            altread_cs,
                            has_altread,
                            x_raw: xr,
                            x_id_range: xi,
                            x_cs,
                            y_raw: yr,
                            y_id_range: yi,
                            y_cs,
                            has_illumina_name_parts,
                            name_templates: &name_templates,
                            name_spot_starts: &name_spot_starts,
                            name_fmt_raw: nfr,
                            name_fmt_id_range: nfi,
                            name_fmt_cs,
                            has_name_fmt,
                            has_read_len,
                            has_name,
                            has_read_type,
                            metadata_reads_per_spot,
                            fixed_spot_len,
                            fallback_read_lengths: fallback_read_lengths.as_deref(),
                            fallback_read_types: fallback_read_types.as_deref(),
                        };

                        decode_blob_to_fastq(&raw, &decode_ctx, bi, spots_before_per_blob[i])
                    })
                    .collect()
            });

            // Send to writer thread (blocks if writer is behind by 2 batches).
            if batch_tx.send(formatted_batches).is_err() {
                break; // Writer thread exited (error) — rx is dropped
                // because the writer closure captured it by value (move).
            }

            blob_idx = batch_end;
        }

        // Signal writer we're done, then wait for it.
        drop(batch_tx);
        writer_handle.join().unwrap()
    });

    let tmp_paths: Vec<PathBuf> = output_paths.iter().map(|(_, t)| t.clone()).collect();
    let final_paths: Vec<PathBuf> = output_paths.iter().map(|(f, _)| f.clone()).collect();

    write_result?;

    // If cancelled, drop writers without finalizing and return Cancelled
    // with the list of partial output files so the caller can delete them.
    if let Some(ref flag) = config.cancelled
        && flag.load(Ordering::Relaxed)
    {
        if let Some(pb) = decode_pb {
            pb.finish_and_clear();
        }
        drop(writers);
        return Err(Error::Cancelled {
            output_files: tmp_paths,
        });
    }

    if let Some(pb) = decode_pb {
        pb.finish_and_clear();
    }

    let total_spots = spots_read.load(Ordering::Relaxed);
    tracing::debug!(
        "{accession}: streaming decode complete -- {total_spots} spots, {reads_written} reads written",
    );

    // Reconcile against RunInfo if available. Filters (skip_technical, min_read_len)
    // operate on reads within a spot, not on spots themselves, so every spot should
    // still be traversed.
    if let Some(expected) = config.run_info.as_ref().and_then(|ri| ri.spots)
        && !windowed
        && expected != total_spots
    {
        // Don't rename partials into place if the spot count is wrong —
        // leave the `.partial` files so the user can inspect them but so
        // that no tool sees a superficially-complete FASTQ.
        return Err(Error::SpotCountMismatch {
            accession: accession.to_string(),
            expected,
            actual: total_spots,
        });
    }

    // Paired-split invariant: every record routed to Read1 should have a
    // mate in Read2. This cannot drift by construction (both are emitted
    // in the same iteration of decode_blob_to_fastq), but a mismatch would
    // indicate a filter/routing bug and must not ship silently.
    let r1 = per_slot_counts
        .get(&OutputSlot::Read1)
        .copied()
        .unwrap_or(0);
    let r2 = per_slot_counts
        .get(&OutputSlot::Read2)
        .copied()
        .unwrap_or(0);
    if r1 != r2 {
        diag.paired_spot_violations
            .fetch_add(r1.abs_diff(r2), std::sync::atomic::Ordering::Relaxed);
        tracing::warn!(
            "{accession}: Read1 count ({r1}) != Read2 count ({r2}) — paired-split invariant violated",
        );
    }

    // Finish all writers.
    if let Some(sw) = stdout_writer {
        sw.finish().map_err(Error::Io)?;
    }
    for (_, writer) in writers {
        writer.finish().map_err(Error::Io)?;
    }

    // Atomic promotion: rename each `.partial` to its final name. Do this
    // last so a crash mid-decode leaves `.partial` files rather than a
    // truncated FASTQ that looks valid to downstream tools.
    if !config.stdout {
        for (final_path, tmp_path) in &output_paths {
            std::fs::rename(tmp_path, final_path).map_err(Error::Io)?;
        }
    }

    // The one check anchored outside the decode. The loader recorded how many
    // biological bases this run holds, so a conversion that quietly emits a
    // fraction of them is visible even when every internal stream agrees with
    // every other — #118 lost exactly half of five runs that way, with static
    // READ_LEN and the decoded buffer in perfect agreement at 50 of 100 bases
    // per spot.
    if let Some(expected) = expected_bio_bases.filter(|&n| n > 0 && !windowed) {
        let seen = diag.bio_bases_seen.load(Ordering::Relaxed);
        if seen != expected {
            diag.base_count_mismatch.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                "{accession}: decoded {seen} biological bases but the archive \
                 records {expected} (STATS/TABLE/BIO_BASE_COUNT)",
            );
        }
    }

    // Quality *values*, under `--verify`. Everything above — and every check
    // added in #115, #117, #119, #121, #122 — compares lengths or totals: a
    // decode producing the right number of plausible quality bytes at the
    // wrong values passes all of them. `STATS/QUALITY` is the loader's own
    // per-value tally, so comparing against it exercises the whole quality
    // path rather than its size.
    //
    // Skipped when the decoder synthesized quality instead of reading it
    // (`--fasta`, SRA-Lite, all-zero blobs) or when it already fell back
    // per spot (`quality_overruns`). In those cases the emitted bytes are
    // deliberately not the stored ones, so the histogram would disagree by
    // design — and a check that fires when nothing is wrong teaches people to
    // pass `--no-strict`.
    if let Some(expected_hist) = expected_quality_hist.as_deref().filter(|_| !windowed) {
        let synthesized = diag.all_zero_quality_blobs.load(Ordering::Relaxed) != 0
            || diag.quality_overruns.load(Ordering::Relaxed) != 0;
        if config.fasta || is_lite || synthesized {
            tracing::debug!(
                "{accession}: STATS/QUALITY comparison skipped (quality synthesized rather \
                 than decoded)",
            );
        } else if diag.quality_histogram.total() == 0 {
            tracing::debug!("{accession}: no quality decoded; STATS/QUALITY comparison skipped");
        } else {
            let seen_hist = diag.quality_histogram.snapshot();
            let differing = seen_hist
                .iter()
                .zip(expected_hist.iter())
                .filter(|(a, b)| a != b)
                .count() as u64;
            if differing != 0 {
                diag.quality_histogram_mismatch
                    .fetch_add(differing, Ordering::Relaxed);
                let worst: Vec<String> = seen_hist
                    .iter()
                    .zip(expected_hist.iter())
                    .enumerate()
                    .filter(|(_, (a, b))| a != b)
                    .take(8)
                    .map(|(q, (a, b))| format!("Q{q}: decoded {a}, recorded {b}"))
                    .collect();
                tracing::warn!(
                    "{accession}: decoded quality values disagree with the archive's \
                     STATS/QUALITY histogram in {differing} of {} bins ({} bytes decoded, \
                     {} recorded) — the quality written does not match what the loader \
                     stored. First differences: {}",
                    QUALITY_HISTOGRAM_BINS,
                    diag.quality_histogram.total(),
                    expected_hist.iter().sum::<u64>(),
                    worst.join("; "),
                );
            }
        }
    }

    // Spot count is the other half of the external anchor. `BIO_BASE_COUNT`
    // cannot see a run that emits the right total bases across the wrong
    // number of spots — issue #22 was exactly that. `sracha validate` has
    // always compared these; the conversion path never did.
    if expected_spots > 0 && !windowed && total_spots != expected_spots {
        diag.spot_count_mismatch.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            "{accession}: decoded {total_spots} spots but the SEQUENCE table \
             holds {expected_spots} rows",
        );
    }

    Ok((total_spots, reads_written, final_paths))
}

/// Statistics from a completed fastq conversion (no download).
pub struct FastqStats {
    /// The accession/label used in FASTQ deflines.
    pub accession: String,
    /// Number of spots (rows) read from the SRA file.
    pub spots_read: u64,
    /// Number of FASTQ reads written (after filtering).
    pub reads_written: u64,
    /// Paths of all output files created.
    pub output_files: Vec<PathBuf>,
    /// Data-integrity counters captured during decode.
    pub integrity: Arc<IntegrityDiag>,
}

/// Decode one local SRA file, choosing the cSRA or plain decoder and mapping
/// archive-shape errors to user-facing ones. Shared by [`run_fastq`] and
/// [`decode_sra`] so the two entry points cannot drift apart.
///
/// Returns `(spots_read, reads_written, output_files)`. `Error::Cancelled`
/// passes through untouched so callers can clean up.
fn decode_any(
    sra_path: &std::path::Path,
    acc: &str,
    config: &PipelineConfig,
    is_lite: bool,
    diag: &Arc<IntegrityDiag>,
) -> Result<(u64, u64, Vec<PathBuf>)> {
    // Reference-compressed cSRA (bases in PRIMARY_ALIGNMENT + REFERENCE rather
    // than a physical SEQUENCE.READ) can't decode through the regular
    // VdbCursor; route it through CsraCursor's splice.
    if let Some((first, last)) = config.spot_range()
        && first > last
    {
        return Err(Error::Pipeline(format!(
            "{acc}: --min-spot-id ({first}) is greater than --max-spot-id ({last})"
        )));
    }
    let vdbcache = csra_vdbcache_path(sra_path);
    let decoded = if crate::vdb::csra::looks_like_decodable_csra(sra_path, vdbcache.as_deref())
        .unwrap_or(false)
    {
        if config.spot_range().is_some() {
            return Err(Error::Pipeline(format!(
                "{acc}: --min-spot-id/--max-spot-id are not supported for \
                 reference-compressed (cSRA) runs"
            )));
        }
        run_fastq_csra(sra_path, acc, config, vdbcache.as_deref())
            .map(|s| (s.spots_read, s.reads_written, s.output_files))
    } else {
        decode_and_write(sra_path, acc, config, is_lite, diag)
    };
    match decoded {
        // An unsupported archive shape: most commonly an aligned /
        // reference-compressed cSRA whose PRIMARY_ALIGNMENT + REFERENCE tables
        // live in an undownloaded .vdbcache. sracha can't emit correct FASTQ
        // for these; surface CsraUnsupported so the CLI can offer ENA's FASTQ
        // mirror instead of a dead-end decode error.
        Err(Error::Vdb(sracha_vdb::Error::UnsupportedFormat { format, hint })) => {
            Err(Error::CsraUnsupported {
                accession: acc.to_string(),
                message: format!("{format} \u{2014} {hint}"),
            })
        }
        Err(e) => Err(wrap_blob_integrity(acc, e)),
        ok => ok,
    }
}

/// Text of the "paired layout requested on a single-end run" warning, or
/// `None` when it does not apply.
///
/// Every spot produced exactly one read, so split-3 collapses to
/// `{accession}.fastq` (no `_1`/`_2`) and interleaved has nothing to
/// interleave. This is the common shape for long-read platforms and
/// single-end Illumina; users usually didn't realize the layout.
fn single_end_warning(
    acc: &str,
    config: &PipelineConfig,
    spots_read: u64,
    reads_written: u64,
) -> Option<String> {
    if spots_read == 0
        || reads_written != spots_read
        || !matches!(
            config.split_mode,
            SplitMode::Split3 | SplitMode::Interleaved
        )
    {
        return None;
    }
    let requested = match config.split_mode {
        SplitMode::Interleaved => "interleaved",
        _ => "split-3",
    };
    Some(format!(
        "warning: {acc}: --split {requested} requested but run is single-end \
         ({spots_read} spots, 1 read each); output is a single file \u{2014} \
         use --split split-spot to make this explicit"
    ))
}

/// Post-decode steps shared by [`run_fastq`] and [`decode_sra`]: the
/// single-end warning, the `sracha-stats.jsonl` line, and the strict
/// integrity gate.
#[allow(clippy::too_many_arguments)]
fn finish_decode(
    acc: &str,
    config: &PipelineConfig,
    spots_read: u64,
    reads_written: u64,
    output_files: &[PathBuf],
    diag: &Arc<IntegrityDiag>,
    sra_md5: Option<&str>,
    sra_size: u64,
) -> Result<()> {
    if let Some(msg) = single_end_warning(acc, config, spots_read, reads_written) {
        crate::status!("{msg}");
    }

    // One JSONL line per accession (passing or failing) in the shared
    // `sracha-stats.jsonl`: a single grep-able audit log for a BioProject run.
    if !config.stdout
        && let Err(e) = write_stats_file(StatsEntry {
            output_dir: &config.output_dir,
            accession: acc,
            spots_read,
            reads_written,
            sra_md5,
            sra_size,
            output_files,
            diag,
        })
    {
        tracing::warn!("{acc}: failed to append to sracha-stats.jsonl: {e}");
    }

    if diag.any() {
        let summary = diag.summary();
        if config.strict && diag.any_strict_fatal() {
            return Err(Error::IntegrityFailure {
                accession: acc.to_string(),
                summary,
            });
        }
        tracing::warn!("{acc}: integrity counters non-zero \u{2014} {summary}");
    }
    Ok(())
}

/// Convert a local SRA file to FASTQ without downloading.
///
/// Opens the SRA file as a KAR archive, creates a VdbCursor, decodes VDB
/// blobs, and writes FASTQ output. The `accession` is used for FASTQ
/// defline naming; if `None`, the filename stem is used.
pub fn run_fastq(
    sra_path: &std::path::Path,
    accession: Option<&str>,
    config: &PipelineConfig,
) -> Result<FastqStats> {
    let acc = accession.map(String::from).unwrap_or_else(|| {
        sra_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("unknown")
            .to_string()
    });

    let diag = Arc::new(IntegrityDiag::default());
    // Detect SRA-lite by checking if the quality column is absent: `false`
    // here, and `decode_and_write` handles absence via `sra_lite_quality`.
    let (spots_read, reads_written, output_files) =
        decode_any(sra_path, &acc, config, false, &diag)?;
    finish_decode(
        &acc,
        config,
        spots_read,
        reads_written,
        &output_files,
        &diag,
        None,
        0,
    )?;

    Ok(FastqStats {
        accession: acc,
        spots_read,
        reads_written,
        output_files,
        integrity: diag,
    })
}

/// The share of a run's spots that `config`'s window selects, when `get`
/// should read that window over HTTP range requests instead of downloading the
/// archive. `None` means download as usual.
///
/// Streaming needs a bounded window (`-X`) and nothing that wants the archive
/// on disk. Converting a whole run this way is slower than downloading it, so
/// windows covering more than half of a run download too. A run whose spot
/// count is unknown streams, and counts as `1.0` for size estimates.
pub fn window_stream_share(config: &PipelineConfig, total_spots: Option<u64>) -> Option<f64> {
    let last = config.max_spot_id?;
    if config.keep_sra || config.metadata.is_some() {
        return None;
    }
    let first = config.min_spot_id.unwrap_or(1).max(1);
    let Some(total) = total_spots.filter(|&n| n > 0) else {
        return Some(1.0);
    };
    let spots = last.min(total).saturating_sub(first - 1);
    let share = spots as f64 / total as f64;
    (share <= 0.5).then_some(share)
}

/// `get`'s counterpart to [`download_sra`] + [`decode_sra`] for a spot window:
/// stream the covering blobs from the preferred mirror and write the outputs.
///
/// Skips runs whose completion marker still matches, and writes one after a
/// successful decode. The archive is never stored, so it is not MD5-checked.
///
/// Blocking, like [`run_fastq_remote`].
pub fn stream_window(
    resolved: &ResolvedAccession,
    config: &PipelineConfig,
) -> Result<PipelineStats> {
    let accession = &resolved.accession;
    let acc_dir = config.accession_output_dir(accession);
    let sra_size = resolved.sra_file.size;

    if !config.force
        && !config.stdout
        && let Some(output_files) = check_completion_marker(&acc_dir, accession, config, sra_size)
    {
        return Ok(PipelineStats {
            accession: accession.clone(),
            spots_read: 0,
            reads_written: 0,
            bytes_transferred: 0,
            total_sra_size: sra_size,
            output_files,
            integrity: Arc::new(IntegrityDiag::default()),
        });
    }

    let url = &resolved
        .sra_file
        .preferred_mirror()
        .ok_or_else(|| Error::Pipeline(format!("{accession}: no download mirror")))?
        .url;
    let (stats, transfer, _) = match run_fastq_remote(url, accession, config) {
        Ok(v) => v,
        Err(Error::Cancelled { output_files }) => {
            for path in &output_files {
                let _ = std::fs::remove_file(path);
            }
            return Err(Error::Cancelled { output_files });
        }
        Err(e) => return Err(e),
    };

    if !config.stdout
        && let Err(e) = write_completion_marker(
            &acc_dir,
            accession,
            None,
            sra_size,
            config,
            &stats.output_files,
        )
    {
        tracing::warn!("{accession}: failed to write completion marker: {e}");
    }

    Ok(PipelineStats {
        accession: accession.clone(),
        spots_read: stats.spots_read,
        reads_written: stats.reads_written,
        bytes_transferred: transfer.bytes_fetched(),
        total_sra_size: sra_size,
        output_files: stats.output_files,
        integrity: stats.integrity,
    })
}

/// [`stream_window`], downloading and decoding the whole archive when
/// streaming fails for a reason a local decode might not share.
///
/// `preflight` receives the streaming error before anything is downloaded;
/// size estimates made for the window do not cover the archive, so the caller
/// re-checks them there and returns `Err` to refuse the download. No fallback
/// under `--stdout`, where records already written can't be taken back.
pub async fn stream_window_or_download(
    resolved: &ResolvedAccession,
    config: &PipelineConfig,
    preflight: impl FnOnce(&Error) -> Result<()>,
) -> Result<PipelineStats> {
    let err = match tokio::task::block_in_place(|| stream_window(resolved, config)) {
        Ok(stats) => return Ok(stats),
        Err(e) => e,
    };
    if config.stdout
        || matches!(
            err,
            Error::Cancelled { .. }
                | Error::CsraUnsupported { .. }
                | Error::UnsupportedPlatform { .. }
        )
    {
        return Err(err);
    }
    preflight(&err)?;
    run_get(resolved, config).await
}

/// Convert a remote SRA archive directly to FASTQ over HTTP byte-range
/// requests without downloading the full `.sra` file.
///
/// Reads only the KAR header/TOC, column indexes, and the blobs covering
/// `config.spot_range()` (or streams batch-by-batch when unbounded, stopping
/// early on downstream `BrokenPipe`/`SIGPIPE`). Returns `(FastqStats,
/// TransferStats, archive_size_bytes)`.
///
/// Blocking — call from `tokio::task::spawn_blocking` inside async contexts.
pub fn run_fastq_remote(
    url: &str,
    accession: &str,
    config: &PipelineConfig,
) -> Result<(FastqStats, crate::remote::TransferStats, u64)> {
    let acc = accession.to_string();

    if let Some((first, last)) = config.spot_range()
        && first > last
    {
        return Err(Error::Pipeline(format!(
            "{acc}: --min-spot-id ({first}) is greater than --max-spot-id ({last})"
        )));
    }

    let transfer = crate::remote::TransferStats::default();
    let reader =
        crate::remote::HttpRangeReader::with_stats(url, transfer.clone()).map_err(Error::Io)?;
    let archive_size = reader.len();
    let mut archive = KarArchive::open(reader)?;

    let diag = Arc::new(IntegrityDiag::default());
    let decoded =
        decode_and_write_archive(&mut archive, ColumnData::Ranged, &acc, config, false, &diag);
    let (spots_read, reads_written, output_files) = match decoded {
        // The VDB hint points at `sracha fastq`, which is what the caller is
        // already running; only a downloaded file takes the cSRA path.
        Err(Error::Vdb(sracha_vdb::Error::UnsupportedFormat { format, .. })) => {
            return Err(Error::CsraUnsupported {
                message: format!(
                    "{format}. --min-spot-id/--max-spot-id are not supported for \
                     reference-compressed (cSRA) runs"
                ),
                accession: acc,
            });
        }
        Err(e) => return Err(wrap_blob_integrity(&acc, e)),
        Ok(v) => v,
    };

    finish_decode(
        &acc,
        config,
        spots_read,
        reads_written,
        &output_files,
        &diag,
        None,
        archive_size,
    )?;

    Ok((
        FastqStats {
            accession: acc,
            spots_read,
            reads_written,
            output_files,
            integrity: diag,
        },
        transfer,
        archive_size,
    ))
}

/// Blobs overlapping the 1-based inclusive spot window `first..=last`.
///
/// `id_ranges` is each blob's row count in order. Returns
/// `(first_blob, end_blob_exclusive, spots_before_first_blob)`; when the
/// window lies past the last row, `first_blob == end_blob`.
pub(crate) fn blob_window(id_ranges: &[u32], first: u64, last: u64) -> (usize, usize, u64) {
    if first > last {
        return (0, 0, 0);
    }
    let mut before = 0u64;
    let mut start: Option<(usize, u64)> = None;
    let mut end = id_ranges.len();
    for (i, &n) in id_ranges.iter().enumerate() {
        let lo = before + 1;
        let hi = before + n as u64;
        if start.is_none() && hi >= first {
            start = Some((i, before));
        }
        if lo > last {
            end = i;
            break;
        }
        before = hi;
    }
    match start {
        Some((s, b)) if s < end => (s, end, b),
        _ => (end, end, before),
    }
}

/// Compute the `spots_before` offset for each blob in a single decode
/// batch, given the cumulative spot count before the batch and the
/// batch's per-blob `id_range`s. Returns `(per_blob, total_spots_in_batch)`.
///
/// Extracted so the race-free accumulation pattern can be pinned with a
/// unit test without needing the 246 MiB DRR045255 fixture.
pub(crate) fn spots_before_per_blob_in_batch(
    cumulative_before_batch: u64,
    blob_id_ranges: &[u32],
) -> (Vec<u64>, u64) {
    let mut out = Vec::with_capacity(blob_id_ranges.len());
    let mut cum = cumulative_before_batch;
    for &id_range in blob_id_ranges {
        out.push(cum);
        cum += u64::from(id_range);
    }
    (out, cum - cumulative_before_batch)
}

#[cfg(test)]
mod batch_spots_tests {
    use super::{blob_window, spots_before_per_blob_in_batch};

    #[test]
    fn blob_window_picks_overlapping_blobs() {
        // Blobs cover spots 1-100, 101-300, 301-350.
        let r = [100u32, 200, 50];
        assert_eq!(blob_window(&r, 1, u64::MAX), (0, 3, 0));
        assert_eq!(blob_window(&r, 1, 100), (0, 1, 0));
        assert_eq!(blob_window(&r, 100, 101), (0, 2, 0));
        assert_eq!(blob_window(&r, 101, 300), (1, 2, 100));
        assert_eq!(blob_window(&r, 150, 320), (1, 3, 100));
        assert_eq!(blob_window(&r, 350, 999), (2, 3, 300));
    }

    #[test]
    fn blob_window_past_end_or_inverted_is_empty() {
        let r = [100u32, 200];
        let (s, e, _) = blob_window(&r, 301, 400);
        assert_eq!(s, e);
        let (s, e, _) = blob_window(&r, 50, 10);
        assert_eq!(s, e);
        let (s, e, _) = blob_window(&[], 1, 10);
        assert_eq!(s, e);
    }

    #[test]
    fn single_batch_starts_at_zero() {
        let (per_blob, total) = spots_before_per_blob_in_batch(0, &[100, 200, 50]);
        assert_eq!(per_blob, vec![0, 100, 300]);
        assert_eq!(total, 350);
    }

    #[test]
    fn second_batch_continues_from_cumulative() {
        // Regression for the multi-batch decode race: batch 2's per-blob
        // offsets must pick up from the running total at the end of
        // batch 1, not from a stale `spots_read` atomic that the writer
        // thread hadn't yet updated via `fetch_add`.
        let batch1_blobs: Vec<u32> = vec![1024; 1024];
        let (_, batch1_total) = spots_before_per_blob_in_batch(0, &batch1_blobs);
        assert_eq!(batch1_total, 1_048_576);

        let batch2_blobs: Vec<u32> = vec![1024, 1024, 1024];
        let (batch2, _) = spots_before_per_blob_in_batch(batch1_total, &batch2_blobs);
        // Pre-fix bug: batch2 would have started at 0 → [0, 1024, 2048].
        assert_eq!(batch2, vec![1_048_576, 1_049_600, 1_050_624]);
    }

    #[test]
    fn variable_blob_sizes_accumulate_precisely() {
        // DRR045255 had a 1032-row blob near spot 1 048 577. Mixing
        // blob sizes across batches still needs the right offset.
        let (_, b1) = spots_before_per_blob_in_batch(0, &vec![1024; 1023]);
        let (b2, _) = spots_before_per_blob_in_batch(b1, &[1032, 1024, 1024]);
        assert_eq!(b1, 1023 * 1024);
        assert_eq!(b2[0], 1_047_552);
        assert_eq!(b2[1], 1_048_584);
        assert_eq!(b2[2], 1_049_608);
    }

    #[test]
    fn empty_batch_returns_zero_total() {
        let (per_blob, total) = spots_before_per_blob_in_batch(1_000, &[]);
        assert!(per_blob.is_empty());
        assert_eq!(total, 0);
    }
}

/// cSRA decode path — drives `CsraCursor` through the same FASTQ writer
/// infrastructure (split modes, compression, stdout) as the regular
/// pipeline, so all of `PipelineConfig` honours through.
fn run_fastq_csra(
    sra_path: &std::path::Path,
    acc: &str,
    config: &PipelineConfig,
    vdbcache_path: Option<&std::path::Path>,
) -> Result<FastqStats> {
    use crate::fastq::{FastqConfig, OutputSlot, SlotBufs, SpotParts};
    use crate::vdb::csra::{CsraCursor, SpotBatch};
    use crate::vdb::kar::KarArchive;
    use crate::vdb::restore::fourna_to_ascii_in_place;

    // External reference objects, opened once and shared by every decode
    // worker: the mmaps are immutable, and each worker gets its own blob
    // caches via `RefSeqReaders`. `config.refseq_paths` is populated by
    // `refseq::prepare_external_refseqs` before decode starts.
    let refseqs: Option<Arc<crate::vdb::refseq::RefSeqStore>> = if config.refseq_paths.is_empty() {
        None
    } else {
        Some(Arc::new(crate::vdb::refseq::RefSeqStore::open(
            &config.refseq_paths,
        )?))
    };

    let file = std::fs::File::open(sra_path)?;
    let mut archive = KarArchive::open(std::io::BufReader::new(file))?;
    // Read the REFERENCE chunk layout once for the whole accession. Workers
    // build a cursor per chunk, so anything archive-sized has to be hoisted
    // out of that path or it dominates the decode.
    let shared = crate::vdb::csra::CsraShared {
        refseqs,
        reference: crate::vdb::reference::ReferenceLayout::open(&mut archive, sra_path)?
            .map(Arc::new),
        // Read the barcode columns only when a defline template asks for them.
        linkage_group: [&config.seq_defline, &config.qual_defline]
            .into_iter()
            .flatten()
            .any(|t| t.uses_linkage_group()),
        read_filter: config.read_filter.is_some(),
        // Skip decompressing SEQUENCE.QUALITY entirely for FASTA output.
        skip_quality: config.fasta,
    };
    // Open the vdbcache sidecar when present. Each decode worker opens
    // its own copy below (mmap/file handles are not Send across rayon
    // threads), so the top-level one is only used for the SEQUENCE
    // open/row_count probe.
    let mut vdbcache_archive = match vdbcache_path {
        Some(p) => Some(KarArchive::open(std::io::BufReader::new(
            std::fs::File::open(p)?,
        ))?),
        None => None,
    };
    let csra = {
        let vdbcache_for_open: Option<(&mut KarArchive<_>, &std::path::Path)> =
            match (&mut vdbcache_archive, vdbcache_path) {
                (Some(a), Some(p)) => Some((a, p)),
                _ => None,
            };
        match CsraCursor::open_with_shared(&mut archive, sra_path, vdbcache_for_open, Some(&shared))
        {
            Ok(c) => c,
            // Known-unsupported cSRA shape (external refseq, static READ_LEN).
            // Surface a distinct error carrying the accession so the CLI can
            // check ENA for a FASTQ mirror rather than reporting a decode bug.
            Err(sracha_vdb::Error::CsraUnsupported(message)) => {
                return Err(Error::CsraUnsupported {
                    accession: acc.to_string(),
                    message,
                });
            }
            Err(e) => return Err(e.into()),
        }
    };

    let fastq_config = FastqConfig::from(config);

    if !config.stdout {
        std::fs::create_dir_all(config.accession_output_dir(acc))?;
    }

    let mut writers: HashMap<OutputSlot, OutputWriter> = HashMap::new();
    let mut output_paths: Vec<(PathBuf, PathBuf)> = Vec::new();
    let mut stdout_writer: Option<OutputWriter> = if config.stdout {
        Some(OutputWriter::Stdout(std::io::BufWriter::with_capacity(
            256 * 1024,
            std::io::stdout(),
        )))
    } else {
        None
    };

    // Gzip pool reused across slot writers; same sizing as the plain path.
    let compress_pool = make_compress_pool(config)?;

    // Partition the spot range into chunks of CHUNK_SIZE for parallel
    // decode. Each rayon worker opens its own CsraCursor (mmap is cheap;
    // actual I/O happens on-demand), decodes its spot range, returns a
    // per-slot byte buffer. Main thread writes chunks in order to the
    // shared writers, preserving spot order across all outputs.
    //
    // Opening CsraCursor inside rayon workers means we don't need to
    // share the top-level one; drop it here to release its file handle
    // and avoid the small double-open cost on single-threaded paths.
    let table_rows = csra.row_count();
    let mut total_spots = table_rows;
    // Diagnostic: cap the decode so a measurement run takes a minute
    // instead of an hour. Unset in normal use.
    if let Ok(v) = std::env::var("SRACHA_MAX_SPOTS")
        && let Ok(n) = v.parse::<u64>()
    {
        total_spots = total_spots.min(n);
    }
    let first_row = csra.first_row();
    drop(csra);
    drop(archive);

    // Chunk size picked to (a) give batch-sorted PRIMARY_ALIGNMENT / RefSeq
    // lookups enough reads per chunk that each alignment and reference blob
    // is decoded about once rather than randomly thrashed, and (b) give
    // rayon enough chunks to load-balance across all threads. A chunk's
    // decode buffers and its formatted output both scale with its spot
    // count (tens of MB at the cap for paired 2x150 FASTQ), so peak memory
    // is roughly `(2 * threads + 2)` chunks of output plus one `SpotBatch`
    // per worker; see the writer channel below.
    let num_threads = config.threads.max(1);
    let chunk_size: u64 = {
        let target_chunks = (num_threads as u64) * 8;
        let raw = total_spots.div_ceil(target_chunks.max(1));
        raw.clamp(32, 65_536)
    };
    let mut spots_read = 0u64;
    let mut reads_written = 0u64;

    // When there's only one thread or the archive is tiny, skip the
    // parallel path — each worker carries ~20 mmap setups of overhead.
    let use_parallel = num_threads > 1 && total_spots >= chunk_size * 2;

    let chunks: Vec<(i64, i64)> = {
        let mut out = Vec::new();
        let mut start = first_row;
        let end = first_row + total_spots as i64;
        while start < end {
            let chunk_end = (start + chunk_size as i64).min(end);
            out.push((start, chunk_end));
            start = chunk_end;
        }
        out
    };

    // Decode each chunk. The worker returns an ordered Vec of
    // (slot, record-bytes, record-count) so the writer stays sequential.
    type SlotChunk = (OutputSlot, Vec<u8>, u64);
    let diag = Arc::new(IntegrityDiag::default());
    let is_cancelled = || {
        config
            .cancelled
            .as_ref()
            .is_some_and(|f| f.load(Ordering::Relaxed))
    };
    // The cursor (and its decoded-blob caches) lives in `cursor_slot` so a
    // worker reuses it across chunks instead of starting cold every <=1024
    // spots.
    //
    // Opens are serialized: each one maps ~20 columns, and eight workers
    // doing that at once contend on the process's mmap lock (and against the
    // page faults of workers that already started), which cost seconds of
    // system time at startup.
    let cursor_open_lock = std::sync::Mutex::new(());
    let decode_chunk = |worker_state: &mut (Option<CsraCursor>, SpotBatch),
                        start: i64,
                        end: i64|
     -> Result<Vec<SlotChunk>> {
        let (cursor_slot, batch) = worker_state;
        if cursor_slot.is_none() {
            let _open = cursor_open_lock.lock().unwrap_or_else(|p| p.into_inner());
            let file = std::fs::File::open(sra_path)?;
            let mut archive = KarArchive::open(std::io::BufReader::new(file))?;
            let mut cache_archive = match vdbcache_path {
                Some(p) => Some(KarArchive::open(std::io::BufReader::new(
                    std::fs::File::open(p)?,
                ))?),
                None => None,
            };
            let cache_opt: Option<(&mut KarArchive<_>, &std::path::Path)> =
                match (&mut cache_archive, vdbcache_path) {
                    (Some(a), Some(p)) => Some((a, p)),
                    _ => None,
                };
            *cursor_slot = Some(CsraCursor::open_with_shared(
                &mut archive,
                sra_path,
                cache_opt,
                Some(&shared),
            )?);
        }
        let csra = cursor_slot.as_ref().expect("cursor just opened");
        if is_cancelled() {
            return Ok(Vec::new());
        }

        // Decode the entire chunk with alignment_id-sorted PRIMARY_ALIGNMENT
        // and RefSeq scans, returning spot bases/quality in spot-id order.
        csra.read_spots_batch_into(start, end, batch)?;

        // Single tight linear pass over the whole chunk's bases (+ quality
        // when emitting FASTQ).
        fourna_to_ascii_in_place(&mut batch.bases);
        if !config.fasta {
            for q in batch.quality.iter_mut() {
                *q = q.wrapping_add(33);
            }
        }

        let mut out = SlotBufs::default();
        let mut itoa_buf = itoa::Buffer::new();
        for sp in &batch.spots {
            let seq = &batch.bases[sp.base_start..sp.base_start + sp.base_len];
            let qual: &[u8] = if config.fasta {
                &[]
            } else {
                if sp.qual_len != sp.base_len {
                    diag.quality_length_mismatches
                        .fetch_add(1, Ordering::Relaxed);
                }
                &batch.quality[sp.qual_start..sp.qual_start + sp.qual_len]
            };
            let rlens = &batch.read_lens[sp.read_start..sp.read_start + sp.read_count];
            let rtypes = &batch.read_types[sp.read_start..sp.read_start + sp.read_count];
            // Empty unless `--read-filter` opened the column.
            let filters = batch
                .read_filter
                .get(sp.read_start..sp.read_start + sp.read_count)
                .unwrap_or(&[]);
            crate::fastq::append_spot(
                &mut out,
                &SpotParts {
                    name: itoa_buf.format(sp.row_id).as_bytes(),
                    linkage_group: &batch.linkage[sp.lg_start..sp.lg_start + sp.lg_len],
                    sequence: seq,
                    quality: qual,
                    read_lengths: rlens,
                    read_types: rtypes,
                    read_filter: filters,
                },
                acc,
                &fastq_config,
            );
        }
        Ok(out
            .take()
            .into_iter()
            .map(|b| (b.slot, b.bytes, b.records))
            .collect())
    };

    // Create a writer for this slot lazily (mirrors the plain path).
    let get_writer = |slot: OutputSlot,
                      writers: &mut HashMap<OutputSlot, OutputWriter>,
                      output_paths: &mut Vec<(PathBuf, PathBuf)>|
     -> Result<()> {
        if writers.contains_key(&slot) {
            return Ok(());
        }
        let (w, final_path, tmp_path) =
            create_output_writer_for_slot(acc, slot, config, &compress_pool)?;
        output_paths.push((final_path, tmp_path));
        writers.insert(slot, w);
        Ok(())
    };

    if use_parallel {
        use rayon::prelude::*;
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(num_threads)
            .build()
            .map_err(|e| Error::Pipeline(format!("cSRA threadpool: {e}")))?;
        let batch = num_threads.saturating_mul(2).max(1);
        let worker_states: Vec<std::sync::Mutex<(Option<CsraCursor>, SpotBatch)>> = (0
            ..num_threads)
            .map(|_| std::sync::Mutex::new((None, SpotBatch::default())))
            .collect();

        // Dedicated writer thread overlaps disk/gzip/stdout writes with rayon
        // decoding so workers never stall on I/O between windows.
        // Capacity 1, like the plain path's `QUEUED_BATCHES`: the window of
        // `batch` finished chunks is already held while the writer drains,
        // so a deeper queue only multiplies resident output (#54).
        let (tx, rx) = crossbeam_channel::bounded::<Vec<SlotChunk>>(1);
        let write_result: Result<()> = std::thread::scope(|scope| {
            let writer_handle = scope.spawn(|| -> Result<u64> {
                let mut written = 0u64;
                while let Ok(chunk) = rx.recv() {
                    for (slot, bytes, records) in chunk {
                        if let Some(ref mut sw) = stdout_writer {
                            sw.write_owned(bytes).map_err(Error::Io)?;
                        } else {
                            get_writer(slot, &mut writers, &mut output_paths)?;
                            writers
                                .get_mut(&slot)
                                .unwrap()
                                .write_owned(bytes)
                                .map_err(Error::Io)?;
                        }
                        written += records;
                    }
                }
                Ok(written)
            });

            let mut decode_err: Option<Error> = None;
            'outer: for window in chunks.chunks(batch) {
                if is_cancelled() {
                    break;
                }
                let results: Vec<Result<Vec<SlotChunk>>> = pool.install(|| {
                    window
                        .par_iter()
                        .map(|(s, e)| {
                            let idx = rayon::current_thread_index().unwrap_or(0);
                            let mut state =
                                worker_states[idx].lock().unwrap_or_else(|p| p.into_inner());
                            decode_chunk(&mut state, *s, *e)
                        })
                        .collect()
                });
                for (chunk_res, (s, e)) in results.into_iter().zip(window.iter()) {
                    match chunk_res {
                        Ok(chunk) => {
                            spots_read += (e - s) as u64;
                            if tx.send(chunk).is_err() {
                                break 'outer;
                            }
                        }
                        Err(err) => {
                            decode_err = Some(err);
                            break 'outer;
                        }
                    }
                }
            }
            drop(tx);
            let w_res = writer_handle
                .join()
                .map_err(|_| Error::Pipeline("cSRA writer thread panicked".into()))?;
            if let Some(err) = decode_err {
                return Err(err);
            }
            reads_written = w_res?;
            Ok(())
        });
        write_result?;
    } else {
        let mut worker_state: (Option<CsraCursor>, SpotBatch) = (None, SpotBatch::default());
        for &(s, e) in &chunks {
            if is_cancelled() {
                break;
            }
            let chunk = decode_chunk(&mut worker_state, s, e)?;
            spots_read += (e - s) as u64;
            for (slot, bytes, records) in chunk {
                if let Some(ref mut sw) = stdout_writer {
                    sw.write_owned(bytes).map_err(Error::Io)?;
                } else {
                    get_writer(slot, &mut writers, &mut output_paths)?;
                    writers
                        .get_mut(&slot)
                        .unwrap()
                        .write_owned(bytes)
                        .map_err(Error::Io)?;
                }
                reads_written += records;
            }
        }
    }

    // On cancel, drop the writers unfinalized and hand the partial outputs
    // back for the caller to delete (same contract as the plain path).
    if is_cancelled() {
        drop(writers);
        return Err(Error::Cancelled {
            output_files: output_paths.into_iter().map(|(_, tmp)| tmp).collect(),
        });
    }

    if let Some(sw) = stdout_writer {
        sw.finish().map_err(Error::Io)?;
    }
    for (_, writer) in writers {
        writer.finish().map_err(Error::Io)?;
    }

    // Every row of the SEQUENCE table should have been decoded. The
    // SRACHA_MAX_SPOTS diagnostic cap deliberately breaks that, so skip then.
    if total_spots == table_rows && spots_read != table_rows {
        diag.spot_count_mismatch.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            "{acc}: decoded {spots_read} spots but the SEQUENCE table holds {table_rows} rows",
        );
    }

    let mut final_paths = Vec::with_capacity(output_paths.len());
    if !config.stdout {
        for (final_path, tmp_path) in &output_paths {
            std::fs::rename(tmp_path, final_path).map_err(Error::Io)?;
            final_paths.push(final_path.clone());
        }
    }

    if std::env::var_os("SRACHA_COLSTATS").is_some() {
        crate::vdb::cache::dump_column_stats();
    }

    Ok(FastqStats {
        accession: acc.to_string(),
        spots_read,
        reads_written,
        output_files: final_paths,
        integrity: diag,
    })
}

/// Result of the download phase of `run_get`.
pub struct DownloadedSra {
    /// Path to the temporary SRA file on disk, or `None` when the download
    /// was skipped because a valid completion marker says the outputs already
    /// exist (nothing was fetched, so there is no input to scan or decode).
    pub temp_path: Option<PathBuf>,
    /// Bytes actually transferred over the network this session.
    pub bytes_transferred: u64,
    /// Total SRA file size on the server.
    pub total_sra_size: u64,
    /// Whether this is an SRA-lite file.
    pub is_lite: bool,
    /// The accession string.
    pub accession: String,
    /// MD5 of the SRA file (computed or verified during download).
    pub sra_md5: Option<String>,
}

/// Download an SRA file to a temporary location.
///
/// This is the download-only phase of `run_get`, separated so that callers
/// can overlap the download of the next accession with the decode of the
/// current one.
pub async fn download_sra(
    resolved: &ResolvedAccession,
    config: &PipelineConfig,
) -> Result<DownloadedSra> {
    let accession = &resolved.accession;
    let total_sra_size = resolved.sra_file.size;
    let acc_dir = config.accession_output_dir(accession);

    // Delete completion marker when --force is used.
    if config.force {
        let _ = std::fs::remove_file(marker_path(&acc_dir, accession));
    }

    // If outputs already exist (validated via completion marker), skip entirely.
    if !config.force
        && !config.stdout
        && check_completion_marker(&acc_dir, accession, config, total_sra_size).is_some()
    {
        tracing::info!("{accession}: outputs already exist, skipping download");
        return Ok(DownloadedSra {
            temp_path: None,
            bytes_transferred: 0,
            total_sra_size,
            is_lite: resolved.sra_file.is_lite,
            accession: accession.clone(),
            sra_md5: resolved.sra_file.md5.clone(),
        });
    }

    let temp_filename = format!(".sracha-tmp-{accession}.sra");
    let temp_path = acc_dir.join(&temp_filename);

    tokio::fs::create_dir_all(&acc_dir).await?;

    if config.keep_sra && !config.stdout && !config.force && config.resume {
        adopt_kept_sra(&acc_dir, accession, &temp_path);
    }

    let dl_config = DownloadConfig {
        connections: config.connections,
        auto_scale_connections: config.auto_scale_connections,
        chunk_size: 0,
        force: config.force,
        validate: true,
        progress: config.progress,
        resume: config.resume,
        client: config.http_client.clone(),
        expected_prefix: None,
    };

    let dl_future =
        download_sra_object_with(resolved, &temp_path, &dl_config, config.md5_lookup.as_ref());

    let dl_result = if let Some(ref flag) = config.cancelled {
        let flag = flag.clone();
        tokio::select! {
            result = dl_future => result?,
            _ = poll_cancelled(flag) => {
                // Non-stdout: preserve the partial file + `.sracha-progress`
                // sidecar so the next run resumes the download instead of
                // starting over (see the resume contract in `download_file`).
                // stdout streams should leave no artifacts, matching the
                // decode-phase cleanup below, so wipe both there.
                if config.stdout {
                    let _ = tokio::fs::remove_file(&temp_path).await;
                    let sidecar = crate::download::progress_path(&temp_path);
                    let _ = tokio::fs::remove_file(&sidecar).await;
                    remove_temp_vdbcache(&temp_path);
                    tracing::info!("{accession}: download cancelled (partial discarded)");
                } else {
                    tracing::info!("{accession}: download cancelled (partial kept for resume)");
                }
                return Err(Error::Cancelled { output_files: vec![] });
            }
        }
    } else {
        dl_future.await?
    };

    tracing::info!(
        "{accession}: download complete ({})",
        crate::util::format_size(dl_result.archive.size),
    );

    Ok(DownloadedSra {
        temp_path: Some(temp_path),
        bytes_transferred: dl_result.archive.bytes_transferred,
        total_sra_size,
        is_lite: resolved.sra_file.is_lite,
        accession: accession.clone(),
        sra_md5: dl_result.archive.md5,
    })
}

/// Move a `<acc>.sra` left by a previous `--keep-sra` run (and its
/// `.vdbcache`) back to the temp path, so the normal download step validates it
/// (size + MD5, or header probe) and skips the transfer when it is intact, or
/// re-downloads it when truncated or corrupt. `decode_sra` moves it back to the
/// kept name afterwards. Never overwrites an existing temp file.
fn adopt_kept_sra(acc_dir: &std::path::Path, accession: &str, temp_path: &std::path::Path) {
    let kept = acc_dir.join(format!("{accession}.sra"));
    if !kept.is_file() || temp_path.exists() {
        return;
    }
    match std::fs::rename(&kept, temp_path) {
        Ok(()) => {
            tracing::info!(
                "{accession}: found kept {}, validating for reuse",
                kept.display()
            );
            let kept_cache = vdbcache_path_for(&kept);
            let temp_cache = vdbcache_path_for(temp_path);
            if kept_cache.is_file() && !temp_cache.exists() {
                let _ = std::fs::rename(&kept_cache, &temp_cache);
            }
        }
        Err(e) => tracing::warn!("{accession}: cannot reuse kept {}: {e}", kept.display()),
    }
}

/// Delete the temp `.vdbcache` companion of `temp_sra` and its progress sidecar.
fn remove_temp_vdbcache(temp_sra: &std::path::Path) {
    let cache = vdbcache_path_for(temp_sra);
    let _ = std::fs::remove_file(crate::download::progress_path(&cache));
    let _ = std::fs::remove_file(&cache);
}

/// Download pre-computed ENA FASTQ.gz files directly — no VDB decode involved.
///
/// Each file listed in `ena` is fetched via [`download_file_staged`] (parallel
/// chunked HTTP + resume + MD5 verify, renamed to its final output path once
/// complete). The caller guarantees
/// the pipeline config is compatible (gzip + split-3/split-files + no fasta +
/// no stdout); incompatible configs should be routed to [`download_sra`] +
/// [`decode_sra`] instead.
///
/// On cancellation, the `.partial` file is left on disk so the next run can
/// finish it.
pub async fn download_ena_fastq(
    ena: &crate::ena::EnaResolved,
    config: &PipelineConfig,
) -> Result<PipelineStats> {
    let accession = &ena.accession;
    let acc_dir = config.accession_output_dir(accession);
    tokio::fs::create_dir_all(&acc_dir).await?;

    let dl_config = DownloadConfig {
        // ENA serves from a single Apache host; cap concurrency and skip the
        // S3-tuned auto-scale floor so we don't trip connection limits.
        connections: config.connections.min(crate::ena::ENA_MAX_CONNECTIONS),
        auto_scale_connections: false,
        chunk_size: 0,
        force: config.force,
        validate: true,
        progress: config.progress,
        resume: config.resume,
        client: config.http_client.clone(),
        // ENA paths always supply MD5s for resume verification, so the
        // prefix fallback isn't needed here.
        expected_prefix: None,
    };

    let retry_policy = TransferRetryPolicy::default();

    let mut output_files: Vec<PathBuf> = Vec::with_capacity(ena.fastq_files.len());
    let mut bytes_transferred: u64 = 0;

    for file in &ena.fastq_files {
        // Honor Ctrl-C between files; download_file itself doesn't poll
        // `config.cancelled`, so check here and surface partial outputs.
        if let Some(ref flag) = config.cancelled
            && flag.load(Ordering::Relaxed)
        {
            return Err(Error::Cancelled {
                output_files: output_files.clone(),
            });
        }

        let name = output_filename(
            accession,
            file.slot,
            config.fasta,
            &config.compression,
            config.paired_suffix,
        );
        let target = acc_dir.join(&name);

        tracing::info!(
            "{accession}: downloading ENA FASTQ {} ({}) → {}",
            file.url,
            crate::util::format_size(file.size),
            target.display(),
        );

        let urls = vec![file.url.clone()];
        // ENA outages outlast the per-chunk retry budget, so re-enter the
        // transfer (resuming from the sidecar) rather than losing a
        // near-complete multi-GiB download to one bad minute.
        let dl_future = download_file_staged(
            &urls,
            file.size,
            Some(&file.md5),
            &target,
            &dl_config,
            &retry_policy,
        );

        let dl_outcome = if let Some(ref flag) = config.cancelled {
            let flag = flag.clone();
            tokio::select! {
                result = dl_future => result,
                _ = poll_cancelled(flag) => {
                    tracing::info!("{accession}: ENA download cancelled");
                    return Err(Error::Cancelled { output_files });
                }
            }
        } else {
            dl_future.await
        };
        // On a genuine transfer failure (e.g. ENA refusing connections), the
        // partial file + `.sracha-progress` sidecar are preserved by
        // `download_file`; tell the user re-running resumes rather than
        // silently discarding progress.
        let dl_result = match dl_outcome {
            Ok(r) => r,
            Err(e) => {
                eprintln!(
                    "warning: {accession}: ENA transfer failed after all resume attempts \
                     ({e}); partial download and resume state kept at {} — re-run with \
                     --prefer-ena to pick up where it left off",
                    crate::download::partial_path(&target).display(),
                );
                return Err(e);
            }
        };

        bytes_transferred += dl_result.bytes_transferred;
        output_files.push(dl_result.path);
    }

    Ok(PipelineStats {
        accession: accession.clone(),
        // Spots/reads are unknown without decoding the gzip stream. Counting
        // would defeat the point of the fast path, so we report 0 and the CLI
        // emits an ENA-specific summary line.
        spots_read: 0,
        reads_written: 0,
        bytes_transferred,
        total_sra_size: ena.total_size,
        output_files,
        integrity: Arc::new(IntegrityDiag::default()),
    })
}

/// Poll an `AtomicBool` flag until it becomes `true`.
async fn poll_cancelled(flag: Arc<AtomicBool>) {
    loop {
        if flag.load(Ordering::Relaxed) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Write the run-metadata sidecar(s) requested via `config.metadata`.
///
/// Returns the paths of the sidecars that were written. When `only_if_missing`
/// is set, sidecars that already exist on disk are left untouched and excluded
/// from the returned list — this is the cache-hit backfill path, where a prior
/// run produced the FASTQ but the user has since asked for metadata that wasn't
/// recorded in the completion marker. Returns an empty vec when no metadata is
/// requested or in stdout mode.
fn write_run_metadata(
    config: &PipelineConfig,
    accession: &str,
    only_if_missing: bool,
) -> Vec<PathBuf> {
    let mut written = Vec::new();
    if config.stdout {
        return written;
    }
    let Some(format) = config.metadata else {
        return written;
    };

    let row = config
        .metadata_row
        .clone()
        .unwrap_or_else(|| crate::metadata::RunMetadata {
            accession: accession.to_string(),
            ..Default::default()
        });
    let rows = [row];
    let stem = config.accession_output_dir(accession).join(accession);
    let tsv_path = stem.with_extension("metadata.tsv");
    let json_path = stem.with_extension("metadata.json");

    let mut write_one = |path: PathBuf, kind: &str| {
        if only_if_missing && path.exists() {
            return;
        }
        let result = match kind {
            "TSV" => crate::metadata::write_tsv(&path, &rows),
            _ => crate::metadata::write_json(&path, &rows),
        };
        match result {
            Ok(()) => written.push(path),
            Err(e) => tracing::warn!(
                "{accession}: failed to write metadata {kind} {}: {e}",
                path.display(),
            ),
        }
    };

    use crate::metadata::MetadataFormat;
    if matches!(format, MetadataFormat::Tsv | MetadataFormat::Both) {
        write_one(tsv_path, "TSV");
    }
    if matches!(format, MetadataFormat::Json | MetadataFormat::Both) {
        write_one(json_path, "JSON");
    }
    written
}

/// Decode a previously downloaded SRA file into FASTQ and clean up the temp file.
///
/// This is the decode phase of `run_get`. Call from within
/// `tokio::task::block_in_place` or a blocking thread.
pub fn decode_sra(downloaded: &DownloadedSra, config: &PipelineConfig) -> Result<PipelineStats> {
    let acc_dir = config.accession_output_dir(&downloaded.accession);
    // Check if decode can be skipped (unless --force or stdout mode).
    if let Some(output_files) = (!config.force && !config.stdout)
        .then(|| {
            check_completion_marker(
                &acc_dir,
                &downloaded.accession,
                config,
                downloaded.total_sra_size,
            )
        })
        .flatten()
    {
        tracing::info!(
            "{}: output files already exist and match, skipping decode",
            downloaded.accession,
        );
        // Clean up temp SRA if the download produced one (cache hit path).
        if let Some(temp_path) = &downloaded.temp_path {
            let _ = std::fs::remove_file(temp_path);
            let sidecar = crate::download::progress_path(temp_path);
            let _ = std::fs::remove_file(&sidecar);
            remove_temp_vdbcache(temp_path);
        }

        // Backfill metadata sidecar(s) the user asked for that a prior run
        // didn't record. The completion marker is keyed on the FASTQ output
        // config (split mode, compression, …), not on `--metadata`, so a
        // decode skip must not silently drop newly-requested metadata. Refresh
        // the marker when we add files so subsequent runs skip cleanly.
        let mut output_files = output_files;
        let added = write_run_metadata(config, &downloaded.accession, true);
        if !added.is_empty() {
            output_files.extend(added);
            if let Err(e) = write_completion_marker(
                &acc_dir,
                &downloaded.accession,
                downloaded.sra_md5.as_deref(),
                downloaded.total_sra_size,
                config,
                &output_files,
            ) {
                tracing::warn!(
                    "{}: failed to refresh completion marker after metadata backfill: {e}",
                    downloaded.accession,
                );
            }
        }

        return Ok(PipelineStats {
            accession: downloaded.accession.clone(),
            spots_read: 0,
            reads_written: 0,
            bytes_transferred: downloaded.bytes_transferred,
            total_sra_size: downloaded.total_sra_size,
            output_files,
            integrity: Arc::new(IntegrityDiag::default()),
        });
    }

    // The download phase only omits the temp file when the completion marker
    // matched; reaching here means the marker no longer validates (outputs
    // were removed or changed in between), so there is nothing to decode.
    let Some(temp_path) = downloaded.temp_path.as_deref() else {
        return Err(Error::Pipeline(format!(
            "{}: outputs were reported complete but no longer match; \
             re-run with --force to regenerate them",
            downloaded.accession,
        )));
    };
    let diag = Arc::new(IntegrityDiag::default());
    let decoded = decode_any(
        temp_path,
        &downloaded.accession,
        config,
        downloaded.is_lite,
        &diag,
    );
    let (spots_read, reads_written, mut output_files) = match decoded {
        Ok(result) => result,
        Err(Error::Cancelled { output_files }) => {
            // Delete completion marker (may not exist yet).
            let _ = std::fs::remove_file(marker_path(&acc_dir, &downloaded.accession));
            // Delete partial FASTQ output files.
            for path in &output_files {
                if let Err(e) = std::fs::remove_file(path) {
                    tracing::warn!(
                        "{}: failed to remove partial file {}: {e}",
                        downloaded.accession,
                        path.display(),
                    );
                }
            }
            // In stdout mode, always delete the temp SRA (streaming should
            // leave no artifacts). Otherwise keep it so the next run can
            // skip the download.
            if config.stdout {
                let _ = std::fs::remove_file(temp_path);
                remove_temp_vdbcache(temp_path);
                tracing::info!(
                    "{}: cancelled, cleaned up {} partial output file(s) and temp SRA",
                    downloaded.accession,
                    output_files.len(),
                );
            } else {
                tracing::info!(
                    "{}: cancelled, cleaned up {} partial output file(s) \
                     (temp SRA kept — next run will skip download)",
                    downloaded.accession,
                    output_files.len(),
                );
            }
            return Err(Error::Cancelled {
                output_files: vec![],
            });
        }
        // Unsupported shapes (`CsraUnsupported`) leave the temp SRA in place
        // (only the success path below removes it), so the suggested
        // `--prefer-ena` re-run doesn't re-download.
        Err(e) => return Err(e),
    };

    // Clean up temp file (or preserve it in the output dir if requested).
    if config.keep_sra && !config.stdout {
        let kept = acc_dir.join(format!("{}.sra", downloaded.accession));
        if let Err(e) = std::fs::rename(temp_path, &kept) {
            tracing::warn!(
                "{}: failed to move temp SRA {} -> {}: {e}",
                downloaded.accession,
                temp_path.display(),
                kept.display(),
            );
        }
        // Drop the progress sidecar — download is fully verified at this point.
        let sidecar = crate::download::progress_path(temp_path);
        let _ = std::fs::remove_file(&sidecar);
        // The decoder probes `<archive>.vdbcache`, so keep the pair together.
        let cache = vdbcache_path_for(temp_path);
        if cache.exists() {
            let _ = std::fs::rename(&cache, vdbcache_path_for(&kept));
        }
        let _ = std::fs::remove_file(crate::download::progress_path(&cache));
    } else if let Err(e) = std::fs::remove_file(temp_path) {
        tracing::warn!(
            "{}: failed to remove temp file {}: {e}",
            downloaded.accession,
            temp_path.display(),
        );
    }
    // No-op when `keep_sra` already moved the vdbcache next to the kept archive.
    remove_temp_vdbcache(temp_path);

    // Write run-metadata sidecar(s), if requested. Done before the
    // completion marker so the marker records the metadata file sizes too
    // (and rerun-skips will keep the sidecar around).
    output_files.extend(write_run_metadata(config, &downloaded.accession, false));

    // Write completion marker so future runs can skip this accession.
    if !config.stdout
        && let Err(e) = write_completion_marker(
            &acc_dir,
            &downloaded.accession,
            downloaded.sra_md5.as_deref(),
            downloaded.total_sra_size,
            config,
            &output_files,
        )
    {
        tracing::warn!(
            "{}: failed to write completion marker: {e}",
            downloaded.accession,
        );
    }

    tracing::info!(
        "{}: done -- {spots_read} spots, {reads_written} reads written, \
         {} transferred",
        downloaded.accession,
        crate::util::format_size(downloaded.bytes_transferred),
    );

    finish_decode(
        &downloaded.accession,
        config,
        spots_read,
        reads_written,
        &output_files,
        &diag,
        downloaded.sra_md5.as_deref(),
        downloaded.total_sra_size,
    )?;

    Ok(PipelineStats {
        accession: downloaded.accession.clone(),
        spots_read,
        reads_written,
        bytes_transferred: downloaded.bytes_transferred,
        total_sra_size: downloaded.total_sra_size,
        output_files,
        integrity: diag,
    })
}

/// Run the full get pipeline for a single accession.
///
/// Convenience wrapper that calls [`download_sra`] then [`decode_sra`].
/// For multi-accession prefetch, use those functions directly.
pub async fn run_get(
    resolved: &ResolvedAccession,
    config: &PipelineConfig,
) -> Result<PipelineStats> {
    let downloaded = download_sra(resolved, config).await?;
    tokio::task::block_in_place(|| decode_sra(&downloaded, config))
}

#[cfg(test)]
mod tests {
    use super::blob_decode::{encode_raw_quality_for_fastq, expand_via_page_map};
    use super::marker::{iso8601_now_utc, stats_path};
    use super::*;
    use crate::vdb::blob;

    #[test]
    fn fallback_read_lengths_prefer_vdb_metadata() {
        // SRR9827735 (issue #84): the archive's static metadata says
        // 26/55/8, while EUtils only knows avgLength=89 + PAIRED and so
        // proposes an even 44/45 split. The archive must win, or the FASTQ
        // is silently cut at the wrong offsets.
        let picked = resolve_fallback_read_lengths(Some(vec![26, 55, 8]), Some(&[44, 45]));
        assert_eq!(
            picked,
            Some((vec![26, 55, 8], ReadLenSource::VdbMetadata)),
            "static VDB metadata must outrank the EUtils average"
        );
    }

    #[test]
    fn fallback_read_lengths_use_eutils_when_metadata_absent() {
        let picked = resolve_fallback_read_lengths(None, Some(&[151, 151]));
        assert_eq!(picked, Some((vec![151, 151], ReadLenSource::EutilsAverage)));
    }

    #[test]
    fn fallback_read_lengths_skip_empty_sources() {
        // avgLength=0 runs yield an empty RunInfo vector; an archive with no
        // static read structure yields None. Neither should be picked.
        assert_eq!(
            resolve_fallback_read_lengths(Some(vec![]), Some(&[75])),
            Some((vec![75], ReadLenSource::EutilsAverage))
        );
        assert_eq!(resolve_fallback_read_lengths(None, Some(&[])), None);
        assert_eq!(resolve_fallback_read_lengths(None, None), None);
    }

    fn metadata_test_config(
        output_dir: &std::path::Path,
        metadata: crate::metadata::MetadataFormat,
    ) -> PipelineConfig {
        PipelineConfig {
            output_dir: output_dir.to_path_buf(),
            compression: crate::fastq::CompressionMode::None,
            threads: 1,
            strict: false,
            metadata: Some(metadata),
            ..Default::default()
        }
    }

    #[test]
    fn write_run_metadata_writes_requested_formats() {
        use crate::metadata::MetadataFormat;
        let dir = tempfile::tempdir().unwrap();
        let cfg = metadata_test_config(dir.path(), MetadataFormat::Both);
        let written = write_run_metadata(&cfg, "SRR000001", false);
        assert_eq!(written.len(), 2);
        assert!(dir.path().join("SRR000001.metadata.tsv").exists());
        assert!(dir.path().join("SRR000001.metadata.json").exists());
    }

    #[test]
    fn write_run_metadata_none_when_not_requested() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = metadata_test_config(dir.path(), crate::metadata::MetadataFormat::Tsv);
        cfg.metadata = None;
        assert!(write_run_metadata(&cfg, "SRR000001", false).is_empty());
    }

    #[test]
    fn write_run_metadata_only_if_missing_skips_existing() {
        use crate::metadata::MetadataFormat;
        let dir = tempfile::tempdir().unwrap();
        let cfg = metadata_test_config(dir.path(), MetadataFormat::Both);

        // Pre-create the TSV; backfill should only write the missing JSON.
        std::fs::write(dir.path().join("SRR000001.metadata.tsv"), b"stale").unwrap();
        let written = write_run_metadata(&cfg, "SRR000001", true);
        assert_eq!(written.len(), 1);
        assert_eq!(written[0], dir.path().join("SRR000001.metadata.json"));

        // The existing TSV was left untouched (not clobbered).
        assert_eq!(
            std::fs::read(dir.path().join("SRR000001.metadata.tsv")).unwrap(),
            b"stale",
        );

        // A second backfill finds everything present and writes nothing.
        assert!(write_run_metadata(&cfg, "SRR000001", true).is_empty());
    }

    // -----------------------------------------------------------------------
    // is_unsupported_platform
    // -----------------------------------------------------------------------

    #[test]
    fn unsupported_platforms_rejected() {
        for p in &["LS454", "ABI_SOLID", "ION_TORRENT", "HELICOS", "CAPILLARY"] {
            assert!(is_unsupported_platform(p), "{p} should be unsupported");
        }
    }

    #[test]
    fn supported_platforms_allowed() {
        for p in &[
            "ILLUMINA",
            "BGISEQ",
            "DNBSEQ",
            "PACBIO_SMRT",
            "OXFORD_NANOPORE",
            "ELEMENT",
            "ULTIMA",
        ] {
            assert!(!is_unsupported_platform(p), "{p} should be supported");
        }
    }

    // -----------------------------------------------------------------------
    // expand_via_page_map
    // -----------------------------------------------------------------------

    #[test]
    fn expand_no_page_map_returns_input() {
        let data = vec![1, 0, 0, 0, 2, 0, 0, 0]; // two u32s
        let result = expand_via_page_map(data.clone(), &None).unwrap();
        assert_eq!(result, data);
    }

    #[test]
    fn expand_identity_mapping_returns_input() {
        let data = vec![1, 0, 0, 0, 2, 0, 0, 0];
        let pm = blob::PageMap {
            data_recs: 2,
            lengths: vec![1],
            leng_runs: vec![2],
            mapping: blob::RowMapping::Identity,
        };
        let result = expand_via_page_map(data.clone(), &Some(pm)).unwrap();
        assert_eq!(result, data);
    }

    #[test]
    fn expand_random_access_offsets() {
        // 3 unique u32 values: [10, 20, 30]
        let data = vec![
            10, 0, 0, 0, // entry 0
            20, 0, 0, 0, // entry 1
            30, 0, 0, 0, // entry 2
        ];
        // 4 rows, each naming the element its data starts at
        let pm = blob::PageMap {
            data_recs: 4,
            lengths: vec![1],
            leng_runs: vec![4],
            mapping: blob::RowMapping::RandomAccessOffsets(vec![0, 2, 1, 0]),
        };
        let result = expand_via_page_map(data, &Some(pm)).unwrap();
        assert_eq!(
            result,
            vec![
                10, 0, 0, 0, // row 0 → entry 0
                30, 0, 0, 0, // row 1 → entry 2
                20, 0, 0, 0, // row 2 → entry 1
                10, 0, 0, 0, // row 3 → entry 0
            ]
        );
    }

    #[test]
    fn expand_random_access_offsets_reject_oob() {
        // Only 2 entries in data (8 bytes = 2 u32s), but offset 5 points past.
        let data = vec![10, 0, 0, 0, 20, 0, 0, 0];
        let pm = blob::PageMap {
            data_recs: 3,
            lengths: vec![1],
            leng_runs: vec![3],
            mapping: blob::RowMapping::RandomAccessOffsets(vec![0, 5, 1]),
        };
        assert!(expand_via_page_map(data, &Some(pm)).is_err());
    }

    // -----------------------------------------------------------------------
    // decode_raw
    // -----------------------------------------------------------------------

    #[test]
    fn decode_raw_rejects_bad_crc32() {
        // Fabricate a minimally-plausible v1 blob (high bit clear) plus an
        // intentionally wrong CRC32 trailer; decode_raw must surface this as
        // an error rather than silently returning bogus data.
        let blob_body: Vec<u8> = vec![0u8; 8];
        let mut raw = blob_body.clone();
        raw.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        assert!(decode_raw(&raw, 1, 0).is_err());
    }

    #[test]
    fn decode_raw_rejects_bad_md5() {
        let blob_body: Vec<u8> = vec![0u8; 20];
        let mut raw = blob_body.clone();
        raw.extend_from_slice(&[0u8; 16]);
        assert!(decode_raw(&raw, 2, 0).is_err());
    }

    // -----------------------------------------------------------------------
    #[test]
    fn window_stream_share_picks_small_bounded_windows() {
        let cfg = |min, max| PipelineConfig {
            min_spot_id: min,
            max_spot_id: max,
            ..Default::default()
        };
        assert_eq!(
            window_stream_share(&cfg(None, Some(100)), Some(1000)),
            Some(0.1)
        );
        assert_eq!(
            window_stream_share(&cfg(Some(901), Some(5000)), Some(1000)),
            Some(0.1)
        );
        assert_eq!(window_stream_share(&cfg(None, Some(100)), None), Some(1.0));
        // No upper bound, or most of the run: download instead.
        assert_eq!(window_stream_share(&cfg(Some(10), None), Some(1000)), None);
        assert_eq!(window_stream_share(&cfg(None, Some(501)), Some(1000)), None);
        // Options that need the archive on disk.
        let keep = PipelineConfig {
            keep_sra: true,
            ..cfg(None, Some(100))
        };
        assert_eq!(window_stream_share(&keep, Some(1000)), None);
    }

    // validate_blob_ranges
    // -----------------------------------------------------------------------

    fn loc(start_id: i64, id_range: u32) -> crate::vdb::kdb::BlobLoc {
        crate::vdb::kdb::BlobLoc {
            pg: 0,
            size: 0,
            id_range,
            start_id,
        }
    }

    #[test]
    fn validate_blob_ranges_accepts_contiguous() {
        let blobs = vec![loc(1, 10), loc(11, 10), loc(21, 5)];
        assert!(validate_blob_ranges("ACC", &blobs, Some(25)).is_ok());
    }

    #[test]
    fn validate_blob_ranges_accepts_no_expected() {
        let blobs = vec![loc(1, 10), loc(11, 10)];
        assert!(validate_blob_ranges("ACC", &blobs, None).is_ok());
    }

    #[test]
    fn validate_blob_ranges_rejects_gap() {
        // 1..11 then 12..17 leaves row 11 uncovered.
        let blobs = vec![loc(1, 10), loc(12, 5)];
        let err = validate_blob_ranges("ACC", &blobs, None).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("gap"), "unexpected error: {msg}");
    }

    #[test]
    fn validate_blob_ranges_rejects_overlap() {
        let blobs = vec![loc(1, 10), loc(5, 10)];
        let err = validate_blob_ranges("ACC", &blobs, None).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("overlap"), "unexpected error: {msg}");
    }

    #[test]
    fn validate_blob_ranges_rejects_runinfo_mismatch() {
        let blobs = vec![loc(1, 10), loc(11, 10)];
        let err = validate_blob_ranges("ACC", &blobs, Some(100)).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("expects 100"), "unexpected error: {msg}");
    }

    #[test]
    fn validate_blob_ranges_skips_synthetic_single_blob() {
        // id_range == 0 signals "covers all rows" — treat as synthetic.
        let blobs = vec![loc(1, 0)];
        assert!(validate_blob_ranges("ACC", &blobs, None).is_ok());
    }

    // -----------------------------------------------------------------------
    // Post-decode steps shared by run_fastq and decode_sra
    // -----------------------------------------------------------------------

    /// Fixture path, or `None` (test skips) when the fixture isn't present.
    fn fixture(name: &str) -> Option<PathBuf> {
        let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name);
        p.exists().then_some(p)
    }

    /// Stats lines for `acc` in `dir`'s `sracha-stats.jsonl`.
    fn stats_lines_for(dir: &std::path::Path, acc: &str) -> Vec<serde_json::Value> {
        std::fs::read_to_string(stats_path(dir))
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .filter(|v| v["accession"] == acc)
            .collect()
    }

    /// Run the fixture through `decode_sra` on a throwaway copy (it deletes
    /// its input), writing output under `out`.
    fn decode_sra_copy(fixture_path: &std::path::Path, acc: &str, out: &std::path::Path) {
        let work = tempfile::tempdir().unwrap();
        let temp_path = work.path().join(format!("{acc}.sra"));
        std::fs::copy(fixture_path, &temp_path).unwrap();
        let cfg = metadata_test_config(out, crate::metadata::MetadataFormat::Json);
        let cfg = PipelineConfig {
            metadata: None,
            ..cfg
        };
        let size = std::fs::metadata(&temp_path).unwrap().len();
        decode_sra(
            &DownloadedSra {
                temp_path: Some(temp_path),
                bytes_transferred: 0,
                total_sra_size: size,
                is_lite: false,
                accession: acc.to_string(),
                sra_md5: Some("deadbeef".into()),
            },
            &cfg,
        )
        .unwrap();
    }

    fn plain_config(out: &std::path::Path) -> PipelineConfig {
        PipelineConfig {
            metadata: None,
            ..metadata_test_config(out, crate::metadata::MetadataFormat::Json)
        }
    }

    #[test]
    fn single_end_warning_in_both_entry_points() {
        // The warning text comes from one helper that `finish_decode` calls
        // for both entry points; pin its conditions here.
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = plain_config(dir.path());
        let w = single_end_warning("SRR1", &cfg, 10, 10).expect("split-3 single-end warns");
        assert!(w.contains("--split split-3") && w.contains("10 spots"));
        cfg.split_mode = SplitMode::Interleaved;
        assert!(
            single_end_warning("SRR1", &cfg, 10, 10)
                .unwrap()
                .contains("interleaved")
        );
        assert!(single_end_warning("SRR1", &cfg, 10, 20).is_none(), "paired");
        assert!(single_end_warning("SRR1", &cfg, 0, 0).is_none(), "empty");
        cfg.split_mode = SplitMode::SplitSpot;
        assert!(single_end_warning("SRR1", &cfg, 10, 10).is_none());

        // Both entry points reach `finish_decode` on a real single-end run
        // (SRR38889541: 25000 spots, 1 read each) and write the same stats.
        let Some(fx) = fixture("SRR38889541.sra") else {
            eprintln!("skipping: SRR38889541 fixture absent");
            return;
        };
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        run_fastq(&fx, Some("SRR38889541"), &plain_config(a.path())).unwrap();
        decode_sra_copy(&fx, "SRR38889541", b.path());
        for d in [a.path(), b.path()] {
            let lines = stats_lines_for(d, "SRR38889541");
            assert_eq!(lines.len(), 1, "one stats line in {}", d.display());
            assert_eq!(lines[0]["spots_read"], 25000);
            assert_eq!(lines[0]["reads_written"], 25000);
        }
    }

    #[test]
    fn csra_stats_line_written_by_fastq() {
        // `run_fastq` used to return early for cSRA, skipping the stats line
        // and the single-end warning that `decode_sra` handled.
        let Some(fx) = fixture("VDB-3418.sra") else {
            eprintln!("skipping: VDB-3418 fixture absent");
            return;
        };
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        run_fastq(&fx, Some("VDB-3418"), &plain_config(a.path())).unwrap();
        decode_sra_copy(&fx, "VDB-3418", b.path());
        let from_fastq = stats_lines_for(a.path(), "VDB-3418");
        let from_get = stats_lines_for(b.path(), "VDB-3418");
        assert_eq!(from_fastq.len(), 1, "fastq must write a cSRA stats line");
        assert_eq!(from_get.len(), 1);
        for key in ["spots_read", "reads_written", "integrity"] {
            assert_eq!(from_fastq[0][key], from_get[0][key], "{key}");
        }
        assert_eq!(from_fastq[0]["spots_read"], 985);
    }

    #[test]
    fn strict_gate_is_shared_by_finish_decode() {
        let dir = tempfile::tempdir().unwrap();
        let diag = Arc::new(IntegrityDiag::default());
        diag.quality_overruns
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let mut cfg = plain_config(dir.path());
        cfg.strict = false;
        finish_decode("SRR9", &cfg, 5, 5, &[], &diag, None, 0).expect("non-strict only warns");

        cfg.strict = true;
        match finish_decode("SRR9", &cfg, 5, 5, &[], &diag, None, 0) {
            Err(Error::IntegrityFailure { accession, .. }) => assert_eq!(accession, "SRR9"),
            other => panic!("expected IntegrityFailure, got {other:?}"),
        }
        // The stats line is written before the gate fires, strict or not.
        assert_eq!(stats_lines_for(dir.path(), "SRR9").len(), 2);
    }

    // -----------------------------------------------------------------------
    // sracha-stats.jsonl plumbing
    // -----------------------------------------------------------------------

    #[test]
    fn write_stats_file_appends_one_jsonl_line_per_call() {
        let tmp = tempfile::tempdir().unwrap();
        let diag = IntegrityDiag::default();
        diag.quality_overruns
            .fetch_add(3, std::sync::atomic::Ordering::Relaxed);

        write_stats_file(StatsEntry {
            output_dir: tmp.path(),
            accession: "SRR1",
            spots_read: 42,
            reads_written: 84,
            sra_md5: Some("abc123"),
            sra_size: 999,
            output_files: &[],
            diag: &diag,
        })
        .unwrap();

        write_stats_file(StatsEntry {
            output_dir: tmp.path(),
            accession: "SRR2",
            spots_read: 0,
            reads_written: 0,
            sra_md5: None,
            sra_size: 0,
            output_files: &[],
            diag: &IntegrityDiag::default(),
        })
        .unwrap();

        let text = std::fs::read_to_string(stats_path(tmp.path())).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "expected two JSONL lines, got {}",
            lines.len()
        );

        let v0: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(v0["accession"], "SRR1");
        assert_eq!(v0["integrity"]["ok"], false);
        assert_eq!(v0["integrity"]["quality_overruns"], 3);

        let v1: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(v1["accession"], "SRR2");
        assert_eq!(v1["integrity"]["ok"], true);
    }

    // -----------------------------------------------------------------------
    // encode_raw_quality_for_fastq
    //
    // Regression for the +33 offset bug: the physical QUALITY column is
    // always raw Phred, never ASCII-encoded, so every byte must pass
    // through phred_to_ascii. A prior heuristic passed input through
    // verbatim whenever every byte was in [33, 126], which broke files
    // like DRR040728/DRR040407 whose raw quality distribution was
    // entirely above 33.
    // -----------------------------------------------------------------------

    #[test]
    fn encode_quality_applies_phred33_offset_to_high_values() {
        // All bytes >= 33 — would have been pass-through under the old
        // heuristic. Output must be input + 33 (with Q2 floor, but all
        // inputs here are > 2 already).
        let raw = vec![33u8, 40, 50, 60, 80];
        let (encoded, is_empty) = encode_raw_quality_for_fastq(raw.clone());
        assert!(!is_empty);
        assert_eq!(encoded, vec![33 + 33, 40 + 33, 50 + 33, 60 + 33, 80 + 33]);
    }

    #[test]
    fn encode_quality_applies_phred33_offset_to_low_values() {
        let raw = vec![5u8, 10, 15, 20];
        let (encoded, is_empty) = encode_raw_quality_for_fastq(raw.clone());
        assert!(!is_empty);
        assert_eq!(encoded, vec![5 + 33, 10 + 33, 15 + 33, 20 + 33]);
    }

    #[test]
    fn encode_quality_preserves_q0_and_q1() {
        // Raw Q0 and Q1 must pass through as `!` and `"` respectively.
        // An earlier Q2 floor was reverted after iter-6 surfaced
        // DRR000918 (srf-load 1.0.0, 2010) which legitimately stores
        // Q0 and fasterq-dump emits `!` — flooring regressed that file
        // on every Q<2 byte.
        let raw = vec![0u8, 1, 2, 3];
        let (encoded, is_empty) = encode_raw_quality_for_fastq(raw.clone());
        assert!(!is_empty);
        assert_eq!(encoded, vec![b'!', b'"', b'#', b'$']);
    }

    #[test]
    fn encode_quality_empty_input_is_flagged_empty() {
        let (encoded, is_empty) = encode_raw_quality_for_fastq(Vec::new());
        assert!(is_empty);
        assert!(encoded.is_empty());
    }

    #[test]
    fn encode_quality_all_zero_input_is_flagged_empty() {
        // All-zero blobs are a legitimate "no data" signal used by some
        // producers; caller synthesizes a fallback when empty=true.
        let (encoded, is_empty) = encode_raw_quality_for_fastq(vec![0, 0, 0, 0]);
        assert!(is_empty);
        assert!(encoded.is_empty());
    }

    #[test]
    fn encode_quality_never_passes_through_ascii_range_bytes() {
        // This is the explicit guard against re-introducing the
        // all_valid_ascii heuristic: bytes 33..=126 must still go
        // through phred_to_ascii (= +33), not be emitted verbatim.
        // Verify a representative ASCII-range input:
        //   input 33 -> output 66  (not 33)
        //   input 65 -> output 98  (not 65)
        //   input 93 -> output 126 (not 93)
        let raw = vec![33u8, 65, 93];
        let (encoded, _) = encode_raw_quality_for_fastq(raw.clone());
        assert_ne!(encoded, raw, "verbatim passthrough — heuristic regression");
        assert_eq!(encoded, vec![66, 98, 126]);
    }

    #[test]
    fn iso8601_now_utc_has_expected_shape() {
        let s = iso8601_now_utc();
        // YYYY-MM-DDTHH:MM:SSZ = 20 chars.
        assert_eq!(s.len(), 20, "got {s:?}");
        assert!(s.ends_with('Z'));
        assert_eq!(&s[4..5], "-");
        assert_eq!(&s[7..8], "-");
        assert_eq!(&s[10..11], "T");
        assert_eq!(&s[13..14], ":");
        assert_eq!(&s[16..17], ":");
        // Year should be plausible (>= 2025).
        let year: i64 = s[..4].parse().unwrap();
        assert!(year >= 2025, "year parsed as {year}");
    }
}
