//! `PipelineConfig` and `PipelineStats` — the public configuration and
//! result types shared across every pipeline entry point (`run_fastq`,
//! `run_get`, `decode_sra`).
//!
//! Extracted from the monolithic `pipeline/mod.rs` as part of the
//! pipeline refactor (no behavior change).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use crate::fastq::{CompressionMode, IntegrityDiag, PairedSuffix, SplitMode};

/// Configuration for the get pipeline.
#[derive(Clone)]
pub struct PipelineConfig {
    /// Directory for output files.
    pub output_dir: PathBuf,
    /// How to split reads across output files.
    pub split_mode: SplitMode,
    /// Output compression mode.
    pub compression: CompressionMode,
    /// Number of threads for decode/compression.
    pub threads: usize,
    /// Number of parallel HTTP connections for downloading.
    pub connections: usize,
    /// Let the downloader raise `connections` on large files. `false` when
    /// the user chose an explicit number.
    pub auto_scale_connections: bool,
    /// Skip technical reads.
    pub skip_technical: bool,
    /// Minimum read length filter.
    pub min_read_len: Option<u32>,
    /// Keep only reads whose `READ_FILTER` equals this value
    /// (`--read-filter`, `fastq-dump -R` semantics). `None` keeps all reads.
    pub read_filter: Option<crate::fastq::ReadFilter>,
    /// Overwrite existing output files.
    pub force: bool,
    /// Show progress indicators.
    pub progress: bool,
    /// Read structure from NCBI EUtils (authoritative, when available).
    pub run_info: Option<crate::sdl::RunInfo>,
    /// Output FASTA instead of FASTQ (drops quality line).
    pub fasta: bool,
    /// Allow resuming partial downloads.
    pub resume: bool,
    /// Write output to stdout instead of files.
    pub stdout: bool,
    /// Flag for graceful cancellation (e.g. Ctrl-C).
    pub cancelled: Option<Arc<AtomicBool>>,
    /// Strict integrity mode: abort with [`crate::error::Error::IntegrityFailure`]
    /// if any quality-length / mate-pair / blob-truncation counter is non-zero
    /// at the end of decode, instead of merely reporting the counts.
    pub strict: bool,
    /// Verify decoded quality *values* against the archive's `STATS/QUALITY`
    /// histogram (`--verify`).
    ///
    /// Off by default because it costs one increment per base. Every other
    /// quality check compares lengths, so this is the only one that would
    /// notice a decode emitting the right number of plausible bytes at the
    /// wrong values.
    pub verify: bool,
    /// Shared HTTP client. When `Some`, `download_sra` threads it into
    /// [`crate::download::DownloadConfig`] so TLS sessions and connection
    /// pools are reused across accessions.
    pub http_client: Option<reqwest::Client>,
    /// Preserve the downloaded SRA file in the output directory after
    /// decode instead of deleting it. Useful for validation runs that
    /// want to compare against another tool on the same input file.
    pub keep_sra: bool,
    /// Suffix style for paired/split FASTQ outputs (`_1`/`_2` vs `_R1`/`_R2`).
    pub paired_suffix: PairedSuffix,
    /// Optional custom defline template (`--seq-defline`). `None` uses the
    /// built-in `{run}.{spot} {desc} length={len}` format.
    pub seq_defline: Option<crate::fastq::DeflineTemplate>,
    /// Optional custom `+`-line template (`--qual-defline`). `None` mirrors
    /// the sequence defline.
    pub qual_defline: Option<crate::fastq::DeflineTemplate>,
    /// Place each accession's outputs (FASTQ + sidecars + temp SRA) inside
    /// its own subdirectory of `output_dir`, named after the accession.
    /// When `false`, all files land flat in `output_dir`.
    pub folder_per_accession: bool,
    /// Optional run-metadata sidecar format. When `Some`, [`decode_sra`]
    /// writes a `<accession>.metadata.{tsv,json}` file next to the FASTQ
    /// outputs after a successful decode.
    ///
    /// [`decode_sra`]: crate::pipeline::decode_sra
    pub metadata: Option<crate::metadata::MetadataFormat>,
    /// Run-metadata row written to the sidecar, built once by the caller
    /// with [`RunMetadata::from_resolved`]. `None` for local-file decodes; a
    /// sidecar requested without a row carries only the accession.
    ///
    /// [`RunMetadata::from_resolved`]: crate::metadata::RunMetadata::from_resolved
    pub metadata_row: Option<crate::metadata::RunMetadata>,
    /// External reference objects already materialised on local disk, as
    /// `(REFERENCE.SEQ_ID, path)`. Populated by
    /// [`prepare_external_refseqs`] before decode so the sync decode path
    /// never touches the network.
    ///
    /// [`prepare_external_refseqs`]: crate::pipeline::refseq::prepare_external_refseqs
    pub refseq_paths: Vec<(String, PathBuf)>,
    /// Override for the shared external-reference cache directory
    /// (`--refseq-cache`). `None` uses `$SRACHA_REFSEQ_DIR` or the
    /// platform cache dir.
    pub refseq_cache_dir: Option<PathBuf>,
    /// First spot (1-based, inclusive) to convert (`--min-spot-id`).
    pub min_spot_id: Option<u64>,
    /// Last spot (1-based, inclusive) to convert (`--max-spot-id`).
    pub max_spot_id: Option<u64>,
    /// The archive MD5 when resolution did not supply one, for
    /// [`download_sra`] to fetch while it downloads and verify before decode.
    ///
    /// [`download_sra`]: crate::pipeline::download_sra
    pub md5_lookup: Option<crate::download::Md5Lookup>,
}

impl Default for PipelineConfig {
    /// The CLI's own defaults where one exists (split-3, gzip level 1, strict
    /// integrity, resumable downloads), and quiet/inert values elsewhere (no
    /// progress output, one connection, no sidecar). Struct-update syntax
    /// (`..Default::default()`) is how callers say "everything but these".
    fn default() -> Self {
        Self {
            output_dir: PathBuf::from("."),
            split_mode: SplitMode::Split3,
            compression: CompressionMode::Gzip { level: 1 },
            threads: 8,
            connections: 1,
            auto_scale_connections: true,
            skip_technical: true,
            min_read_len: None,
            read_filter: None,
            force: false,
            progress: false,
            run_info: None,
            fasta: false,
            resume: true,
            stdout: false,
            cancelled: None,
            strict: true,
            verify: false,
            http_client: None,
            keep_sra: false,
            paired_suffix: PairedSuffix::Numeric,
            seq_defline: None,
            qual_defline: None,
            folder_per_accession: false,
            metadata: None,
            metadata_row: None,
            refseq_paths: Vec::new(),
            refseq_cache_dir: None,
            min_spot_id: None,
            max_spot_id: None,
            md5_lookup: None,
        }
    }
}

impl PipelineConfig {
    /// The requested spot window as `(first, last)`, 1-based and inclusive,
    /// or `None` when the whole run is converted.
    pub fn spot_range(&self) -> Option<(u64, u64)> {
        if self.min_spot_id.is_none() && self.max_spot_id.is_none() {
            return None;
        }
        Some((
            self.min_spot_id.unwrap_or(1).max(1),
            self.max_spot_id.unwrap_or(u64::MAX),
        ))
    }

    /// Directory where outputs for `accession` should be written.
    /// With `folder_per_accession`, this is `output_dir / accession`.
    /// Otherwise it's `output_dir`.
    pub fn accession_output_dir(&self, accession: &str) -> std::path::PathBuf {
        if self.folder_per_accession {
            self.output_dir.join(accession)
        } else {
            self.output_dir.clone()
        }
    }
}

/// Statistics from a completed pipeline run.
pub struct PipelineStats {
    /// The accession that was processed.
    pub accession: String,
    /// Number of spots (rows) read from the SRA file.
    pub spots_read: u64,
    /// Number of FASTQ reads written (after filtering).
    pub reads_written: u64,
    /// Bytes actually transferred over the network this session.
    pub bytes_transferred: u64,
    /// Total size of the full SRA file on the server.
    pub total_sra_size: u64,
    /// Paths of all output files created.
    pub output_files: Vec<PathBuf>,
    /// Data-integrity counters captured during decode. Strict mode is the
    /// default; pass `--no-strict` to downgrade any non-zero counter from a
    /// hard failure to a warning and inspect these values instead.
    pub integrity: Arc<IntegrityDiag>,
}

impl From<&PipelineConfig> for crate::fastq::FastqConfig {
    /// The formatting subset of a pipeline config. One conversion for both
    /// decode paths, so a new formatting field is added in exactly one place.
    fn from(c: &PipelineConfig) -> Self {
        Self {
            split_mode: c.split_mode,
            skip_technical: c.skip_technical,
            min_read_len: c.min_read_len,
            read_filter: c.read_filter,
            fasta: c.fasta,
            paired_suffix: c.paired_suffix,
            seq_defline: c.seq_defline.clone(),
            qual_defline: c.qual_defline.clone(),
            spot_range: c.spot_range(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config(folder_per_accession: bool) -> PipelineConfig {
        PipelineConfig {
            output_dir: PathBuf::from("/tmp/x"),
            compression: crate::fastq::CompressionMode::None,
            threads: 1,
            strict: false,
            folder_per_accession,
            ..Default::default()
        }
    }

    #[test]
    fn spot_range_is_none_by_default_and_fills_open_ends() {
        let mut cfg = test_config(false);
        assert_eq!(cfg.spot_range(), None);
        cfg.max_spot_id = Some(10);
        assert_eq!(cfg.spot_range(), Some((1, 10)));
        cfg.min_spot_id = Some(5);
        cfg.max_spot_id = None;
        assert_eq!(cfg.spot_range(), Some((5, u64::MAX)));
        assert_eq!(
            crate::fastq::FastqConfig::from(&cfg).spot_range,
            Some((5, u64::MAX))
        );
    }

    #[test]
    fn accession_output_dir_flat() {
        let cfg = test_config(false);
        assert_eq!(cfg.accession_output_dir("SRR1"), PathBuf::from("/tmp/x"));
    }

    #[test]
    fn accession_output_dir_nested() {
        let cfg = test_config(true);
        assert_eq!(
            cfg.accession_output_dir("SRR1"),
            PathBuf::from("/tmp/x/SRR1"),
        );
    }
}
