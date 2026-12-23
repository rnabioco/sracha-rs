//! FASTQ formatting and output routing for SRA spot records.
//!
//! This module converts decoded SRA spot data into properly formatted FASTQ
//! records and routes them to the correct output file based on the configured
//! split mode.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

mod defline;
pub use defline::DeflineTemplate;
pub(crate) use defline::{QualLine, append_record_templated};

/// Bins in the decoded-quality histogram — one per possible raw Phred byte,
/// matching ncbi-vdb's `MAX_QUALITY` and therefore the shape of the loader's
/// `STATS/QUALITY` node.
pub const QUALITY_HISTOGRAM_BINS: usize = 256;

/// Per-value tally of the raw Phred bytes the decoder produced, indexed by
/// Phred value (before the +33 FASTQ offset).
///
/// Compared at end of run against the loader's `STATS/QUALITY`. Every other
/// quality check in [`IntegrityDiag`] compares lengths, so a decode that
/// produces the right *number* of plausible bytes passes all of them; this is
/// the only one that looks at the values.
#[derive(Debug)]
pub struct QualityHistogram([AtomicU64; QUALITY_HISTOGRAM_BINS]);

impl Default for QualityHistogram {
    fn default() -> Self {
        Self(std::array::from_fn(|_| AtomicU64::new(0)))
    }
}

impl QualityHistogram {
    /// Fold one blob's locally-accumulated counts into the shared tally.
    ///
    /// Callers accumulate into a stack-local `[u64; 256]` and publish once per
    /// blob. A `fetch_add` per base would be contended across every rayon
    /// worker — the shape that cost the page-map rewrite in #101 2.4x before
    /// it was caught.
    pub fn publish(&self, local: &[u64; QUALITY_HISTOGRAM_BINS]) {
        for (bin, &n) in local.iter().enumerate() {
            if n != 0 {
                self.0[bin].fetch_add(n, Ordering::Relaxed);
            }
        }
    }

    /// Snapshot the tally as plain counts.
    pub fn snapshot(&self) -> Vec<u64> {
        self.0.iter().map(|c| c.load(Ordering::Relaxed)).collect()
    }

    /// Total bases tallied across all bins.
    pub fn total(&self) -> u64 {
        self.0.iter().map(|c| c.load(Ordering::Relaxed)).sum()
    }
}

/// Aggregated data-integrity counters captured during FASTQ formatting.
///
/// Populated by [`format_read`] / [`format_spot`] and aggregated upstream by
/// the pipeline. A non-zero count indicates that the run produced output that
/// had to be repaired (quality padded, invalid bytes coerced to Q30, mate
/// invariants violated, etc.). Under default (strict) mode the pipeline treats
/// any counter flagged by [`IntegrityDiag::any_strict_fatal`] as a hard failure
/// and the remaining benign-fallback counters
/// ([`all_zero_quality_blobs`](Self::all_zero_quality_blobs),
/// [`truncated_spots`](Self::truncated_spots)) as warnings.
/// `--no-strict` downgrades all counters to warnings.
#[derive(Default, Debug)]
pub struct IntegrityDiag {
    /// Reads whose quality length did not match their sequence length.
    pub quality_length_mismatches: AtomicU64,
    /// Reads containing Phred+33 bytes outside `[33, 126]`.
    pub quality_invalid_bytes: AtomicU64,
    /// Blobs where the decoded quality stream ran short of the sequence
    /// stream, forcing per-spot synthesized quality fallback.
    pub quality_overruns: AtomicU64,
    /// Blobs whose decoded quality stream was not the same length as the
    /// decoded sequence stream.
    ///
    /// Both are one byte per base, so any difference means the quality being
    /// written does not correspond to the bases it is written against. The
    /// per-spot slicing cannot see this — it takes `spot_total_bases` from
    /// wherever the cursor points, so every spot gets a correctly *sized*
    /// slice of the wrong bytes. Three quality-decode bugs (#101, #111, #113)
    /// shipped through that blind spot; this is the counter that closes it.
    pub quality_blob_length_mismatch: AtomicU64,
    /// Blobs whose spot boundaries did not consume exactly the decoded bases.
    ///
    /// `READ_LEN` defines where each spot starts inside the decoded sequence
    /// stream. If the two disagree in total, the boundaries are wrong and
    /// every record past the divergence carries bases from the wrong offsets.
    /// The per-spot check sees only overrun, never a short accounting.
    pub sequence_blob_length_mismatch: AtomicU64,
    /// Biological bases seen by the decoder, before any user-facing filter.
    ///
    /// A tally rather than a violation count: compared at end of run against
    /// the loader's `STATS/TABLE/BIO_BASE_COUNT`.
    pub bio_bases_seen: AtomicU64,
    /// Set when the decoded spot count disagrees with the SEQUENCE table's
    /// row count.
    ///
    /// `BIO_BASE_COUNT` alone cannot see this: a run emitting the right total
    /// bases spread across the wrong number of spots passes it cleanly. Issue
    /// #22 was exactly that shape — a spot undercount with plausible output.
    pub spot_count_mismatch: AtomicU64,
    /// Set when that comparison disagrees.
    ///
    /// The only check anchored to something outside the decode. Everything
    /// else here verifies the decoder against itself, which cannot catch a
    /// decode where every stream agrees on the wrong answer — #118 emitted
    /// exactly half of five runs that way.
    pub base_count_mismatch: AtomicU64,
    /// Per-value tally of the raw Phred bytes the decoder produced. Only
    /// populated under `--verify`; compared at end of run against the
    /// loader's `STATS/QUALITY`.
    pub quality_histogram: QualityHistogram,
    /// Quality bins whose decoded count disagreed with `STATS/QUALITY`.
    ///
    /// The first check that verifies quality *values* rather than lengths.
    /// #111 and #113 were both caught only because a wrong-sized buffer
    /// disagreed with the sequence stream; a decode emitting the right number
    /// of plausible bytes at the wrong values passed everything else here.
    pub quality_histogram_mismatch: AtomicU64,
    /// Blobs whose full quality payload was all-zero (SRA-lite style) and
    /// was replaced with a uniform Phred fallback.
    pub all_zero_quality_blobs: AtomicU64,
    /// Paired-end spots (Split3) that did not yield exactly two biological
    /// reads. Typically indicates READ_LEN / READ_TYPE disagreement.
    pub paired_spot_violations: AtomicU64,
    /// Spots whose READ_LEN values would extend past the decoded sequence.
    ///
    /// Deliberately excluded from [`any_strict_fatal`](Self::any_strict_fatal)
    /// — not because truncation is benign, but because it cannot reach a user
    /// silently. The decoder increments this and then `break`s out of the
    /// blob, which leaves the consumed offset short of the decoded length and
    /// therefore always trips
    /// [`sequence_blob_length_mismatch`](Self::sequence_blob_length_mismatch)
    /// for the same blob. That counter is strict-fatal. The one shape that
    /// escapes it — a zero-length READ blob paired with non-empty READ_LEN,
    /// where consumed and decoded are both 0 — drops every spot in the blob
    /// and so trips [`spot_count_mismatch`](Self::spot_count_mismatch)
    /// instead. Either way a strict run already refuses; promoting this
    /// counter would duplicate a refusal, not add one.
    ///
    /// Measured, not assumed: zero on all 17 archives of the local corpus
    /// (Illumina, PacBio, Nanopore, BGISEQ, cSRA, and both srf-load-era
    /// schemas), including the five repaired in #120.
    pub truncated_spots: AtomicU64,
}

impl IntegrityDiag {
    /// Return `true` if any counter is non-zero.
    pub fn any(&self) -> bool {
        self.quality_length_mismatches.load(Ordering::Relaxed) != 0
            || self.quality_invalid_bytes.load(Ordering::Relaxed) != 0
            || self.quality_overruns.load(Ordering::Relaxed) != 0
            || self.quality_blob_length_mismatch.load(Ordering::Relaxed) != 0
            || self.sequence_blob_length_mismatch.load(Ordering::Relaxed) != 0
            || self.base_count_mismatch.load(Ordering::Relaxed) != 0
            || self.spot_count_mismatch.load(Ordering::Relaxed) != 0
            || self.quality_histogram_mismatch.load(Ordering::Relaxed) != 0
            || self.all_zero_quality_blobs.load(Ordering::Relaxed) != 0
            || self.paired_spot_violations.load(Ordering::Relaxed) != 0
            || self.truncated_spots.load(Ordering::Relaxed) != 0
    }

    /// Return `true` if any counter that should abort a strict-mode run is
    /// non-zero. Excludes [`Self::all_zero_quality_blobs`] (expected for
    /// SRA-lite archives, which ship synthesized quality by design) and
    /// [`Self::truncated_spots`] (already covered — see that field's docs for
    /// why it cannot fire without a strict-fatal counter firing alongside it).
    pub fn any_strict_fatal(&self) -> bool {
        self.quality_length_mismatches.load(Ordering::Relaxed) != 0
            || self.quality_invalid_bytes.load(Ordering::Relaxed) != 0
            || self.quality_overruns.load(Ordering::Relaxed) != 0
            || self.quality_blob_length_mismatch.load(Ordering::Relaxed) != 0
            || self.sequence_blob_length_mismatch.load(Ordering::Relaxed) != 0
            || self.base_count_mismatch.load(Ordering::Relaxed) != 0
            || self.spot_count_mismatch.load(Ordering::Relaxed) != 0
            || self.quality_histogram_mismatch.load(Ordering::Relaxed) != 0
            || self.paired_spot_violations.load(Ordering::Relaxed) != 0
    }

    /// Human-readable summary used by pipeline stats and stats.json.
    pub fn summary(&self) -> String {
        format!(
            "quality_length_mismatches={}, quality_invalid_bytes={}, quality_overruns={}, \
             quality_blob_length_mismatch={}, sequence_blob_length_mismatch={}, \
             base_count_mismatch={}, spot_count_mismatch={}, \
             quality_histogram_mismatch={}, \
             all_zero_quality_blobs={}, paired_spot_violations={}, \
             truncated_spots={}",
            self.quality_length_mismatches.load(Ordering::Relaxed),
            self.quality_invalid_bytes.load(Ordering::Relaxed),
            self.quality_overruns.load(Ordering::Relaxed),
            self.quality_blob_length_mismatch.load(Ordering::Relaxed),
            self.sequence_blob_length_mismatch.load(Ordering::Relaxed),
            self.base_count_mismatch.load(Ordering::Relaxed),
            self.spot_count_mismatch.load(Ordering::Relaxed),
            self.quality_histogram_mismatch.load(Ordering::Relaxed),
            self.all_zero_quality_blobs.load(Ordering::Relaxed),
            self.paired_spot_violations.load(Ordering::Relaxed),
            self.truncated_spots.load(Ordering::Relaxed),
        )
    }
}

// ---------------------------------------------------------------------------
// Data model
// ---------------------------------------------------------------------------

/// A single spot (row) from an SRA file, containing one or more reads.
pub struct SpotRecord {
    /// Spot name/ID (ASCII bytes).
    pub name: Vec<u8>,
    /// Concatenated bases for all reads in the spot.
    pub sequence: Vec<u8>,
    /// Concatenated quality scores (Phred+33 ASCII) for all reads.
    pub quality: Vec<u8>,
    /// Length of each read segment within `sequence`/`quality`.
    pub read_lengths: Vec<u32>,
    /// Read type per segment, as INSDC `xread_type` bits: bit 0 is the
    /// biological flag (0 = technical, 1 = biological) and bits 1-2 carry
    /// orientation (`FORWARD` = 2, `REVERSE` = 4). Read it through
    /// [`read_is_biological`] rather than comparing against 0.
    pub read_types: Vec<u8>,
    /// Read filter per segment: 0 = pass, 1 = reject.
    pub read_filter: Vec<u8>,
    /// Barcode / sample group (may be empty).
    pub spot_group: Vec<u8>,
    /// `LINKAGE_GROUP` (cell barcode / UMI tags); empty unless the decode
    /// path was asked for it (`$lg` in a defline template).
    pub linkage_group: Vec<u8>,
}

/// Split mode for FASTQ output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitMode {
    /// Paired reads go to `_1`/`_2` files; unpaired to `_0` (or single file).
    Split3,
    /// Nth read goes to Nth output file.
    SplitFiles,
    /// All reads from a spot go to a single file.
    SplitSpot,
    /// R1/R2 alternate in a single file.
    Interleaved,
}

impl fmt::Display for SplitMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SplitMode::Split3 => write!(f, "split-3"),
            SplitMode::SplitFiles => write!(f, "split-files"),
            SplitMode::SplitSpot => write!(f, "split-spot"),
            SplitMode::Interleaved => write!(f, "interleaved"),
        }
    }
}

/// Configuration for FASTQ formatting.
pub struct FastqConfig {
    /// Which split strategy to use.
    pub split_mode: SplitMode,
    /// Skip technical reads (default: `true`).
    pub skip_technical: bool,
    /// Discard reads shorter than this length, if set.
    pub min_read_len: Option<u32>,
    /// Keep only reads whose `READ_FILTER` equals this value, if set.
    pub read_filter: Option<ReadFilter>,
    /// Output FASTA instead of FASTQ (drops quality line).
    pub fasta: bool,
    /// Suffix style for paired/split output filenames.
    pub paired_suffix: PairedSuffix,
    /// Optional custom defline template (`--seq-defline`). When `Some`, it
    /// replaces the built-in `{run}.{spot} {desc} length={len}` defline and
    /// the split-spot/interleaved `<spot>/<mate>` labeling is bypassed (the
    /// template's `$ri` distinguishes mates instead).
    pub seq_defline: Option<DeflineTemplate>,
    /// Optional custom `+`-line template (`--qual-defline`). `None` mirrors
    /// the sequence defline. Ignored for FASTA output.
    pub qual_defline: Option<DeflineTemplate>,
    /// Restrict output to spots `first..=last` (1-based, inclusive), i.e.
    /// fastq-dump `-N`/`-X`. `None` converts every spot.
    pub spot_range: Option<(u64, u64)>,
}

impl Default for FastqConfig {
    fn default() -> Self {
        Self {
            split_mode: SplitMode::Split3,
            skip_technical: true,
            min_read_len: None,
            read_filter: None,
            fasta: false,
            paired_suffix: PairedSuffix::Numeric,
            seq_defline: None,
            qual_defline: None,
            spot_range: None,
        }
    }
}

/// A fully formatted FASTQ record ready to be written.
///
/// Contains the complete `@defline\nsequence\n+\nquality\n` block as raw bytes.
pub struct FastqRecord {
    /// The complete FASTQ record bytes.
    pub data: Vec<u8>,
}

/// Output routing -- which "file slot" a record belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutputSlot {
    /// Single output file (used by SplitSpot mode).
    Single,
    /// `_1.fastq[.gz]` (first mate of a pair).
    Read1,
    /// `_2.fastq[.gz]` (second mate of a pair).
    Read2,
    /// `.fastq[.gz]` or `_0` (unpaired reads in Split3).
    Unpaired,
    /// `_N.fastq[.gz]` (Nth read in SplitFiles mode, 0-indexed).
    ReadN(u32),
}

/// Value of the INSDC `READ_FILTER` column (`fastq-dump -R` semantics).
///
/// With `--read-filter <value>` only reads whose `READ_FILTER` equals that
/// value are written. The numeric codes are the `INSDC:SRA:read_filter`
/// values; a read of a run without a `READ_FILTER` column counts as `Pass`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadFilter {
    /// Read passed the platform quality filter (0).
    Pass = 0,
    /// Read was rejected by the platform quality filter (1).
    Reject = 1,
    /// Read was rejected by the submitter's criteria (2).
    Criteria = 2,
    /// Read was redacted (3).
    Redacted = 3,
}

impl ReadFilter {
    /// The `INSDC:SRA:read_filter` code stored in the column.
    pub fn code(self) -> u8 {
        self as u8
    }
}

impl std::fmt::Display for ReadFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ReadFilter::Pass => "pass",
            ReadFilter::Reject => "reject",
            ReadFilter::Criteria => "criteria",
            ReadFilter::Redacted => "redacted",
        })
    }
}

/// Filename suffix style for paired / split FASTQ outputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PairedSuffix {
    /// `_1.fastq` / `_2.fastq` (default; matches fasterq-dump and ENA filenames).
    #[default]
    Numeric,
    /// `_R1.fastq` / `_R2.fastq` (matches Illumina BCL output convention).
    R,
}

// ---------------------------------------------------------------------------
// Core formatting
// ---------------------------------------------------------------------------

/// Minimum valid quality byte in Phred+33 encoding (ASCII `!`).
const MIN_QUAL_BYTE: u8 = 33;
/// Maximum valid quality byte in Phred+33 encoding (ASCII `~`).
const MAX_QUAL_BYTE: u8 = 126;
/// Fallback quality byte used when quality data is invalid or missing.
/// Phred 30 + 33 = ASCII `?`.
const FALLBACK_QUAL_BYTE: u8 = b'?';

/// Format a single read segment into a [`FastqRecord`].
///
/// Defline format matches fasterq-dump: `@{run}.{spot_num} {name} length={len}`
/// when an original read name is present, or `@{run}.{spot_num} length={len}`
/// when it is absent (fasterq-dump omits the name field rather than repeating
/// the spot number). The `+` line repeats the defline content.
///
/// Bases with Phred quality 0 (ASCII `!`) are replaced with `N` to match
/// the NCBI convention for no-call bases stored in 2na encoding.
///
/// Quality is validated: if its length differs from the sequence, it is
/// padded or truncated to match. Any byte outside the valid Phred+33
/// range `[33, 126]` is replaced with `?` (Q30).
pub fn format_read(
    run_name: &str,
    spot_number: &[u8],
    original_name: Option<&[u8]>,
    sequence: &[u8],
    quality: &[u8],
) -> FastqRecord {
    format_read_with_diag(
        run_name,
        spot_number,
        original_name,
        sequence,
        quality,
        None,
    )
}

/// Variant of [`format_read`] that increments counters on a shared
/// [`IntegrityDiag`] instead of emitting per-event tracing warnings. The
/// pipeline uses this on the hot path to avoid log spam while still surfacing
/// exact counts to the user at run completion.
pub fn format_read_with_diag(
    run_name: &str,
    spot_number: &[u8],
    original_name: Option<&[u8]>,
    sequence: &[u8],
    quality: &[u8],
    diag: Option<&IntegrityDiag>,
) -> FastqRecord {
    let mut data = Vec::new();
    append_fastq_record(
        &mut data,
        run_name,
        spot_number,
        original_name,
        sequence,
        quality,
        None,
        diag,
    );
    FastqRecord { data }
}

/// Append a FASTQ record to `out` — the hot-path variant that avoids
/// allocating a fresh `Vec<u8>` per call.
///
/// Semantics match [`format_read_with_diag`]. The defline is constructed
/// once and copied to the `+` line via [`Vec::extend_from_within`], saving
/// one round of `itoa` + string concatenation per record.
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn append_fastq_record(
    out: &mut Vec<u8>,
    run_name: &str,
    spot_number: &[u8],
    original_name: Option<&[u8]>,
    sequence: &[u8],
    quality: &[u8],
    qual_line: Option<QualLine<'_>>,
    diag: Option<&IntegrityDiag>,
) {
    let len = sequence.len();
    let description = original_name;
    let quality = repair_quality(quality, len, diag);

    let mut itoa_buf = itoa::Buffer::new();
    let len_str = itoa_buf.format(len);
    let defline_body_len = defline_body_len(run_name, spot_number, description, len_str);

    // Reserve up front: @defline\nseq\n+defline\nqual\n.
    out.reserve(1 + defline_body_len + 1 + len + 2 + defline_body_len + 1 + len + 1);

    out.push(b'@');
    let body_start = out.len();
    append_defline_body(out, run_name, spot_number, description, len_str);
    let body_end = out.len();
    out.push(b'\n');

    out.extend_from_slice(sequence);
    out.push(b'\n');

    // + line repeats defline (single intra-Vec memcpy, no re-formatting)
    // unless `--qual-defline` supplies its own template.
    out.push(b'+');
    if let Some(q) = qual_line {
        q.append(out, run_name, original_name, len);
    } else {
        out.extend_from_within(body_start..body_end);
    }
    out.push(b'\n');

    out.extend_from_slice(&quality);
    out.push(b'\n');
}

/// Scan `q` for any byte outside `[33, 126]`. Written as a branchless OR
/// fold so LLVM vectorizes it (the earlier `.iter().any()` short-circuits
/// on first match, which blocks auto-vectorization and made this the top
/// self-time hotspot in `append_fastq_record`).
#[inline]
fn any_invalid_quality_byte(q: &[u8]) -> bool {
    // Valid bytes are 33..=126. `b.wrapping_sub(33)` is in 0..=93 iff valid,
    // so `> 93` flags everything outside the range in one comparison.
    let mut bad: u8 = 0;
    for &b in q {
        bad |= (b.wrapping_sub(MIN_QUAL_BYTE) > (MAX_QUAL_BYTE - MIN_QUAL_BYTE)) as u8;
    }
    bad != 0
}

/// Quality validation: returns the input unchanged on the fast path, or a
/// corrected owned Vec on pad/sanitize. Keeps [`append_fastq_record`]'s top
/// level short and lets the hot path `Cow::Borrowed` straight through.
fn repair_quality<'a>(
    quality: &'a [u8],
    len: usize,
    diag: Option<&IntegrityDiag>,
) -> std::borrow::Cow<'a, [u8]> {
    use std::borrow::Cow;

    if quality.len() != len {
        if let Some(d) = diag {
            d.quality_length_mismatches.fetch_add(1, Ordering::Relaxed);
        } else {
            tracing::warn!(
                "quality length ({}) != sequence length ({}) for spot; padding/truncating",
                quality.len(),
                len,
            );
        }
        let mut q = quality[..quality.len().min(len)].to_vec();
        q.resize(len, FALLBACK_QUAL_BYTE);
        return Cow::Owned(q);
    }

    if any_invalid_quality_byte(quality) {
        if let Some(d) = diag {
            d.quality_invalid_bytes.fetch_add(1, Ordering::Relaxed);
        } else {
            tracing::warn!("quality contains invalid bytes outside [33, 126] range; sanitizing");
        }
        let corrected: Vec<u8> = quality
            .iter()
            .map(|&b| {
                if (MIN_QUAL_BYTE..=MAX_QUAL_BYTE).contains(&b) {
                    b
                } else {
                    FALLBACK_QUAL_BYTE
                }
            })
            .collect();
        return Cow::Owned(corrected);
    }

    Cow::Borrowed(quality)
}

/// Shared defline body, used by both the `@` line and the `>` line (FASTA).
///
/// Matches fasterq-dump's default templates (`dflt_seq_defline`): when a
/// spot name is present it emits `{run}.{spot} {name} length={len}`
/// (`DSD_FASTQ_USE_NAME`); when there is no NAME column it omits the name
/// field entirely — `{run}.{spot} length={len}` (`DSD_FASTQ_NO_NAME`) — rather
/// than substituting the spot id.
fn append_defline_body(
    out: &mut Vec<u8>,
    run_name: &str,
    spot_number: &[u8],
    description: Option<&[u8]>,
    len_str: &str,
) {
    out.extend_from_slice(run_name.as_bytes());
    out.push(b'.');
    out.extend_from_slice(spot_number);
    if let Some(desc) = description {
        out.push(b' ');
        out.extend_from_slice(desc);
    }
    out.extend_from_slice(b" length=");
    out.extend_from_slice(len_str.as_bytes());
}

/// Byte length of the defline body (no `@`/`>` prefix, no trailing `\n`).
fn defline_body_len(
    run_name: &str,
    spot_number: &[u8],
    description: Option<&[u8]>,
    len_str: &str,
) -> usize {
    let desc_len = description.map_or(0, |d| 1 + d.len());
    run_name.len() + 1 + spot_number.len() + desc_len + 8 + len_str.len()
}

/// Format a single read segment into a FASTA record (no quality line).
///
/// Defline format: `>{run}.{spot_num} {description} length={len}`
///
/// Bases with Phred quality 0 are NOT replaced with N in FASTA mode since
/// no quality information is available to the caller.
pub fn format_fasta_read(
    run_name: &str,
    spot_number: &[u8],
    original_name: Option<&[u8]>,
    sequence: &[u8],
) -> FastqRecord {
    let mut data = Vec::new();
    append_fasta_record(&mut data, run_name, spot_number, original_name, sequence);
    FastqRecord { data }
}

/// Append a FASTA record to `out` — hot-path variant that avoids a
/// per-record Vec allocation. Semantics match [`format_fasta_read`].
#[inline]
pub fn append_fasta_record(
    out: &mut Vec<u8>,
    run_name: &str,
    spot_number: &[u8],
    original_name: Option<&[u8]>,
    sequence: &[u8],
) {
    let len = sequence.len();
    let description = original_name;

    let mut itoa_buf = itoa::Buffer::new();
    let len_str = itoa_buf.format(len);
    let defline_body_len = defline_body_len(run_name, spot_number, description, len_str);

    // >defline\nseq\n
    out.reserve(1 + defline_body_len + 1 + len + 1);

    out.push(b'>');
    append_defline_body(out, run_name, spot_number, description, len_str);
    out.push(b'\n');

    out.extend_from_slice(sequence);
    out.push(b'\n');
}

/// INSDC `xread_type` bit 0: set for biological reads, clear for technical.
const READ_TYPE_BIOLOGICAL: u8 = 1;

/// Whether read `i` of a spot is biological, given the spot's READ_TYPE row.
///
/// Bits 1-2 of `xread_type` carry orientation (`FORWARD` = 2, `REVERSE` = 4),
/// so a plain `!= 0` test misreads `BIOLOGICAL|FORWARD` (3) as technical. A
/// read with no READ_TYPE entry is biological, matching fasterq-dump's
/// `num_read_type > read_id_0` guard in `tbl_join.c`.
pub fn read_is_biological(read_types: &[u8], i: usize) -> bool {
    match read_types.get(i) {
        Some(&rtype) => rtype & READ_TYPE_BIOLOGICAL != 0,
        None => true,
    }
}

/// How records are rendered, independent of where the spot came from.
///
/// Both decode paths (plain SRA in `pipeline::blob_decode`, cSRA through
/// [`format_spot`]) hand this plus a [`SegmentRecord`] to
/// [`append_segment_record`], so a rendering rule — FASTA vs FASTQ, custom
/// deflines, the `/MATE` suffix — lives in exactly one place.
#[derive(Clone, Copy)]
pub(crate) struct RecordStyle<'a> {
    pub fasta: bool,
    pub seq_defline: Option<&'a DeflineTemplate>,
    pub qual_defline: Option<&'a DeflineTemplate>,
}

impl<'a> From<&'a FastqConfig> for RecordStyle<'a> {
    fn from(c: &'a FastqConfig) -> Self {
        Self {
            fasta: c.fasta,
            seq_defline: c.seq_defline.as_ref(),
            qual_defline: c.qual_defline.as_ref(),
        }
    }
}

/// One read segment plus everything needed to name it.
pub(crate) struct SegmentRecord<'a> {
    pub run_name: &'a str,
    /// Bare spot number (`$si`), never the mate-suffixed label.
    pub spot_number: &'a [u8],
    /// 1-based read index within the spot, before filtering (`$ri`, and the
    /// `/MATE` suffix in split-spot/interleaved output).
    pub mate_idx: u32,
    /// The NAME column value, if any (`$sn`).
    pub original_name: Option<&'a [u8]>,
    /// Default-defline description: the original name, the synthesized spot
    /// number, or `None` when the table has no NAME column.
    pub description: Option<&'a [u8]>,
    /// The spot's `LINKAGE_GROUP` (`$lg`); empty when absent.
    pub linkage_group: &'a [u8],
    /// The spot's `SPOT_GROUP` (`$sg`); empty when absent.
    pub spot_group: &'a [u8],
    pub sequence: &'a [u8],
    /// Ignored (and may be empty) for FASTA output.
    pub quality: &'a [u8],
}

/// Append one segment's record to `out`.
///
/// For the default defline in `split-spot`/`interleaved` modes the label is
/// `<spot>/<mate>` — fasterq-dump's `@RUN.SPOT/MATE DESC …` — so mates of a
/// spot are distinguishable in the single stream. The mate is the read's
/// *original* 1-based index (pre-filter), so an archive whose read 1 is
/// technical-only still emits the biological read as `/2`. The description
/// is forced concrete (name, else spot number) so the suffix cannot leak
/// into it. A custom `--seq-defline` bypasses all of that: the template's
/// `$ri` distinguishes mates instead.
#[inline]
pub(crate) fn append_segment_record(
    out: &mut Vec<u8>,
    style: RecordStyle<'_>,
    split_mode: SplitMode,
    seg: &SegmentRecord<'_>,
    diag: Option<&IntegrityDiag>,
) {
    if let Some(tmpl) = style.seq_defline {
        append_record_templated(
            out,
            tmpl,
            style.fasta,
            seg.run_name,
            seg.spot_number,
            seg.mate_idx,
            seg.original_name,
            seg.linkage_group,
            seg.spot_group,
            seg.sequence,
            seg.quality,
            style.qual_defline,
            diag,
        );
        return;
    }

    let suffixed = matches!(split_mode, SplitMode::Interleaved | SplitMode::SplitSpot);
    // `<spot>/<mate>` is built on the stack: this runs per record on the
    // decode hot path, and spot numbers + mate indexes are short.
    let mut stack = [0u8; 48];
    let mut heap: Vec<u8>;
    let label: &[u8] = if suffixed {
        let mut itoa_buf = itoa::Buffer::new();
        let mate = itoa_buf.format(seg.mate_idx).as_bytes();
        let n = seg.spot_number.len() + 1 + mate.len();
        let dst: &mut [u8] = if n <= stack.len() {
            &mut stack[..n]
        } else {
            heap = vec![0u8; n];
            &mut heap[..]
        };
        dst[..seg.spot_number.len()].copy_from_slice(seg.spot_number);
        dst[seg.spot_number.len()] = b'/';
        dst[seg.spot_number.len() + 1..].copy_from_slice(mate);
        dst
    } else {
        seg.spot_number
    };
    let description = if suffixed {
        seg.description.or(Some(seg.spot_number))
    } else {
        seg.description
    };

    if style.fasta {
        append_fasta_record(out, seg.run_name, label, description, seg.sequence);
    } else {
        append_fastq_record(
            out,
            seg.run_name,
            label,
            description,
            seg.sequence,
            seg.quality,
            style.qual_defline.map(|template| QualLine {
                template,
                spot_id: seg.spot_number,
                read_id: seg.mate_idx,
                linkage_group: seg.linkage_group,
                spot_group: seg.spot_group,
            }),
            diag,
        );
    }
}

/// A read segment extracted from a spot, after filtering.
struct ReadSegment<'a> {
    sequence: &'a [u8],
    quality: &'a [u8],
    /// 1-based read index within the spot, before filtering (the `$ri`
    /// value for custom deflines).
    mate_idx: u32,
    /// Whether this segment's READ_TYPE marks it biological. Technical
    /// segments only survive filtering under `--include-technical`, but
    /// split-3 still counts biological reads to decide pairing.
    biological: bool,
}

/// Destination slot for one surviving read segment.
///
/// Mirrors fasterq-dump's `tbl_join.c`, where the two split modes number
/// their output files differently:
///
/// - `--split-files` (`print_fastq_n_reads_split_file`) bumps `write_id_1`
///   once per *slot*, outside the filter branch, so a read always lands in
///   the file matching its original READ_LEN position. Zero-length,
///   technical, and too-short reads still consume their file number — a
///   spot of `[0, 150]` writes to `_2`, never `_1`.
/// - `--split-3` (`print_fastq_n_reads_split_3`) bumps `write_id_1` only for
///   reads it actually emits, so survivors compact into `_1.._N`; and when
///   the spot holds fewer than two biological reads it forces `write_id_1`
///   to 0, sending everything to the unpaired file.
///
/// `mate_idx` is the 1-based original slot, `emit_idx` the 0-based position
/// among surviving segments, `bio_reads` the number of biological reads that
/// passed the zero-length and min-length filters, and `spot_reads` the number
/// of reads the spot holds *before* any filtering.
///
/// `spot_reads` is what decides the `--split-files` filename. fasterq-dump
/// suffixes by mate index there, except when the archive stores a single read
/// per spot, where it writes a bare `ACC.fastq`. It is the stored read count
/// that matters, not how many survive filtering: on DRR004435 a 2 bp adapter
/// is dropped and only mate 2 survives, and fasterq-dump still writes
/// `DRR004435_2.fastq` — so keying this off `bio_reads` would rename that file.
pub(crate) fn slot_for_segment(
    split_mode: SplitMode,
    mate_idx: u32,
    emit_idx: usize,
    bio_reads: usize,
    spot_reads: usize,
) -> OutputSlot {
    match split_mode {
        SplitMode::SplitFiles => {
            if spot_reads < 2 {
                OutputSlot::Unpaired
            } else {
                OutputSlot::ReadN(mate_idx.saturating_sub(1))
            }
        }
        SplitMode::Split3 => {
            if bio_reads < 2 {
                OutputSlot::Unpaired
            } else {
                match emit_idx {
                    0 => OutputSlot::Read1,
                    1 => OutputSlot::Read2,
                    n => OutputSlot::ReadN(n as u32),
                }
            }
        }
        SplitMode::Interleaved | SplitMode::SplitSpot => OutputSlot::Single,
    }
}

/// Format a spot into FASTQ records, routing each to the appropriate output slot.
///
/// Returns `(OutputSlot, FastqRecord)` pairs. The caller is responsible for
/// writing each record to the file corresponding to its slot.
///
/// Filtering rules applied in order:
/// 1. Zero-length reads are dropped.
/// 2. Technical reads are dropped when `config.skip_technical` is `true`.
/// 3. Reads shorter than `config.min_read_len` are dropped.
///
/// Surviving segments are then routed by [`slot_for_segment`]; note that
/// dropping a read never renumbers the files in `--split-files` mode.
pub fn format_spot(
    spot: &SpotRecord,
    run_name: &str,
    config: &FastqConfig,
) -> Vec<(OutputSlot, FastqRecord)> {
    let segments = filter_spot_segments(spot, config);
    if segments.is_empty() {
        return Vec::new();
    }
    route_segments_to_slots(
        &segments,
        &spot.name,
        &spot.linkage_group,
        &spot.spot_group,
        run_name,
        config,
        spot.read_lengths.len(),
    )
}

/// Byte span of one surviving read within a spot's concatenated
/// sequence/quality, plus what routing needs to know about it.
#[derive(Clone, Copy)]
struct SegmentSpan {
    start: usize,
    len: usize,
    mate_idx: u32,
    biological: bool,
}

/// The per-read filters shared by every spot formatter: bounds, zero-length,
/// technical, min-length. Pushes the survivors onto `out` (cleared first).
fn filter_spans(
    read_lengths: &[u32],
    read_types: &[u8],
    read_filter: &[u8],
    seq_len: usize,
    qual_len: usize,
    config: &FastqConfig,
    out: &mut Vec<SegmentSpan>,
) {
    out.clear();
    let mut offset: usize = 0;

    for (i, &rlen) in read_lengths.iter().enumerate() {
        let rlen = rlen as usize;
        let end = offset + rlen;

        // Bounds check: if the read extends past our data, skip it.
        // FASTA output ignores quality bytes, so empty quality is valid there.
        if end > seq_len || (!config.fasta && end > qual_len) {
            break;
        }

        let start = offset;
        offset = end;

        // Filter: skip zero-length reads — fasterq-dump drops these.
        // (Some SRA schemas store empty placeholder segments alongside
        // real reads; including them inflates the apparent segment count
        // and mis-routes single-end spots into `_1.fastq`/`_2.fastq`.)
        if rlen == 0 {
            continue;
        }

        let biological = read_is_biological(read_types, i);

        // Filter: skip technical reads if configured.
        if config.skip_technical && !biological {
            continue;
        }

        // Filter: keep only reads with the requested READ_FILTER value
        // (`--read-filter`); a run without the column counts as `pass`.
        if let Some(want) = config.read_filter
            && read_filter.get(i).copied().unwrap_or(0) != want.code()
        {
            continue;
        }

        // Filter: skip reads shorter than the minimum length.
        if let Some(min_len) = config.min_read_len
            && (rlen as u32) < min_len
        {
            continue;
        }

        out.push(SegmentSpan {
            start,
            len: rlen,
            mate_idx: (i + 1) as u32,
            biological,
        });
    }
}

/// Split a spot's concatenated sequence/quality into per-read segments,
/// applying the filters governed by [`FastqConfig`] (zero-length, technical,
/// min-length). Extracted from [`format_spot`] so the filter invariants can
/// be tested without also exercising the output-slot routing.
fn filter_spot_segments<'a>(spot: &'a SpotRecord, config: &FastqConfig) -> Vec<ReadSegment<'a>> {
    let mut spans = Vec::with_capacity(spot.read_lengths.len());
    filter_spans(
        &spot.read_lengths,
        &spot.read_types,
        &spot.read_filter,
        spot.sequence.len(),
        spot.quality.len(),
        config,
        &mut spans,
    );
    spans
        .into_iter()
        .map(|sp| ReadSegment {
            sequence: &spot.sequence[sp.start..sp.start + sp.len],
            quality: &spot.quality[sp.start..sp.start + sp.len],
            mate_idx: sp.mate_idx,
            biological: sp.biological,
        })
        .collect()
}

/// Everything about one spot that [`append_spot`] reads, borrowed so the
/// caller can keep reusing its own buffers.
pub struct SpotParts<'a> {
    /// Spot number, as ASCII.
    pub name: &'a [u8],
    pub linkage_group: &'a [u8],
    /// Concatenated bases of every read (ASCII).
    pub sequence: &'a [u8],
    /// Concatenated Phred+33 quality of every read.
    pub quality: &'a [u8],
    pub read_lengths: &'a [u32],
    pub read_types: &'a [u8],
    /// Per-read `READ_FILTER` values; empty means every read is `pass`.
    pub read_filter: &'a [u8],
}

/// Accumulated record bytes for one output slot.
pub struct SlotBuf {
    pub slot: OutputSlot,
    pub bytes: Vec<u8>,
    pub records: u64,
}

/// Per-slot output buffers filled by [`append_spot`]. A spot touches at most
/// a handful of slots, so lookup is a linear scan.
#[derive(Default)]
pub struct SlotBufs {
    bufs: Vec<SlotBuf>,
    spans: Vec<SegmentSpan>,
}

impl SlotBufs {
    fn buf_for(&mut self, slot: OutputSlot) -> &mut SlotBuf {
        let i = match self.bufs.iter().position(|b| b.slot == slot) {
            Some(i) => i,
            None => {
                self.bufs.push(SlotBuf {
                    slot,
                    bytes: Vec::new(),
                    records: 0,
                });
                self.bufs.len() - 1
            }
        };
        &mut self.bufs[i]
    }

    /// Hand back the accumulated buffers, leaving this empty.
    pub fn take(&mut self) -> Vec<SlotBuf> {
        std::mem::take(&mut self.bufs)
    }
}

/// [`format_spot`] without the intermediate allocations: filters and routes
/// the spot's reads exactly as `format_spot` does, but renders each record
/// straight onto the slot's buffer in `out`.
pub fn append_spot(out: &mut SlotBufs, spot: &SpotParts<'_>, run_name: &str, config: &FastqConfig) {
    let mut spans = std::mem::take(&mut out.spans);
    filter_spans(
        spot.read_lengths,
        spot.read_types,
        spot.read_filter,
        spot.sequence.len(),
        spot.quality.len(),
        config,
        &mut spans,
    );
    let style = RecordStyle::from(config);
    let bio_reads = spans.iter().filter(|s| s.biological).count();
    for (emit_idx, sp) in spans.iter().enumerate() {
        let slot = slot_for_segment(
            config.split_mode,
            sp.mate_idx,
            emit_idx,
            bio_reads,
            spot.read_lengths.len(),
        );
        let range = sp.start..sp.start + sp.len;
        let buf = out.buf_for(slot);
        // cSRA's SEQUENCE table carries no NAME column, so the spot number
        // doubles as the name (see `route_segments_to_slots`).
        append_segment_record(
            &mut buf.bytes,
            style,
            config.split_mode,
            &SegmentRecord {
                run_name,
                spot_number: spot.name,
                mate_idx: sp.mate_idx,
                original_name: Some(spot.name),
                description: Some(spot.name),
                linkage_group: spot.linkage_group,
                spot_group: b"",
                sequence: &spot.sequence[range.clone()],
                quality: if config.fasta {
                    &[]
                } else {
                    &spot.quality[range]
                },
            },
            None,
        );
        buf.records += 1;
    }
    out.spans = spans;
}

/// Format the filtered `segments` and pair each with its [`slot_for_segment`]
/// destination. Extracted from [`format_spot`] so the record-formatting
/// concern stays separate from the slot-numbering rules.
fn route_segments_to_slots(
    segments: &[ReadSegment<'_>],
    spot_name: &[u8],
    linkage_group: &[u8],
    spot_group: &[u8],
    run_name: &str,
    config: &FastqConfig,
    spot_reads: usize,
) -> Vec<(OutputSlot, FastqRecord)> {
    let mut results = Vec::with_capacity(segments.len());
    let style = RecordStyle::from(config);
    let format = |seg: &ReadSegment<'_>| {
        // cSRA's SEQUENCE table carries no NAME column, so fasterq-dump
        // synthesizes the spot id as the name (`DSD_FASTQ_SYN_NAME`) rather
        // than omitting the field — same rule the plain decode path applies
        // in `blob_decode`. `spot_name` is the spot number here.
        let mut data = Vec::new();
        append_segment_record(
            &mut data,
            style,
            config.split_mode,
            &SegmentRecord {
                run_name,
                spot_number: spot_name,
                mate_idx: seg.mate_idx,
                original_name: Some(spot_name),
                description: Some(spot_name),
                linkage_group,
                spot_group,
                sequence: seg.sequence,
                quality: seg.quality,
            },
            None,
        );
        FastqRecord { data }
    };

    let bio_reads = segments.iter().filter(|s| s.biological).count();
    for (emit_idx, seg) in segments.iter().enumerate() {
        let slot = slot_for_segment(
            config.split_mode,
            seg.mate_idx,
            emit_idx,
            bio_reads,
            spot_reads,
        );
        results.push((slot, format(seg)));
    }

    results
}

// ---------------------------------------------------------------------------
// Compression mode
// ---------------------------------------------------------------------------

/// Compression mode for output files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionMode {
    /// No compression.
    None,
    /// Gzip compression (parallel pigz-style).
    Gzip { level: u32 },
    /// Zstd compression (native multi-threaded).
    Zstd { level: i32, threads: u32 },
}

// ---------------------------------------------------------------------------
// Output filename generation
// ---------------------------------------------------------------------------

/// Generate an output file name for a given slot.
///
/// Examples (FASTQ, gzip):
/// - `OutputSlot::Single`   -> `SRR123456.fastq.gz`
/// - `OutputSlot::Read1`    -> `SRR123456_1.fastq.gz`
///
/// Examples (FASTA, zstd):
/// - `OutputSlot::Single`   -> `SRR123456.fasta.zst`
pub fn output_filename(
    accession: &str,
    slot: OutputSlot,
    fasta: bool,
    compression: &CompressionMode,
    suffix: PairedSuffix,
) -> String {
    let base = if fasta { ".fasta" } else { ".fastq" };
    let ext = match compression {
        CompressionMode::None => base.to_string(),
        CompressionMode::Gzip { .. } => format!("{base}.gz"),
        CompressionMode::Zstd { .. } => format!("{base}.zst"),
    };
    let sep = match suffix {
        PairedSuffix::Numeric => "_",
        PairedSuffix::R => "_R",
    };
    match slot {
        OutputSlot::Single => format!("{accession}{ext}"),
        OutputSlot::Read1 => format!("{accession}{sep}1{ext}"),
        OutputSlot::Read2 => format!("{accession}{sep}2{ext}"),
        // Matches fasterq-dump: split-3 orphans and single-end runs both
        // land in `{accession}.fastq` (no `_0` suffix).
        OutputSlot::Unpaired => format!("{accession}{ext}"),
        // ReadN is 0-indexed internally but 1-indexed in the filename to match
        // the convention used by SRA tools (read number, not array index).
        OutputSlot::ReadN(n) => format!("{accession}{sep}{}{ext}", n + 1),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /// INSDC `xread_type` values, spelled out so the fixtures below read as
    /// read-type tables rather than bare 0/1 columns.
    const BIO: u8 = 1;
    const TECH: u8 = 0;

    /// Build a simple single-read spot with the given sequence.
    fn single_read_spot(name: &[u8], seq: &[u8], qual: &[u8]) -> SpotRecord {
        let len = seq.len() as u32;
        SpotRecord {
            name: name.to_vec(),
            sequence: seq.to_vec(),
            quality: qual.to_vec(),
            read_lengths: vec![len],
            read_types: vec![BIO],
            read_filter: vec![0], // pass
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        }
    }

    /// Build a paired-read spot (two biological reads concatenated).
    #[test]
    fn read_filter_keeps_only_matching_reads() {
        let kept = |want, filters: &[u8]| {
            let cfg = FastqConfig {
                read_filter: Some(want),
                ..FastqConfig::default()
            };
            let mut spans = Vec::new();
            filter_spans(&[2, 2], &[1, 1], filters, 4, 4, &cfg, &mut spans);
            spans.iter().map(|s| s.mate_idx).collect::<Vec<_>>()
        };
        assert_eq!(kept(ReadFilter::Pass, &[0, 1]), [1]);
        assert_eq!(kept(ReadFilter::Reject, &[0, 1]), [2]);
        // No column: every read counts as `pass`.
        assert_eq!(kept(ReadFilter::Pass, &[]), [1, 2]);
        assert!(kept(ReadFilter::Reject, &[]).is_empty());
    }

    #[test]
    fn append_spot_matches_format_spot() {
        let mut spot = paired_read_spot(b"7", b"AACC", b"IIII", b"GGTTA", b"?????");
        spot.read_lengths.push(0);
        spot.read_types.push(0);
        for mode in [
            SplitMode::Split3,
            SplitMode::SplitFiles,
            SplitMode::SplitSpot,
            SplitMode::Interleaved,
        ] {
            for min_read_len in [None, Some(5)] {
                let cfg = FastqConfig {
                    split_mode: mode,
                    min_read_len,
                    ..FastqConfig::default()
                };
                let mut want: Vec<(OutputSlot, Vec<u8>, u64)> = Vec::new();
                for (slot, rec) in format_spot(&spot, "RUN", &cfg) {
                    match want.iter_mut().find(|w| w.0 == slot) {
                        Some(w) => {
                            w.1.extend_from_slice(&rec.data);
                            w.2 += 1;
                        }
                        None => want.push((slot, rec.data, 1)),
                    }
                }
                let mut out = SlotBufs::default();
                append_spot(
                    &mut out,
                    &SpotParts {
                        name: &spot.name,
                        linkage_group: &[],
                        sequence: &spot.sequence,
                        quality: &spot.quality,
                        read_lengths: &spot.read_lengths,
                        read_types: &spot.read_types,
                        read_filter: &spot.read_filter,
                    },
                    "RUN",
                    &cfg,
                );
                let got: Vec<_> = out
                    .take()
                    .into_iter()
                    .map(|b| (b.slot, b.bytes, b.records))
                    .collect();
                assert_eq!(got, want, "{mode:?} min_read_len={min_read_len:?}");
            }
        }
    }

    fn paired_read_spot(
        name: &[u8],
        seq1: &[u8],
        qual1: &[u8],
        seq2: &[u8],
        qual2: &[u8],
    ) -> SpotRecord {
        let mut seq = seq1.to_vec();
        seq.extend_from_slice(seq2);
        let mut qual = qual1.to_vec();
        qual.extend_from_slice(qual2);
        SpotRecord {
            name: name.to_vec(),
            sequence: seq,
            quality: qual,
            read_lengths: vec![seq1.len() as u32, seq2.len() as u32],
            read_types: vec![BIO, BIO],
            read_filter: vec![0, 0],
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        }
    }

    /// Build a spot with a leading technical read followed by two biological reads.
    fn spot_with_technical(
        name: &[u8],
        tech_seq: &[u8],
        tech_qual: &[u8],
        bio1_seq: &[u8],
        bio1_qual: &[u8],
        bio2_seq: &[u8],
        bio2_qual: &[u8],
    ) -> SpotRecord {
        let mut seq = tech_seq.to_vec();
        seq.extend_from_slice(bio1_seq);
        seq.extend_from_slice(bio2_seq);
        let mut qual = tech_qual.to_vec();
        qual.extend_from_slice(bio1_qual);
        qual.extend_from_slice(bio2_qual);
        SpotRecord {
            name: name.to_vec(),
            sequence: seq,
            quality: qual,
            read_lengths: vec![
                tech_seq.len() as u32,
                bio1_seq.len() as u32,
                bio2_seq.len() as u32,
            ],
            read_types: vec![TECH, BIO, BIO],
            read_filter: vec![0, 0, 0],
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        }
    }

    fn default_config() -> FastqConfig {
        FastqConfig::default()
    }

    // -----------------------------------------------------------------------
    // Defline formatting
    // -----------------------------------------------------------------------

    #[test]
    fn defline_format_single_read() {
        let spot = single_read_spot(b"42", b"ACGT", b"????");
        let config = default_config();
        let results = format_spot(&spot, "SRR123456", &config);

        assert_eq!(results.len(), 1);
        let data = &results[0].1.data;
        let text = std::str::from_utf8(data).unwrap();
        // No NAME column → fasterq-dump synthesizes the spot id as the
        // name field (DSD_FASTQ_SYN_NAME), rather than omitting it.
        assert!(text.starts_with("@SRR123456.42 42 length=4\n"));
    }

    #[test]
    fn defline_format_paired_read() {
        let spot = paired_read_spot(b"99", b"AAAA", b"????", b"CCCC", b"????");
        let config = default_config();
        let results = format_spot(&spot, "SRR999", &config);

        assert_eq!(results.len(), 2);
        let r1 = std::str::from_utf8(&results[0].1.data).unwrap();
        let r2 = std::str::from_utf8(&results[1].1.data).unwrap();
        assert!(r1.starts_with("@SRR999.99 99 length=4\n"));
        assert!(r2.starts_with("@SRR999.99 99 length=4\n"));
    }

    #[test]
    fn full_fastq_record_format() {
        let spot = single_read_spot(b"1", b"ACGT", b"IIII");
        let config = FastqConfig {
            split_mode: SplitMode::SplitSpot,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1);
        let text = std::str::from_utf8(&results[0].1.data).unwrap();
        // split-spot carries `/MATE` on the label, as fasterq-dump does. This
        // used to expect no suffix, which encoded the cSRA path's drift from
        // the plain path (#173).
        assert_eq!(
            text,
            "@SRR1.1/1 1 length=4\nACGT\n+SRR1.1/1 1 length=4\nIIII\n"
        );
    }

    // -----------------------------------------------------------------------
    // Single-read spot (unpaired)
    // -----------------------------------------------------------------------

    #[test]
    fn single_read_routes_to_unpaired_in_split3() {
        let spot = single_read_spot(b"1", b"ACGT", b"????");
        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::Unpaired);
    }

    #[test]
    fn single_read_routes_to_single_in_split_spot() {
        let spot = single_read_spot(b"1", b"ACGT", b"????");
        let config = FastqConfig {
            split_mode: SplitMode::SplitSpot,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::Single);
    }

    #[test]
    fn single_read_routes_to_unsuffixed_file_in_split_files() {
        // An archive storing one read per spot gets a bare `ACC.fastq` from
        // fasterq-dump's --split-files, not `ACC_1.fastq` (issue #103).
        let spot = single_read_spot(b"1", b"ACGT", b"????");
        let config = FastqConfig {
            split_mode: SplitMode::SplitFiles,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::Unpaired);
    }

    #[test]
    fn lone_surviving_mate_keeps_its_suffix_in_split_files() {
        // DRR004435's shape: the spot stores two reads, a 2 bp adapter ahead
        // of a biological read. The adapter is filtered out, leaving one
        // segment — but the file is still `_2`, because the archive stores
        // two reads per spot. Routing on the surviving count instead of the
        // stored count would rename this to `ACC.fastq`.
        let spot = SpotRecord {
            name: b"1".to_vec(),
            sequence: b"ACACGTACGT".to_vec(),
            quality: b"??????????".to_vec(),
            read_lengths: vec![2, 8],
            read_types: vec![BIO, BIO],
            read_filter: vec![0, 0],
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        };
        let config = FastqConfig {
            split_mode: SplitMode::SplitFiles,
            min_read_len: Some(4),
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1, "the 2 bp adapter is filtered out");
        assert_eq!(
            results[0].0,
            OutputSlot::ReadN(1),
            "surviving mate 2 still writes _2"
        );
    }

    #[test]
    fn single_read_routes_to_single_in_interleaved() {
        let spot = single_read_spot(b"1", b"ACGT", b"????");
        let config = FastqConfig {
            split_mode: SplitMode::Interleaved,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::Single);
    }

    // -----------------------------------------------------------------------
    // Paired-read spot
    // -----------------------------------------------------------------------

    #[test]
    fn paired_read_routes_to_read1_read2_in_split3() {
        let spot = paired_read_spot(b"1", b"AAAA", b"????", b"CCCC", b"????");
        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, OutputSlot::Read1);
        assert_eq!(results[1].0, OutputSlot::Read2);
    }

    #[test]
    fn paired_read_routes_to_single_in_interleaved() {
        let spot = paired_read_spot(b"1", b"AAAA", b"????", b"CCCC", b"????");
        let config = FastqConfig {
            split_mode: SplitMode::Interleaved,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, OutputSlot::Single);
        assert_eq!(results[1].0, OutputSlot::Single);
    }

    #[test]
    fn paired_read_routes_to_read_n_in_split_files() {
        let spot = paired_read_spot(b"1", b"AAAA", b"????", b"CCCC", b"????");
        let config = FastqConfig {
            split_mode: SplitMode::SplitFiles,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, OutputSlot::ReadN(0));
        assert_eq!(results[1].0, OutputSlot::ReadN(1));
    }

    #[test]
    fn paired_read_routes_to_single_in_split_spot() {
        let spot = paired_read_spot(b"1", b"AAAA", b"????", b"CCCC", b"????");
        let config = FastqConfig {
            split_mode: SplitMode::SplitSpot,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, OutputSlot::Single);
        assert_eq!(results[1].0, OutputSlot::Single);
    }

    #[test]
    fn paired_read_sequence_content_is_correct() {
        let spot = paired_read_spot(b"10", b"AACC", b"IIII", b"GGTT", b"!!!!");
        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        let r1 = std::str::from_utf8(&results[0].1.data).unwrap();
        let r2 = std::str::from_utf8(&results[1].1.data).unwrap();

        assert_eq!(
            r1,
            "@SRR1.10 10 length=4\nAACC\n+SRR1.10 10 length=4\nIIII\n"
        );
        // N-masking is now handled in the pipeline layer, not format_read.
        // Bases pass through unchanged regardless of quality.
        assert_eq!(
            r2,
            "@SRR1.10 10 length=4\nGGTT\n+SRR1.10 10 length=4\n!!!!\n"
        );
    }

    // -----------------------------------------------------------------------
    // Technical read filtering
    // -----------------------------------------------------------------------

    #[test]
    fn technical_read_is_filtered_by_default() {
        let spot = spot_with_technical(
            b"1", b"NNNN", b"!!!!", // technical
            b"AACC", b"IIII", // bio 1
            b"GGTT", b"????", // bio 2
        );
        let config = default_config();
        let results = format_spot(&spot, "SRR1", &config);

        // Only the two biological reads should remain.
        assert_eq!(results.len(), 2);
        let r1 = std::str::from_utf8(&results[0].1.data).unwrap();
        let r2 = std::str::from_utf8(&results[1].1.data).unwrap();
        assert!(r1.contains("AACC"));
        assert!(r2.contains("GGTT"));
    }

    #[test]
    fn technical_read_included_when_skip_technical_false() {
        let spot = spot_with_technical(b"1", b"NNNN", b"!!!!", b"AACC", b"IIII", b"GGTT", b"????");
        let config = FastqConfig {
            skip_technical: false,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        // Two biological reads make the spot "paired" for split-3 purposes
        // even though the technical read is also emitted, so all three
        // compact into _1/_2/_3 — fasterq-dump counts only biological reads
        // when deciding, but numbers every read it writes.
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].0, OutputSlot::Read1);
        assert_eq!(results[1].0, OutputSlot::Read2);
        assert_eq!(results[2].0, OutputSlot::ReadN(2));
    }

    #[test]
    fn technical_read_filtered_leaves_paired_in_split3() {
        let spot = spot_with_technical(b"5", b"TTTT", b"$$$$", b"AAAA", b"????", b"CCCC", b"????");
        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, OutputSlot::Read1);
        assert_eq!(results[1].0, OutputSlot::Read2);
    }

    // -----------------------------------------------------------------------
    // Minimum read length filtering
    // -----------------------------------------------------------------------

    #[test]
    fn min_read_len_filters_short_reads() {
        let spot = paired_read_spot(b"1", b"AC", b"??", b"GGTTAA", b"??????");
        let config = FastqConfig {
            min_read_len: Some(3),
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        // First read (len=2) should be filtered, only second remains.
        assert_eq!(results.len(), 1);
        let text = std::str::from_utf8(&results[0].1.data).unwrap();
        assert!(text.contains("GGTTAA"));
        // With only 1 surviving read in Split3, it goes to Unpaired.
        assert_eq!(results[0].0, OutputSlot::Unpaired);
    }

    #[test]
    fn min_read_len_keeps_reads_at_exact_threshold() {
        let spot = single_read_spot(b"1", b"ACG", b"???");
        let config = FastqConfig {
            min_read_len: Some(3),
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1);
    }

    #[test]
    fn min_read_len_filters_all_reads_returns_empty() {
        let spot = paired_read_spot(b"1", b"AC", b"??", b"GT", b"??");
        let config = FastqConfig {
            min_read_len: Some(10),
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert!(results.is_empty());
    }

    #[test]
    fn min_read_len_none_keeps_all_reads() {
        let spot = paired_read_spot(b"1", b"A", b"?", b"C", b"?");
        let config = FastqConfig {
            min_read_len: None,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
    }

    // -----------------------------------------------------------------------
    // Zero-length read filtering
    //
    // Regression for iter-1 validation: runs like DRR032766 (SINGLE-layout
    // on paper) declare two reads per spot where one has length 0. Without
    // filtering, sracha emitted `_1.fastq` + `_2.fastq` while fasterq-dump
    // dropped the empty segment and wrote a single `.fastq`.
    // -----------------------------------------------------------------------

    #[test]
    fn zero_length_trailing_segment_filtered_in_split3() {
        // Build a spot manually: 4bp biological read + 0bp empty segment.
        let spot = SpotRecord {
            name: b"1".to_vec(),
            sequence: b"ACGT".to_vec(),
            quality: b"????".to_vec(),
            read_lengths: vec![4, 0],
            read_types: vec![BIO, BIO],
            read_filter: vec![0, 0],
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        };
        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::Unpaired);
    }

    #[test]
    fn zero_length_leading_segment_filtered_in_split3() {
        // Flipped order: empty first, then a biological read.
        let spot = SpotRecord {
            name: b"1".to_vec(),
            sequence: b"ACGT".to_vec(),
            quality: b"????".to_vec(),
            read_lengths: vec![0, 4],
            read_types: vec![BIO, BIO],
            read_filter: vec![0, 0],
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        };
        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::Unpaired);
    }

    #[test]
    fn zero_length_segment_in_paired_drops_to_unpaired() {
        // Paired schema, but one read is empty — collapses to single unpaired.
        let spot = SpotRecord {
            name: b"1".to_vec(),
            sequence: b"ACGTACGT".to_vec(),
            quality: b"????????".to_vec(),
            read_lengths: vec![8, 0],
            read_types: vec![BIO, BIO],
            read_filter: vec![0, 0],
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        };
        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::Unpaired);
    }

    // -----------------------------------------------------------------------
    // Combined filtering
    // -----------------------------------------------------------------------

    #[test]
    fn technical_and_min_len_filter_combined() {
        // Spot: tech(4bp) + bio(2bp) + bio(6bp)
        let spot = spot_with_technical(b"1", b"NNNN", b"!!!!", b"AC", b"??", b"GGTTAA", b"??????");
        let config = FastqConfig {
            skip_technical: true,
            min_read_len: Some(3),
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        // Technical filtered, bio(2bp) filtered by min_len, only bio(6bp) remains.
        assert_eq!(results.len(), 1);
        let text = std::str::from_utf8(&results[0].1.data).unwrap();
        assert!(text.contains("GGTTAA"));
        assert_eq!(results[0].0, OutputSlot::Unpaired);
    }

    // -----------------------------------------------------------------------
    // Edge cases
    // -----------------------------------------------------------------------

    #[test]
    fn empty_spot_returns_empty() {
        let spot = SpotRecord {
            name: b"1".to_vec(),
            sequence: Vec::new(),
            quality: Vec::new(),
            read_lengths: Vec::new(),
            read_types: Vec::new(),
            read_filter: Vec::new(),
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        };
        let config = default_config();
        let results = format_spot(&spot, "SRR1", &config);
        assert!(results.is_empty());
    }

    #[test]
    fn three_biological_reads_in_split3_compact_into_numbered_files() {
        let mut seq = b"AAAA".to_vec();
        seq.extend_from_slice(b"CCCC");
        seq.extend_from_slice(b"GGGG");
        let mut qual = b"????".to_vec();
        qual.extend_from_slice(b"????");
        qual.extend_from_slice(b"????");

        let spot = SpotRecord {
            name: b"1".to_vec(),
            sequence: seq,
            quality: qual,
            read_lengths: vec![4, 4, 4],
            read_types: vec![BIO, BIO, BIO],
            read_filter: vec![0, 0, 0],
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        };

        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        // >= 2 biological reads means "paired", and the surviving reads are
        // numbered 1..N rather than collapsed into the unpaired file.
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].0, OutputSlot::Read1);
        assert_eq!(results[1].0, OutputSlot::Read2);
        assert_eq!(results[2].0, OutputSlot::ReadN(2));
    }

    #[test]
    fn three_reads_in_split_files_routes_to_read_n() {
        let mut seq = b"AAAA".to_vec();
        seq.extend_from_slice(b"CCCC");
        seq.extend_from_slice(b"GGGG");
        let mut qual = b"????".to_vec();
        qual.extend_from_slice(b"????");
        qual.extend_from_slice(b"????");

        let spot = SpotRecord {
            name: b"1".to_vec(),
            sequence: seq,
            quality: qual,
            read_lengths: vec![4, 4, 4],
            read_types: vec![BIO, BIO, BIO],
            read_filter: vec![0, 0, 0],
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        };

        let config = FastqConfig {
            split_mode: SplitMode::SplitFiles,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 3);
        assert_eq!(results[0].0, OutputSlot::ReadN(0));
        assert_eq!(results[1].0, OutputSlot::ReadN(1));
        assert_eq!(results[2].0, OutputSlot::ReadN(2));
    }

    // -----------------------------------------------------------------------
    // Slot preservation in split-files (issue #76)
    //
    // fasterq-dump's `print_fastq_n_reads_split_file` (tbl_join.c) advances
    // its destination counter once per READ_LEN slot, outside the filter
    // branch, so a dropped read still consumes its file number. Deriving the
    // number from the surviving-read order instead silently rewrites mates
    // into the wrong file.
    // -----------------------------------------------------------------------

    /// Build a spot from `(read_len, read_type)` pairs, filling each read with
    /// a distinct base so records can be told apart.
    fn spot_from_slots(slots: &[(u32, u8)]) -> SpotRecord {
        const BASES: &[u8] = b"ACGTN";
        let mut sequence = Vec::new();
        let mut quality = Vec::new();
        for (i, &(len, _)) in slots.iter().enumerate() {
            sequence.extend(std::iter::repeat_n(BASES[i % BASES.len()], len as usize));
            quality.extend(std::iter::repeat_n(b'?', len as usize));
        }
        SpotRecord {
            name: b"1".to_vec(),
            sequence,
            quality,
            read_lengths: slots.iter().map(|&(len, _)| len).collect(),
            read_types: slots.iter().map(|&(_, ty)| ty).collect(),
            read_filter: vec![0; slots.len()],
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        }
    }

    #[test]
    fn zero_length_leading_slot_still_routes_read_2_to_read_n1() {
        // The issue #76 shape: SRR18959644's second half stores every spot as
        // READ_LEN=[0, 150], so the surviving read belongs in `_2.fastq`.
        let spot = spot_from_slots(&[(0, TECH), (150, BIO)]);
        let config = FastqConfig {
            split_mode: SplitMode::SplitFiles,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::ReadN(1));
    }

    #[test]
    fn technical_leading_slot_still_routes_read_2_to_read_n1() {
        // 10x-style layout: a technical barcode read in slot 1 is dropped by
        // default, but the biological read stays in `_2.fastq`.
        let spot = spot_from_slots(&[(26, TECH), (98, BIO)]);
        let config = FastqConfig {
            split_mode: SplitMode::SplitFiles,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::ReadN(1));
    }

    #[test]
    fn split_files_preserves_slots_across_alternating_technical_reads() {
        // SRR000001 spot 2: READ_LEN=[4, 115, 44, 99] with READ_TYPE
        // [T, B, T, B]. Verified against fasterq-dump 3.2.1, which writes
        // only SRR000001_2.fastq and SRR000001_4.fastq for this run.
        let spot = spot_from_slots(&[(4, TECH), (115, BIO), (44, TECH), (99, BIO)]);
        let config = FastqConfig {
            split_mode: SplitMode::SplitFiles,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, OutputSlot::ReadN(1));
        assert_eq!(results[1].0, OutputSlot::ReadN(3));
    }

    #[test]
    fn split_files_slot_survives_min_read_len_drop() {
        // A read removed by --min-read-len consumes its slot too, so the
        // survivor keeps its own number rather than sliding down to `_1`.
        let spot = spot_from_slots(&[(5, BIO), (100, BIO)]);
        let config = FastqConfig {
            split_mode: SplitMode::SplitFiles,
            min_read_len: Some(10),
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, OutputSlot::ReadN(1));
    }

    #[test]
    fn split_files_filenames_follow_slot_numbers() {
        let compression = CompressionMode::None;
        assert_eq!(
            output_filename(
                "SRR18959644",
                OutputSlot::ReadN(1),
                false,
                &compression,
                PairedSuffix::Numeric,
            ),
            "SRR18959644_2.fastq"
        );
        assert_eq!(
            output_filename(
                "SRR000001",
                OutputSlot::ReadN(3),
                false,
                &compression,
                PairedSuffix::Numeric,
            ),
            "SRR000001_4.fastq"
        );
    }

    // -----------------------------------------------------------------------
    // split-3 pairing rule
    //
    // `print_fastq_n_reads_split_3` counts biological reads across the whole
    // spot, forces the unpaired file when there are fewer than two, and
    // otherwise numbers the reads it writes 1..N.
    // -----------------------------------------------------------------------

    #[test]
    fn split3_sends_lone_read_to_unpaired_regardless_of_slot() {
        for slots in [
            [(0, TECH), (150, BIO)].as_slice(),
            [(150, BIO), (0, TECH)].as_slice(),
        ] {
            let spot = spot_from_slots(slots);
            let config = FastqConfig {
                split_mode: SplitMode::Split3,
                ..default_config()
            };
            let results = format_spot(&spot, "SRR1", &config);

            assert_eq!(results.len(), 1);
            assert_eq!(results[0].0, OutputSlot::Unpaired, "slots={slots:?}");
        }
    }

    #[test]
    fn split3_compacts_surviving_reads_past_technical_slots() {
        // SRR000001 spot 2 again: slots 2 and 4 are the biological reads, and
        // split-3 renumbers them into `_1`/`_2` (unlike split-files). Matches
        // fasterq-dump, which reports 236,041 pairs for that run.
        let spot = spot_from_slots(&[(4, TECH), (115, BIO), (44, TECH), (99, BIO)]);
        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, OutputSlot::Read1);
        assert_eq!(results[1].0, OutputSlot::Read2);
    }

    #[test]
    fn split3_counts_only_biological_reads_when_technical_included() {
        // One biological read plus an included technical read is still
        // "unpaired" for split-3 — fasterq-dump's valid_bio_reads ignores
        // skip_tech, so both records land in the unpaired file.
        let spot = spot_from_slots(&[(26, TECH), (98, BIO)]);
        let config = FastqConfig {
            split_mode: SplitMode::Split3,
            skip_technical: false,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|(s, _)| *s == OutputSlot::Unpaired));
    }

    // -----------------------------------------------------------------------
    // READ_TYPE interpretation
    // -----------------------------------------------------------------------

    #[test]
    fn read_type_orientation_bits_do_not_make_a_read_technical() {
        // xread_type packs orientation into bits 1-2, so BIOLOGICAL|FORWARD
        // (3) and BIOLOGICAL|REVERSE (5) are still biological reads. Aligned
        // cSRA rows routinely carry these.
        let bio_forward = BIO | 2;
        let bio_reverse = BIO | 4;
        let tech_forward = TECH | 2;

        assert!(read_is_biological(&[bio_forward], 0));
        assert!(read_is_biological(&[bio_reverse], 0));
        assert!(!read_is_biological(&[tech_forward], 0));

        // A read with no READ_TYPE entry is biological, matching
        // fasterq-dump's `num_read_type > read_id_0` guard.
        assert!(read_is_biological(&[], 0));
        assert!(read_is_biological(&[BIO], 5));
    }

    #[test]
    fn oriented_biological_read_is_not_filtered_as_technical() {
        let spot = spot_from_slots(&[(50, BIO | 4), (50, BIO | 2)]);
        let config = FastqConfig {
            split_mode: SplitMode::SplitFiles,
            ..default_config()
        };
        let results = format_spot(&spot, "SRR1", &config);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, OutputSlot::ReadN(0));
        assert_eq!(results[1].0, OutputSlot::ReadN(1));
    }

    #[test]
    fn spot_name_with_special_characters() {
        let spot = single_read_spot(b"spot.123_abc", b"ACGT", b"????");
        let config = default_config();
        let results = format_spot(&spot, "SRR1", &config);

        let text = std::str::from_utf8(&results[0].1.data).unwrap();
        assert!(text.starts_with("@SRR1.spot.123_abc spot.123_abc length=4\n"));
    }

    // -----------------------------------------------------------------------
    // Output filename generation
    // -----------------------------------------------------------------------

    #[test]
    fn output_filename_single_gzip() {
        let gz = CompressionMode::Gzip { level: 6 };
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Single,
                false,
                &gz,
                PairedSuffix::Numeric
            ),
            "SRR123456.fastq.gz"
        );
    }

    #[test]
    fn output_filename_single_no_gzip() {
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Single,
                false,
                &CompressionMode::None,
                PairedSuffix::Numeric,
            ),
            "SRR123456.fastq"
        );
    }

    #[test]
    fn output_filename_read1() {
        let gz = CompressionMode::Gzip { level: 6 };
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Read1,
                false,
                &gz,
                PairedSuffix::Numeric
            ),
            "SRR123456_1.fastq.gz"
        );
    }

    #[test]
    fn output_filename_read2() {
        let gz = CompressionMode::Gzip { level: 6 };
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Read2,
                false,
                &gz,
                PairedSuffix::Numeric
            ),
            "SRR123456_2.fastq.gz"
        );
    }

    #[test]
    fn output_filename_unpaired() {
        // Regression guard: fasterq-dump names split-3 orphans (and single-end
        // runs) plain `{acc}.fastq`, not `{acc}_0.fastq`. Divergence here
        // causes FAIL_MISSING in validation comparisons.
        let gz = CompressionMode::Gzip { level: 6 };
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Unpaired,
                false,
                &gz,
                PairedSuffix::Numeric
            ),
            "SRR123456.fastq.gz"
        );
    }

    #[test]
    fn output_filename_read_n_zero_indexed() {
        let gz = CompressionMode::Gzip { level: 6 };
        // ReadN(0) -> _1 in the filename (1-indexed).
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::ReadN(0),
                false,
                &gz,
                PairedSuffix::Numeric
            ),
            "SRR123456_1.fastq.gz"
        );
    }

    #[test]
    fn output_filename_read_n_higher() {
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::ReadN(2),
                false,
                &CompressionMode::None,
                PairedSuffix::Numeric,
            ),
            "SRR123456_3.fastq"
        );
    }

    #[test]
    fn output_filename_unpaired_no_gzip() {
        assert_eq!(
            output_filename(
                "SRR999",
                OutputSlot::Unpaired,
                false,
                &CompressionMode::None,
                PairedSuffix::Numeric,
            ),
            "SRR999.fastq"
        );
    }

    #[test]
    fn output_filename_read1_no_gzip() {
        assert_eq!(
            output_filename(
                "SRR999",
                OutputSlot::Read1,
                false,
                &CompressionMode::None,
                PairedSuffix::Numeric
            ),
            "SRR999_1.fastq"
        );
    }

    #[test]
    fn output_filename_read2_no_gzip() {
        assert_eq!(
            output_filename(
                "SRR999",
                OutputSlot::Read2,
                false,
                &CompressionMode::None,
                PairedSuffix::Numeric
            ),
            "SRR999_2.fastq"
        );
    }

    #[test]
    fn output_filename_fasta_gzip() {
        let gz = CompressionMode::Gzip { level: 6 };
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Single,
                true,
                &gz,
                PairedSuffix::Numeric
            ),
            "SRR123456.fasta.gz"
        );
    }

    #[test]
    fn output_filename_fasta_no_compression() {
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Read1,
                true,
                &CompressionMode::None,
                PairedSuffix::Numeric
            ),
            "SRR123456_1.fasta"
        );
    }

    #[test]
    fn output_filename_fastq_zstd() {
        let zst = CompressionMode::Zstd {
            level: 3,
            threads: 4,
        };
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Single,
                false,
                &zst,
                PairedSuffix::Numeric
            ),
            "SRR123456.fastq.zst"
        );
    }

    #[test]
    fn output_filename_fasta_zstd() {
        let zst = CompressionMode::Zstd {
            level: 3,
            threads: 4,
        };
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Read2,
                true,
                &zst,
                PairedSuffix::Numeric
            ),
            "SRR123456_2.fasta.zst"
        );
    }

    // PairedSuffix::R variants ------------------------------------------------

    #[test]
    fn output_filename_read1_r_suffix() {
        let gz = CompressionMode::Gzip { level: 6 };
        assert_eq!(
            output_filename("SRR123456", OutputSlot::Read1, false, &gz, PairedSuffix::R),
            "SRR123456_R1.fastq.gz"
        );
    }

    #[test]
    fn output_filename_read2_r_suffix() {
        let gz = CompressionMode::Gzip { level: 6 };
        assert_eq!(
            output_filename("SRR123456", OutputSlot::Read2, false, &gz, PairedSuffix::R),
            "SRR123456_R2.fastq.gz"
        );
    }

    #[test]
    fn output_filename_read_n_zero_indexed_r_suffix() {
        let gz = CompressionMode::Gzip { level: 6 };
        // ReadN(0) -> _R1 with PairedSuffix::R.
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::ReadN(0),
                false,
                &gz,
                PairedSuffix::R
            ),
            "SRR123456_R1.fastq.gz"
        );
    }

    #[test]
    fn output_filename_read_n_higher_r_suffix() {
        let gz = CompressionMode::Gzip { level: 6 };
        // ReadN(2) -> _R3 with PairedSuffix::R.
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::ReadN(2),
                false,
                &gz,
                PairedSuffix::R
            ),
            "SRR123456_R3.fastq.gz"
        );
    }

    #[test]
    fn output_filename_single_unaffected_by_r_suffix() {
        // Single-file outputs never get a paired suffix; --paired-suffix r
        // must leave them alone.
        let gz = CompressionMode::Gzip { level: 6 };
        assert_eq!(
            output_filename("SRR123456", OutputSlot::Single, false, &gz, PairedSuffix::R),
            "SRR123456.fastq.gz"
        );
    }

    #[test]
    fn output_filename_unpaired_unaffected_by_r_suffix() {
        // Split-3 orphan files (Unpaired slot) follow fasterq-dump naming and
        // are not renamed by --paired-suffix r.
        let gz = CompressionMode::Gzip { level: 6 };
        assert_eq!(
            output_filename(
                "SRR123456",
                OutputSlot::Unpaired,
                false,
                &gz,
                PairedSuffix::R
            ),
            "SRR123456.fastq.gz"
        );
    }

    #[test]
    fn output_filename_fasta_zstd_r_suffix() {
        let zst = CompressionMode::Zstd {
            level: 3,
            threads: 4,
        };
        assert_eq!(
            output_filename("SRR123456", OutputSlot::Read1, true, &zst, PairedSuffix::R),
            "SRR123456_R1.fasta.zst"
        );
    }

    // -----------------------------------------------------------------------
    // SplitMode Display
    // -----------------------------------------------------------------------

    #[test]
    fn split_mode_display() {
        assert_eq!(SplitMode::Split3.to_string(), "split-3");
        assert_eq!(SplitMode::SplitFiles.to_string(), "split-files");
        assert_eq!(SplitMode::SplitSpot.to_string(), "split-spot");
        assert_eq!(SplitMode::Interleaved.to_string(), "interleaved");
    }

    // -----------------------------------------------------------------------
    // FastqConfig default
    // -----------------------------------------------------------------------

    #[test]
    fn fastq_config_default_values() {
        let config = FastqConfig::default();
        assert_eq!(config.split_mode, SplitMode::Split3);
        assert!(config.skip_technical);
        assert!(config.min_read_len.is_none());
    }

    #[test]
    fn qual_defline_on_default_defline_path() {
        let q = DeflineTemplate::parse_qual("+").unwrap();
        let mut out = Vec::new();
        append_fastq_record(
            &mut out,
            "RUN",
            b"1/2",
            None,
            b"ACGT",
            b"IIII",
            Some(QualLine {
                template: &q,
                spot_id: b"1",
                read_id: 2,
                linkage_group: b"",
                spot_group: b"",
            }),
            None,
        );
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "@RUN.1/2 length=4\nACGT\n+\nIIII\n"
        );

        let q = DeflineTemplate::parse_qual("+$ac.$si.$ri").unwrap();
        let mut out = Vec::new();
        append_fastq_record(
            &mut out,
            "RUN",
            b"1/2",
            None,
            b"ACGT",
            b"IIII",
            Some(QualLine {
                template: &q,
                spot_id: b"1",
                read_id: 2,
                linkage_group: b"",
                spot_group: b"",
            }),
            None,
        );
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "@RUN.1/2 length=4\nACGT\n+RUN.1.2\nIIII\n"
        );
    }

    // -----------------------------------------------------------------------
    // Shared segment-record writer (plain and cSRA paths, #173)
    // -----------------------------------------------------------------------

    fn render_segment(config: &FastqConfig, mate_idx: u32, name: Option<&[u8]>) -> String {
        let mut out = Vec::new();
        append_segment_record(
            &mut out,
            RecordStyle::from(config),
            config.split_mode,
            &SegmentRecord {
                run_name: "RUN",
                spot_number: b"7",
                mate_idx,
                original_name: name,
                description: name,
                linkage_group: b"",
                spot_group: b"",
                sequence: b"ACGT",
                quality: b"IIII",
            },
            None,
        );
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn segment_record_matrix_split_mode_by_format() {
        let mut cfg = FastqConfig::default();

        // FASTQ, split-3: bare spot number, no suffix.
        assert_eq!(
            render_segment(&cfg, 2, None),
            "@RUN.7 length=4\nACGT\n+RUN.7 length=4\nIIII\n"
        );

        // FASTQ, split-spot / interleaved: `/MATE` on the label and a
        // concrete description so the suffix cannot leak into it.
        for mode in [SplitMode::SplitSpot, SplitMode::Interleaved] {
            cfg.split_mode = mode;
            assert_eq!(
                render_segment(&cfg, 2, None),
                "@RUN.7/2 7 length=4\nACGT\n+RUN.7/2 7 length=4\nIIII\n"
            );
            assert_eq!(
                render_segment(&cfg, 1, Some(b"NAME")),
                "@RUN.7/1 NAME length=4\nACGT\n+RUN.7/1 NAME length=4\nIIII\n"
            );
        }

        // FASTA gets the same labels, no `+`/quality lines.
        cfg.fasta = true;
        assert_eq!(render_segment(&cfg, 2, None), ">RUN.7/2 7 length=4\nACGT\n");
        cfg.split_mode = SplitMode::Split3;
        assert_eq!(render_segment(&cfg, 2, None), ">RUN.7 length=4\nACGT\n");
    }

    #[test]
    fn segment_record_custom_defline_skips_mate_suffix() {
        let mut cfg = FastqConfig {
            split_mode: SplitMode::SplitSpot,
            seq_defline: Some(DeflineTemplate::parse("@$ac.$si.$ri").unwrap()),
            ..Default::default()
        };
        assert_eq!(
            render_segment(&cfg, 2, None),
            "@RUN.7.2\nACGT\n+RUN.7.2\nIIII\n"
        );
        cfg.qual_defline = Some(DeflineTemplate::parse_qual("+").unwrap());
        assert_eq!(render_segment(&cfg, 2, None), "@RUN.7.2\nACGT\n+\nIIII\n");
    }

    /// `$lg` reaches the header through the shared writer, from `SpotRecord`
    /// (cSRA `format_spot`) alike, and is empty when the spot has none.
    #[test]
    fn linkage_group_flows_through_format_spot() {
        let cfg = FastqConfig {
            seq_defline: Some(DeflineTemplate::parse("@$si $lg").unwrap()),
            ..Default::default()
        };
        let mut spot = csra_style_spot();
        spot.linkage_group = b"CB:ACGT-1|UB:TTGA".to_vec();
        let out = format_spot(&spot, "RUN", &cfg);
        let text = String::from_utf8(out[0].1.data.clone()).unwrap();
        assert!(text.starts_with("@7 CB:ACGT-1|UB:TTGA\n"), "{text}");

        spot.linkage_group.clear();
        let out = format_spot(&spot, "RUN", &cfg);
        let text = String::from_utf8(out[0].1.data.clone()).unwrap();
        assert!(text.starts_with("@7 \n"), "{text}");
    }

    #[test]
    fn segment_record_long_spot_number_uses_heap_label() {
        // A label longer than the stack buffer must still come out intact.
        let long = vec![b'9'; 60];
        let cfg = FastqConfig {
            split_mode: SplitMode::SplitSpot,
            ..Default::default()
        };
        let mut out = Vec::new();
        append_segment_record(
            &mut out,
            RecordStyle::from(&cfg),
            cfg.split_mode,
            &SegmentRecord {
                run_name: "RUN",
                spot_number: &long,
                mate_idx: 12,
                original_name: None,
                description: None,
                linkage_group: b"",
                spot_group: b"",
                sequence: b"AC",
                quality: b"II",
            },
            None,
        );
        let s = String::from_utf8(out).unwrap();
        assert!(
            s.starts_with(&format!("@RUN.{}/12 ", "9".repeat(60))),
            "{s}"
        );
    }

    fn csra_style_spot() -> SpotRecord {
        SpotRecord {
            name: b"7".to_vec(),
            sequence: b"ACGTACGT".to_vec(),
            quality: b"IIIIIIII".to_vec(),
            read_lengths: vec![4, 4],
            read_types: vec![1, 1],
            read_filter: Vec::new(),
            spot_group: Vec::new(),
            linkage_group: Vec::new(),
        }
    }

    /// The cSRA path (`format_spot`) used to ignore `--fasta`: it always
    /// emitted FASTQ blocks while naming the file `.fasta`.
    #[test]
    fn format_spot_honors_fasta() {
        let cfg = FastqConfig {
            fasta: true,
            ..Default::default()
        };
        let out = format_spot(&csra_style_spot(), "RUN", &cfg);
        assert_eq!(out.len(), 2);
        for (_, rec) in &out {
            let text = String::from_utf8(rec.data.clone()).unwrap();
            assert!(text.starts_with('>'), "{text}");
            assert!(!text.contains('+'), "{text}");
        }
    }

    /// ...and in split-spot / interleaved mode it dropped the `/MATE` suffix
    /// that the plain path (and fasterq-dump) write.
    #[test]
    fn format_spot_split_spot_has_mate_suffix() {
        let cfg = FastqConfig {
            split_mode: SplitMode::SplitSpot,
            ..Default::default()
        };
        let out = format_spot(&csra_style_spot(), "RUN", &cfg);
        let heads: Vec<String> = out
            .iter()
            .map(|(_, r)| {
                String::from_utf8(r.data.clone())
                    .unwrap()
                    .lines()
                    .next()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(heads, ["@RUN.7/1 7 length=4", "@RUN.7/2 7 length=4"]);
        assert!(out.iter().all(|(slot, _)| *slot == OutputSlot::Single));
    }

    // -----------------------------------------------------------------------
    // format_read quality validation
    // -----------------------------------------------------------------------

    #[test]
    fn format_read_pads_short_quality() {
        let rec = format_read("RUN", b"1", None, b"ACGT", b"II");
        let text = std::str::from_utf8(&rec.data).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[1], "ACGT");
        assert_eq!(lines[3].len(), 4);
        assert!(lines[3].starts_with("II"));
        assert!(lines[3].ends_with("??"));
    }

    #[test]
    fn format_read_truncates_long_quality() {
        let rec = format_read("RUN", b"1", None, b"AC", b"IIII");
        let text = std::str::from_utf8(&rec.data).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[1], "AC");
        assert_eq!(lines[3], "II");
    }

    #[test]
    fn format_read_sanitizes_invalid_quality_bytes() {
        let qual = &[b'I', 10u8, 0u8, b'I'];
        let rec = format_read("RUN", b"1", None, b"ACGT", qual);
        let text = std::str::from_utf8(&rec.data).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[1], "ACGT");
        assert_eq!(lines[3].len(), 4);
        assert_eq!(lines[3], "I??I");
    }

    #[test]
    fn format_read_valid_quality_passthrough() {
        let rec = format_read("RUN", b"1", None, b"ACGT", b"IIII");
        let text = std::str::from_utf8(&rec.data).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "@RUN.1 length=4");
        assert_eq!(lines[1], "ACGT");
        assert_eq!(lines[2], "+RUN.1 length=4");
        assert_eq!(lines[3], "IIII");
    }

    #[test]
    fn format_read_with_original_name() {
        let rec = format_read(
            "SRR1",
            b"42",
            Some(b"INSTRUMENT:1:FLOW:1:1234:5678"),
            b"ACGT",
            b"IIII",
        );
        let text = std::str::from_utf8(&rec.data).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "@SRR1.42 INSTRUMENT:1:FLOW:1:1234:5678 length=4");
        assert_eq!(lines[2], "+SRR1.42 INSTRUMENT:1:FLOW:1:1234:5678 length=4");
    }

    #[test]
    fn format_read_no_n_masking() {
        // N-masking is now handled upstream in the pipeline layer.
        // format_read() should pass bases through unchanged regardless of quality.
        let rec = format_read("RUN", b"1", None, b"ACGT", b"#I#I");
        let text = std::str::from_utf8(&rec.data).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[1], "ACGT"); // bases pass through unchanged

        let rec2 = format_read("RUN", b"1", None, b"ACGT", b"!I!I");
        let text2 = std::str::from_utf8(&rec2.data).unwrap();
        let lines2: Vec<&str> = text2.lines().collect();
        assert_eq!(lines2[1], "ACGT");
    }

    // -----------------------------------------------------------------------
    // IntegrityDiag + format_read_with_diag counter plumbing
    // -----------------------------------------------------------------------

    #[test]
    fn integrity_diag_default_is_clean() {
        let d = IntegrityDiag::default();
        assert!(!d.any());
        assert!(d.summary().contains("quality_length_mismatches=0"));
        assert!(d.summary().contains("truncated_spots=0"));
    }

    #[test]
    fn integrity_diag_any_fires_on_any_counter() {
        let d = IntegrityDiag::default();
        assert!(!d.any());
        d.quality_overruns.fetch_add(1, Ordering::Relaxed);
        assert!(d.any());
        let s = d.summary();
        assert!(s.contains("quality_overruns=1"), "summary was: {s}");
    }

    #[test]
    fn format_read_with_diag_counts_length_mismatch() {
        let diag = IntegrityDiag::default();
        // sequence 4 bytes, quality 2 bytes → pad path, mismatch counter bumps.
        let _ = format_read_with_diag("RUN", b"1", None, b"ACGT", b"II", Some(&diag));
        assert_eq!(
            diag.quality_length_mismatches.load(Ordering::Relaxed),
            1,
            "expected one quality-length-mismatch count"
        );
        assert_eq!(diag.quality_invalid_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn format_read_with_diag_counts_invalid_bytes() {
        let diag = IntegrityDiag::default();
        // sequence 4 bytes, quality 4 bytes but contains invalid 0x00 / 0x0a.
        let _ = format_read_with_diag(
            "RUN",
            b"1",
            None,
            b"ACGT",
            &[b'I', 10u8, 0u8, b'I'],
            Some(&diag),
        );
        assert_eq!(diag.quality_length_mismatches.load(Ordering::Relaxed), 0);
        assert_eq!(
            diag.quality_invalid_bytes.load(Ordering::Relaxed),
            1,
            "expected one quality-invalid-bytes count"
        );
    }

    #[test]
    fn format_read_with_diag_clean_path_bumps_nothing() {
        let diag = IntegrityDiag::default();
        let _ = format_read_with_diag("RUN", b"1", None, b"ACGT", b"IIII", Some(&diag));
        assert!(!diag.any(), "clean call must not mutate counters");
    }

    #[test]
    fn format_read_without_diag_falls_back_to_tracing() {
        // With diag=None, format_read_with_diag must still produce a
        // correctly padded record (the pre-existing tracing::warn path).
        let rec = format_read_with_diag("RUN", b"1", None, b"ACGT", b"II", None);
        let text = std::str::from_utf8(&rec.data).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[1].len(), lines[3].len());
        assert_eq!(lines[1], "ACGT");
    }

    // -----------------------------------------------------------------
    // Blob-level quality/sequence correspondence (#115)
    // -----------------------------------------------------------------

    /// The counter that closes the blind spot behind #101/#111/#113 must be
    /// strict-fatal, or a run producing wrong quality still exits zero.
    #[test]
    fn quality_blob_length_mismatch_is_strict_fatal() {
        let d = IntegrityDiag::default();
        assert!(!d.any(), "a clean run reports nothing");
        assert!(!d.any_strict_fatal());

        d.quality_blob_length_mismatch
            .fetch_add(1, Ordering::Relaxed);

        assert!(d.any(), "a mismatched blob must be visible");
        assert!(
            d.any_strict_fatal(),
            "strict mode must refuse a run whose quality does not correspond \
             to its sequence"
        );
    }

    #[test]
    fn quality_blob_length_mismatch_appears_in_the_summary() {
        let d = IntegrityDiag::default();
        d.quality_blob_length_mismatch
            .fetch_add(7, Ordering::Relaxed);
        let s = d.summary();
        assert!(
            s.contains("quality_blob_length_mismatch=7"),
            "summary was: {s}"
        );
    }

    /// `all_zero_quality_blobs` stays non-fatal: SRA-Lite ships synthesized
    /// quality by design, so it is expected rather than a defect.
    #[test]
    fn sra_lite_synthesized_quality_stays_non_fatal() {
        let d = IntegrityDiag::default();
        d.all_zero_quality_blobs.fetch_add(1, Ordering::Relaxed);
        assert!(d.any(), "still reported");
        assert!(!d.any_strict_fatal(), "but must not fail a strict run");
    }

    /// The only counter anchored to something outside the decode. Every other
    /// check verifies the decoder against itself, which cannot see a decode
    /// where all streams agree on the wrong answer.
    #[test]
    fn base_count_mismatch_is_strict_fatal() {
        let d = IntegrityDiag::default();
        assert!(!d.any_strict_fatal());
        d.base_count_mismatch.fetch_add(1, Ordering::Relaxed);
        assert!(d.any(), "must be reported");
        assert!(d.any_strict_fatal(), "and must fail a strict run");
    }

    /// `bio_bases_seen` is a tally, not a violation: a healthy run has a large
    /// non-zero value and must still pass.
    #[test]
    fn bio_bases_seen_is_a_tally_not_a_violation() {
        let d = IntegrityDiag::default();
        d.bio_bases_seen.fetch_add(149_883_600, Ordering::Relaxed);
        assert!(!d.any(), "a tally alone is not an integrity problem");
        assert!(!d.any_strict_fatal());
        assert!(d.summary().contains("base_count_mismatch=0"));
    }

    /// A spot undercount is invisible to the base-count check when the bases
    /// happen to total correctly, so it needs its own counter — issue #22 was
    /// exactly that shape.
    #[test]
    fn spot_count_mismatch_is_strict_fatal() {
        let d = IntegrityDiag::default();
        assert!(!d.any_strict_fatal());
        d.spot_count_mismatch.fetch_add(1, Ordering::Relaxed);
        assert!(d.any(), "must be reported");
        assert!(d.any_strict_fatal(), "and must fail a strict run");
        assert!(d.summary().contains("spot_count_mismatch=1"));
    }

    /// The two external anchors are independent: bases can total correctly
    /// while the spot count is wrong, and vice versa.
    #[test]
    fn base_and_spot_anchors_are_independent() {
        let bases_only = IntegrityDiag::default();
        bases_only
            .base_count_mismatch
            .fetch_add(1, Ordering::Relaxed);
        assert!(bases_only.any_strict_fatal());
        assert_eq!(bases_only.spot_count_mismatch.load(Ordering::Relaxed), 0);

        let spots_only = IntegrityDiag::default();
        spots_only
            .spot_count_mismatch
            .fetch_add(1, Ordering::Relaxed);
        assert!(spots_only.any_strict_fatal());
        assert_eq!(spots_only.base_count_mismatch.load(Ordering::Relaxed), 0);
    }

    // -----------------------------------------------------------------------
    // QualityHistogram / quality_histogram_mismatch
    // -----------------------------------------------------------------------

    #[test]
    fn quality_histogram_starts_empty() {
        let h = QualityHistogram::default();
        assert_eq!(h.total(), 0);
        assert_eq!(h.snapshot().len(), QUALITY_HISTOGRAM_BINS);
        assert!(h.snapshot().iter().all(|&n| n == 0));
    }

    #[test]
    fn quality_histogram_publish_accumulates_per_bin() {
        let h = QualityHistogram::default();
        let mut a = [0u64; QUALITY_HISTOGRAM_BINS];
        a[30] = 5;
        a[2] = 1;
        h.publish(&a);

        let mut b = [0u64; QUALITY_HISTOGRAM_BINS];
        b[30] = 7;
        b[40] = 2;
        h.publish(&b);

        let snap = h.snapshot();
        assert_eq!(snap[2], 1);
        assert_eq!(snap[30], 12);
        assert_eq!(snap[40], 2);
        assert_eq!(h.total(), 15);
    }

    /// The whole point of #124: every other quality counter compares lengths,
    /// so a decode emitting the right *number* of plausible bytes at the wrong
    /// values must have somewhere to land — and must abort a strict run.
    #[test]
    fn quality_histogram_mismatch_is_strict_fatal() {
        let d = IntegrityDiag::default();
        assert!(!d.any_strict_fatal());
        d.quality_histogram_mismatch.fetch_add(3, Ordering::Relaxed);
        assert!(d.any(), "must be reported");
        assert!(d.any_strict_fatal(), "and must fail a strict run");
        assert!(d.summary().contains("quality_histogram_mismatch=3"));
        // Independent of every length-based counter, which is the point.
        assert_eq!(d.quality_length_mismatches.load(Ordering::Relaxed), 0);
        assert_eq!(d.quality_blob_length_mismatch.load(Ordering::Relaxed), 0);
    }
}
