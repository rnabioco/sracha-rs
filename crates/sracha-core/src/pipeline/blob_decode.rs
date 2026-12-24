//! Per-blob fastq decode — the hot path that takes the raw bytes of each
//! column blob ([`RawBlobData`]) and produces `(OutputSlot, bytes)`
//! records ready for the writer.
//!
//! Covers: column raw-blob decompression (izip/irzip/zip), page_map
//! expansion, ALTREAD 4na merge with blob-boundary-aware alignment,
//! SRA-Lite quality synthesis, READ_LEN fallbacks, spot segmentation,
//! split-mode routing.
//!
//! Extracted from `pipeline/mod.rs` as part of the pipeline refactor
//! (no behavior change). Tests for the pure helpers (`phred_to_ascii`
//! offset, variant-2 page_map fail-fast, zero-length segment filter,
//! etc.) live in the parent test module where the existing invariants
//! were pinned; keep them there to preserve git-blame traceability.

use std::sync::atomic::Ordering;

use itoa;

use crate::error::Result;
use crate::fastq::{FastqConfig, IntegrityDiag, OutputSlot, QUALITY_HISTOGRAM_BINS, SplitMode};

use super::BlobSlotOutput;

// ---------------------------------------------------------------------------
// Slot LUT layout — keep in sync with `SLOT_LUT_SIZE` in `decode_blob_to_fastq`.
//
// Returns `Some(idx)` when `slot` fits in the inline LUT; `None` punts to the
// overflow Vec scan. ReadN occupies indices 4..SLOT_LUT_SIZE, so any rps that
// could realistically be observed (≤ 12) goes through the fast path.
// ---------------------------------------------------------------------------
#[inline]
fn slot_lut_index(slot: OutputSlot) -> Option<usize> {
    const SLOT_LUT_SIZE: usize = 16;
    let idx = match slot {
        OutputSlot::Single => 0,
        OutputSlot::Read1 => 1,
        OutputSlot::Read2 => 2,
        OutputSlot::Unpaired => 3,
        OutputSlot::ReadN(n) => 4usize.checked_add(n as usize)?,
    };
    (idx < SLOT_LUT_SIZE).then_some(idx)
}

// ---------------------------------------------------------------------------
// FlatBytes — single-allocation alternative to `Vec<Vec<u8>>` for the NAME /
// NAME_FMT per-row strings. The decode hot path needs random access by row
// index but never mutates individual rows, so a flat byte buffer + u32
// offset array gives the same access pattern with one allocation per blob
// instead of one per row (NAME blobs commonly hold 100K+ rows).
// ---------------------------------------------------------------------------

/// Row-indexed byte storage backed by a single contiguous buffer.
///
/// `offsets` has `rows + 1` entries; row `i` is `bytes[offsets[i]..offsets[i+1]]`.
/// Rows are append-only.
pub(crate) struct FlatBytes {
    bytes: Vec<u8>,
    offsets: Vec<u32>,
}

impl FlatBytes {
    fn with_capacity(rows: usize, bytes_cap: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self {
            bytes: Vec::with_capacity(bytes_cap),
            offsets,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.offsets.len() - 1
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.offsets.len() <= 1
    }

    #[inline]
    fn push(&mut self, row: &[u8]) {
        self.bytes.extend_from_slice(row);
        self.offsets.push(self.bytes.len() as u32);
    }

    #[inline]
    fn get(&self, i: usize) -> Option<&[u8]> {
        if i + 1 < self.offsets.len() {
            let s = self.offsets[i] as usize;
            let e = self.offsets[i + 1] as usize;
            Some(&self.bytes[s..e])
        } else {
            None
        }
    }
}

// Shared blob decoders live in `sracha-vdb::blob_codecs` so the fastq
// pipeline and the `sracha vdb dump` command can reach them. Re-exported
// here so the rest of this module and `pipeline::mod` / `pipeline::validate`
// keep using the short unqualified names they've always used.
#[cfg(test)]
pub(crate) use crate::vdb::blob_codecs::expand_via_page_map;
pub(crate) use crate::vdb::blob_codecs::{
    decode_irzip_column, decode_irzip_rows, decode_quality_encoding, decode_raw,
    decode_zip_encoding,
};

/// `INSDC:SRA:read_filter` value for a rejected read.
const READ_FILTER_REJECT: u8 = crate::fastq::ReadFilter::Reject as u8;

/// Overwrite the synthesized quality of every rejected read with the SRA-lite
/// reject score, mirroring ncbi-vdb's `syn_quality` (Q3 for
/// `READ_FILTER == REJECT`, Q30 otherwise).
///
/// `buf` holds one byte per base of the blob; `read_lengths` and `filters` are
/// both flat per-read arrays (`spot * reads_per_spot + read`). Stops quietly at the shorter of the inputs.
fn apply_reject_quality(buf: &mut [u8], read_lengths: &[u32], filters: &[u8]) {
    let reject =
        crate::vdb::encoding::SRA_LITE_REJECT_QUAL + crate::vdb::encoding::QUAL_PHRED_OFFSET;
    let mut offset = 0usize;
    for (i, &len) in read_lengths.iter().enumerate() {
        let end = (offset + len as usize).min(buf.len());
        if filters.get(i) == Some(&READ_FILTER_REJECT) && offset < end {
            buf[offset..end].fill(reject);
        }
        offset += len as usize;
        if offset >= buf.len() {
            break;
        }
    }
}

/// Decode the SPOT_GROUP rows covering one READ blob into per-spot strings.
///
/// Returns `None` when the column is absent, empty, or cannot be resolved to
/// per-row extents (callers then emit an empty `$sg`).
fn decode_spot_groups(raw: &RawBlobData<'_>, num_spots: usize) -> Result<Option<FlatBytes>> {
    if !raw.has_spot_group || raw.spot_group_raw.is_empty() || num_spots == 0 {
        return Ok(None);
    }
    let decoded = decode_raw(
        raw.spot_group_raw,
        raw.spot_group_cs,
        raw.spot_group_id_range,
    )?;
    let zipped = decode_zip_encoding(&decoded)?;
    let bytes: &[u8] = if zipped.is_empty() {
        &decoded.data
    } else {
        &zipped
    };
    let skip = (raw.read_start_id - raw.spot_group_start_id).max(0) as usize;
    let mut out = FlatBytes::with_capacity(num_spots, num_spots);
    if let Some(pm) = decoded.page_map.as_ref() {
        let Ok(extents) = pm.row_extents_range(skip, num_spots) else {
            return Ok(None);
        };
        for e in extents {
            let s = e.offset as usize;
            let end = s + e.len as usize;
            out.push(bytes.get(s..end).unwrap_or(&[]));
        }
    } else if let Some(row_len) = decoded.row_length.map(|l| l as usize).filter(|&l| l > 0) {
        for r in skip..skip + num_spots {
            out.push(bytes.get(r * row_len..(r + 1) * row_len).unwrap_or(&[]));
        }
    } else {
        return Ok(None);
    }
    Ok(Some(out))
}

/// Materialize the READ_TYPE rows covering one READ blob, one row per spot.
///
/// VDB stores only the distinct READ_TYPE rows; the page map says how many
/// consecutive spots share each record. A run whose read types
/// never change collapses to a single record — SRR18959644's first record
/// covers 22,227,968 spots — and a blob straddling a change in read types
/// holds two. Indexing the unexpanded buffer per spot therefore reads the
/// wrong record for every spot past the first, which silently dropped the one
/// spot whose biological read picked up its neighbour's technical flag.
///
/// Expanding the whole blob would cost tens of MiB per READ blob against
/// those long runs, so only the `[skip_rows, skip_rows + take_rows)` window
/// this blob needs is built. The result is indexed from row 0.
///
/// Blobs with no page map (or an identity mapping) already carry one row per spot
/// and are sliced directly.
fn read_type_rows_for_blob(
    data: &[u8],
    page_map: Option<&crate::vdb::blob::PageMap>,
    reads_per_spot: usize,
    skip_rows: usize,
    take_rows: usize,
) -> Vec<u8> {
    if data.is_empty() || reads_per_spot == 0 || take_rows == 0 {
        return Vec::new();
    }
    // `lengths` counts elements per row; READ_TYPE elements are single bytes.
    let row_len = page_map
        .and_then(|pm| pm.lengths.first().copied())
        .filter(|&l| l > 0)
        .map_or(reads_per_spot, |l| l as usize);
    if data.len() < row_len {
        return Vec::new();
    }

    let Some(pm) = page_map.filter(|pm| !pm.mapping.is_identity()) else {
        // One row per spot already. A blob holding a single row against many
        // spots is a constant column stored without runs; repeat it.
        if data.len() == row_len {
            return data.repeat(take_rows);
        }
        let start = (skip_rows * row_len).min(data.len());
        let end = (start + take_rows * row_len).min(data.len());
        return data[start..end].to_vec();
    };

    // Only the requested window is materialized: one READ_TYPE record can
    // cover millions of spots, so expanding the whole blob would cost tens of
    // MiB per READ blob.
    let Ok(extents) = pm.row_extents_range(skip_rows, take_rows) else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(take_rows * row_len);
    for extent in &extents {
        let start = extent.offset as usize;
        let end = start + extent.len as usize;
        if end > data.len() {
            break;
        }
        out.extend_from_slice(&data[start..end]);
    }
    out
}

// ---------------------------------------------------------------------------
// Phase 2: Parse VDB + output FASTQ
// ---------------------------------------------------------------------------

/// Convert raw Phred quality bytes (as read from the physical `QUALITY`
/// column) into Phred+33 ASCII-encoded bytes ready for FASTQ output.
///
/// Returns `(encoded, is_empty)` where `is_empty` is true when the input
/// is empty or all-zero (both cases mean "no real quality data — caller
/// should synthesize a fallback"). Every other byte goes through
/// [`crate::vdb::encoding::phred_to_ascii`], which adds `+33` verbatim.
/// Raw Q0 maps to `!` — older srf-load archives (e.g. DRR000918) do
/// legitimately store Q0 and fasterq-dump preserves it as-is.
///
/// Extracted so the invariant "raw column bytes always get +33 applied,
/// never passed through as ASCII" is unit-testable independently of the
/// rest of the decode pipeline. An earlier implementation tried to
/// detect already-encoded inputs via an `all_valid_ascii` heuristic and
/// silently skipped the offset — that branch misfired on files whose
/// raw Phred distribution happened to be entirely in [33, 126] (e.g.
/// DRR040728) and produced systematic off-by-33 quality divergence.
pub(super) fn encode_raw_quality_for_fastq(mut quality_data: Vec<u8>) -> (Vec<u8>, bool) {
    // Single fused pass over the owned buffer: apply `+33` (saturating, same
    // as `phred_to_ascii`) in place while OR-accumulating the raw bytes so an
    // all-zero blob is detected without a second scan or a second buffer.
    let mut any = 0u8;
    for b in quality_data.iter_mut() {
        any |= *b;
        *b = b.saturating_add(crate::vdb::encoding::QUAL_PHRED_OFFSET);
    }
    if any == 0 {
        return (Vec::new(), true);
    }
    (quality_data, false)
}

// ---------------------------------------------------------------------------
// Batch-parallel blob decode types and helpers
// ---------------------------------------------------------------------------

/// Raw bytes for a single blob across all columns.
/// Holds borrowed slices into the mmap (zero-copy) so this is Send
/// as long as the mmap outlives the parallel closure.
pub(crate) struct RawBlobData<'a> {
    /// READ column raw bytes.
    pub(crate) read_raw: &'a [u8],
    /// Row count (id_range) for the READ blob.
    pub(crate) read_id_range: u64,
    /// Start row id of the READ blob — used to align ALTREAD (which may
    /// be chunked into differently-sized blobs).
    pub(crate) read_start_id: i64,
    /// QUALITY column raw bytes (empty if column absent or blob out of range).
    pub(crate) quality_raw: &'a [u8],
    /// Row count for the QUALITY blob (0 if absent).
    pub(crate) quality_id_range: u64,
    /// Checksum type for the QUALITY column.
    pub(crate) quality_cs: u8,
    /// READ_LEN column raw bytes (empty if column absent).
    pub(crate) read_len_raw: &'a [u8],
    /// Row count for the READ_LEN blob (0 if absent).
    pub(crate) read_len_id_range: u64,
    /// Start row id of the READ_LEN blob — needed when READ_LEN and READ
    /// have different blob boundaries (e.g. DRR023226: READ has 4,908
    /// blobs of 2,048 rows, READ_LEN has 4,726 blobs starting with one
    /// of 374,784 rows). Look up by READ's starting row id and skip
    /// `(read_start_id - read_len_start_id) * rps` length values to
    /// reach the values that pair with this READ blob's spots.
    pub(crate) read_len_start_id: i64,
    /// Checksum type for the READ_LEN column.
    pub(crate) read_len_cs: u8,
    /// NAME column raw bytes (empty if column absent).
    pub(crate) name_raw: &'a [u8],
    /// Row count for the NAME blob (0 if absent).
    pub(crate) name_id_range: u64,
    /// Checksum type for the NAME column.
    pub(crate) name_cs: u8,
    /// READ_TYPE column raw bytes (empty if column absent).
    pub(crate) read_type_raw: &'a [u8],
    /// Row count for the READ_TYPE blob (0 if absent).
    pub(crate) read_type_id_range: u64,
    /// First row id covered by the READ_TYPE blob. Like READ_LEN, the
    /// column's blob boundaries need not line up with READ's, so the blob is
    /// located by row id and this offset skips to the rows that pair with
    /// this READ blob.
    pub(crate) read_type_start_id: i64,
    /// Checksum type for the READ_TYPE column.
    pub(crate) read_type_cs: u8,
    /// READ_FILTER column raw bytes (empty if not requested or absent).
    pub(crate) read_filter_raw: &'a [u8],
    pub(crate) read_filter_id_range: u64,
    /// First row id covered by the READ_FILTER blob (located by row id, like
    /// READ_TYPE).
    pub(crate) read_filter_start_id: i64,
    pub(crate) read_filter_cs: u8,
    /// Whether READ_FILTER should be read (column present and needed).
    pub(crate) has_read_filter: bool,
    /// SPOT_GROUP column raw bytes (empty if not requested or absent).
    pub(crate) spot_group_raw: &'a [u8],
    pub(crate) spot_group_id_range: u64,
    pub(crate) spot_group_start_id: i64,
    pub(crate) spot_group_cs: u8,
    /// Whether SPOT_GROUP should be read (column present and `$sg` used).
    pub(crate) has_spot_group: bool,
    /// Whether there is a READ_LEN column at all.
    pub(crate) has_read_len: bool,
    /// Whether there is a NAME column at all.
    pub(crate) has_name: bool,
    /// Whether there is a READ_TYPE column at all.
    pub(crate) has_read_type: bool,
    /// ALTREAD column raw bytes (4na ambiguity mask; also used for name reconstruction detection).
    pub(crate) altread_raw: &'a [u8],
    /// Row count for the ALTREAD blob (0 if absent).
    pub(crate) altread_id_range: u64,
    /// Start row id of the ALTREAD blob. Needed because ALTREAD and READ
    /// can be chunked into blobs with different row counts — e.g.
    /// DRR035866 has READ in 4096-row blobs but ALTREAD in 8192-row
    /// blobs. We look up the ALTREAD blob by row id rather than by
    /// index, and use this field to compute the row offset within the
    /// padded ALTREAD buffer when the blobs don't align 1:1.
    pub(crate) altread_start_id: i64,
    /// Checksum type for the ALTREAD column.
    pub(crate) altread_cs: u8,
    /// Whether the ALTREAD column exists (independent of Illumina name parts).
    pub(crate) has_altread: bool,
    /// X column raw bytes.
    pub(crate) x_raw: &'a [u8],
    pub(crate) x_id_range: u64,
    pub(crate) x_cs: u8,
    /// Y column raw bytes.
    pub(crate) y_raw: &'a [u8],
    pub(crate) y_id_range: u64,
    pub(crate) y_cs: u8,
    /// Whether Illumina name parts (ALTREAD + X + Y) are available.
    pub(crate) has_illumina_name_parts: bool,
    /// Shared name format templates (from skey index), sorted by spot_start.
    pub(crate) name_templates: &'a [Vec<u8>],
    /// Starting spot_id for each name template (parallel to name_templates).
    pub(crate) name_spot_starts: &'a [i64],
    /// NAME_FMT column raw bytes (empty if column absent). When present,
    /// overrides the skey-based spot-range mapping with a per-spot
    /// template string — required for archives whose tiles interleave
    /// at fine granularity along the spot axis (DRR040793 et al).
    pub(crate) name_fmt_raw: &'a [u8],
    /// Row count for the NAME_FMT blob (0 if absent).
    pub(crate) name_fmt_id_range: u64,
    /// Checksum type for the NAME_FMT column.
    pub(crate) name_fmt_cs: u8,
    /// Whether the NAME_FMT column exists.
    pub(crate) has_name_fmt: bool,
    /// Reads-per-spot from table metadata (fallback when READ_LEN absent).
    pub(crate) metadata_reads_per_spot: Option<usize>,
    /// Fixed spot length in bases (from READ column page_size).
    pub(crate) fixed_spot_len: Option<u32>,
    /// Per-read lengths from NCBI EUtils API or VDB metadata (used as
    /// fallback when READ_LEN column is absent). Borrowed from the outer
    /// `decode_and_write` scope so we don't clone a Vec per blob.
    pub(crate) fallback_read_lengths: Option<&'a [u32]>,
    /// Per-read types (0=biological, 1=technical) from VDB metadata,
    /// used as a fallback when the physical READ_TYPE column is absent.
    pub(crate) fallback_read_types: Option<&'a [u8]>,
}

/// Decode a single blob and produce FASTQ records directly.
///
/// This fused function replaces the former two-step decode_blob_to_spots +
/// format_spot, eliminating intermediate `SpotRecord` allocations. It operates
/// only on borrowed data (Send-safe for rayon).
///
/// Returns `(records, num_spots)`.
/// Per-call immutable context shared across every blob decode of a run.
/// Replaces the prior 8-argument `decode_blob_to_fastq` signature with a
/// single `ctx` reference plus per-blob position.
pub(crate) struct BlobDecodeCtx<'a> {
    pub(crate) run_name: &'a str,
    pub(crate) config: &'a FastqConfig,
    pub(crate) diag: &'a IntegrityDiag,
    pub(crate) is_lite: bool,
    pub(crate) read_cs: u8,
    /// Whether the source table exposes spot names (the SEQUENCE schema's
    /// NAME/SPOT_NAME column, physical or virtual). Controls the default
    /// defline: when `true` the name field is emitted (reconstructed name, or
    /// the spot number as fasterq-dump's synthesized fallback); when `false`
    /// (PacBio/ONT CONSENSUS, which has no NAME column) it is omitted, matching
    /// fasterq-dump's `DSD_FASTQ_NO_NAME` template.
    pub(crate) has_name_column: bool,
    /// Native per-spot read names recovered from the skey text index, in
    /// global row order, for PacBio/ONT `GenericFastq` runs that have no
    /// physical NAME column and no X/Y coordinates. `None` for every other
    /// run. Each blob slices its own spot range out of this.
    pub(crate) skey_spot_names: Option<&'a [Vec<u8>]>,
    /// Tally each decoded quality byte into `diag.quality_histogram` so the
    /// run can be checked against the loader's `STATS/QUALITY`. Off unless
    /// `--verify` is passed: it costs one increment per base.
    pub(crate) verify_quality: bool,
}

/// Decode the ALTREAD blob (when present) and merge its per-base 4na
/// ambiguity mask into `read_data`. Best-effort: small or malformed
/// ALTREAD blobs log at debug and leave the 2na basecalls untouched
/// rather than refusing the whole spot. The variant-2 random-access
/// shape (`data_runs.len() == total_rows`, multi-length, repurposed as
/// `data_offset[]`) routes through [`PageMap::pad_random_access_rows`]
/// to reconstruct rows from a deduplicated data buffer. The variant-2
/// non-random-access shape (`data_runs.is_empty()`, multi-length) still
/// errors with [`sracha_vdb::Error::UnsupportedFormat`] (surfaced as
/// [`Error::Vdb`]) — silent skip would leak real N annotations and
/// we don't yet have a validated decoder for that shape.
///
/// `read_page_map` is the (post-data_runs) READ page_map for this blob;
/// when ALTREAD and READ blobs share row boundaries, its per-logical-row
/// lengths feed `pad_trimmed_rows_variable` so each padded ALTREAD row
/// matches its READ row's true width. Without this, variable-length
/// Illumina runs (adapter-trimmed reads, SRR33907345 et al.) either
/// erred inside `pad_trimmed_rows_fixed` or misaligned the padded
/// buffer against READ, and the fallback silently leaked N annotations
/// through as raw 2na bases (AAAAA vs NNNNN in the diff).
fn apply_altread_merge(
    read_data: &mut [u8],
    raw: &RawBlobData<'_>,
    read_page_map: Option<&crate::vdb::blob::PageMap>,
    actual_bases: usize,
    blob_idx: usize,
) -> Result<()> {
    // ALTREAD decode is best-effort: some (usually very small) blobs
    // fail to decompress — e.g. a 5-byte payload where neither deflate
    // nor zlib produces valid output. Previously this was masked by
    // only running the merge when !has_illumina_name_parts, but that
    // also skipped the merge for modern Illumina runs that do need
    // it. Now we attempt the merge always and tolerate decode errors.
    let alt_result =
        decode_raw(raw.altread_raw, raw.altread_cs, raw.altread_id_range).and_then(|alt_decoded| {
            let alt_page_map = alt_decoded.page_map.clone();
            let altread_data = decode_zip_encoding(&alt_decoded)?;
            Ok((alt_page_map, altread_data))
        });
    let (alt_page_map, altread_data) = match alt_result {
        Ok(v) => v,
        Err(e) => {
            tracing::debug!("blob {blob_idx}: ALTREAD decode skipped: {e}");
            return Ok(());
        }
    };

    // Physical ALTREAD is `<INSDC:4na:bin>zip_encoding#1 .ALTREAD =
    // trim<0,0>(…)` — one byte per base in the low nibble, stored
    // as variable-length rows with leading zeros stripped. Pad each
    // row back to the full per-row length (right-aligning the
    // stored bytes because `trim<0, 0>` trims from the left) using
    // the page_map, then merge byte-per-base.
    //
    // Fail-fast guard for the *non*-random-access flavor of v1 variant 2:
    // `data_runs` empty + multi-length, with nonzero bytes still in the
    // data buffer. We don't have a validated decoder or fixture for this
    // shape (it's distinct from the variant-2 RA shape handled below),
    // and silently skipping the merge leaks real N annotations into FASTQ
    // (0.01–1.5% sequence divergence vs fasterq-dump). Refuse rather than
    // emit potentially-wrong FASTQ.
    if let Some(pm) = alt_page_map.as_ref()
        && pm.lengths.len() > 1
        && pm.mapping.is_identity()
        && altread_data.iter().any(|&b| b != 0)
    {
        return Err(sracha_vdb::Error::UnsupportedFormat {
            format: "page_map v1 variant 2 non-random-access in ALTREAD".into(),
            hint: format!(
                "ALTREAD blob {blob_idx} stores {} rows with {} unique length values via \
                 a variant-2 non-random-access page_map (no data_runs); sracha doesn't \
                 have a byte-identity-validated decoder for this shape. Refusing to emit \
                 potentially-wrong FASTQ — use fasterq-dump for this file, or file an \
                 issue with the accession so we can add coverage.",
                pm.leng_runs.iter().sum::<u32>(),
                pm.lengths.len(),
            ),
        }
        .into());
    }

    // Pad ALTREAD across its *whole* blob (which may be larger
    // than the READ blob), then slice the portion covering
    // READ's row range. DRR035866 has READ in 4096-row blobs
    // but ALTREAD in 8192-row blobs — pairing by blob index
    // merges ALTREAD rows 1..4096 against READ rows 4097..8192,
    // producing N's at random positions in unrelated records.
    //
    // When ALTREAD and READ blob rows align 1:1 (the common case),
    // feed READ's per-logical-row lengths into the variable-target
    // pad so each ALTREAD row matches its READ row's true width.
    // Otherwise fall back to the uniform `row_bases` fixed path,
    // which still covers DRR035866-style 2:1 ALTREAD-blob cases
    // where rows are fixed-length anyway.
    let row_bases = actual_bases / raw.read_id_range.max(1) as usize;
    let per_row_lens = alt_page_map.as_ref().and_then(|alt_pm| {
        let read_pm = read_page_map?;
        // `leng_runs` already carries one length per logical row, matching the
        // row-by-row layout of `read_data` after the expansion above.
        (alt_pm.total_rows() == read_pm.total_rows()).then(|| read_pm.logical_row_lengths())
    });
    // Random-access page maps (version 2) give each row its own element
    // offset into `altread_data`, and several rows can share one offset —
    // write-time dedup, so the stored buffer is far smaller than
    // `sum(lengths × leng_runs)`. DRR024182 blob 162 hits this: 8192 rows /
    // 77 unique lengths / 1981 stored bytes / only 17 unique offsets (6481
    // rows share offset 0). `pad_trimmed_rows_*` resolve every mapping
    // through `PageMap::row_extents`, so no special case is needed here.
    let padded_ok = alt_page_map.as_ref().and_then(|pm| {
        if altread_data.is_empty() {
            return None;
        }
        // When the READ blob aligns 1:1 with ALTREAD, pad each row to its
        // READ-derived logical width; otherwise (e.g. DRR035866-style 2:1
        // ALTREAD blob) pad to the uniform `row_bases` width across every
        // ALTREAD row, and the merge step slices the relevant
        // `row_offset * row_bases` portion.
        if let Some(lens) = per_row_lens.as_ref() {
            match pm.pad_trimmed_rows_variable(
                &altread_data,
                lens,
                crate::vdb::blob::TrimSide::Leading,
            ) {
                Ok(v) => return Some(v),
                Err(e) => {
                    tracing::debug!("blob {blob_idx}: ALTREAD pad_trimmed_rows_variable err: {e}");
                    return None;
                }
            }
        }
        if row_bases == 0 {
            return None;
        }
        match pm.pad_trimmed_rows_fixed(
            &altread_data,
            row_bases,
            crate::vdb::blob::TrimSide::Leading,
        ) {
            Ok(v) => Some(v),
            Err(e) => {
                tracing::debug!("blob {blob_idx}: ALTREAD pad_trimmed_rows_fixed err: {e}");
                None
            }
        }
    });

    match padded_ok {
        Some(padded) => {
            // 1:1 alignment (variable-length path): padded length
            // equals `actual_bases` and row_offset is zero, so the
            // merge runs over the whole buffer.
            //
            // Mismatched-blob-size alignment (fixed-length fallback):
            // padded is `alt_total_rows * row_bases` with uniform
            // rows, so skip `row_offset * row_bases` bytes to reach
            // READ's first row inside the padded ALTREAD buffer.
            let row_offset = (raw.read_start_id - raw.altread_start_id).max(0) as usize;
            let byte_offset = if per_row_lens.is_some() {
                0
            } else {
                row_offset * row_bases
            };
            if byte_offset < padded.len() {
                let slice_end = byte_offset + actual_bases.min(padded.len() - byte_offset);
                crate::vdb::encoding::merge_altread_bin(
                    read_data,
                    &padded[byte_offset..slice_end],
                    actual_bases,
                );
            }
        }
        None => {
            // Remaining path for the case where alt_page_map is
            // None or row_bases math doesn't work out. The
            // variant-2 case (most common cause of misalignment)
            // is caught above and errors out; reaching here means
            // either no page map or a more unusual shape. Skip
            // the merge rather than corrupt — this was the
            // behavior before the variant-2 check was added, and
            // it produces 0 divergence on the validation fixtures
            // we do have coverage for.
            tracing::debug!(
                "blob {blob_idx}: ALTREAD merge skipped — cannot align \
                 (row_bases={row_bases}, actual={actual_bases}, stored={})",
                altread_data.len(),
            );
        }
    }

    Ok(())
}

pub(crate) fn decode_blob_to_fastq(
    raw: &RawBlobData<'_>,
    ctx: &BlobDecodeCtx<'_>,
    blob_idx: usize,
    spots_before: u64,
) -> Result<(Vec<BlobSlotOutput>, u64)> {
    let BlobDecodeCtx {
        run_name,
        config,
        diag,
        is_lite,
        read_cs,
        has_name_column,
        skey_spot_names,
        verify_quality,
    } = *ctx;
    // ------------------------------------------------------------------
    // Decode READ blob -> 2na -> ASCII bases.
    // ------------------------------------------------------------------
    let read_decoded = decode_raw(raw.read_raw, read_cs, raw.read_id_range)?;
    let total_bits = read_decoded.data.len() * 8;
    let adjust = read_decoded.adjust as usize;
    let actual_bases = (total_bits.saturating_sub(adjust)) / 2;
    let mut read_data = crate::vdb::encoding::unpack_2na(&read_decoded.data, actual_bases);
    let read_page_map = read_decoded.page_map;

    // Blobs may deduplicate identical rows — two spots with identical base
    // calls get written once and materialized again on read, either via
    // repeat counts or via per-row offsets into a vocabulary. Without
    // expansion the duplicate rows drop out at blob boundaries and every
    // subsequent spot drifts. On the unpacked 2na buffer the page map's
    // `lengths` are bases per row, matching one byte per base in `read_data`,
    // so the element size is 1.
    if let Some(ref pm) = read_page_map
        && !pm.mapping.is_identity()
    {
        match pm.expand_rows(&read_data, 1) {
            Ok(expanded) => read_data = expanded,
            Err(e) => {
                tracing::debug!("blob {blob_idx}: READ row expansion skipped: {e}");
            }
        }
    }
    let actual_bases = read_data.len();

    // ------------------------------------------------------------------
    // Decode QUALITY blob (skipped entirely in FASTA mode, and also for
    // SRA-Lite runs — the stored bytes there are synthetic placeholders
    // (e.g. Q3 reject/'$') that don't match fasterq-dump's syn_quality
    // output, so we force the synthesis fallback below).
    // ------------------------------------------------------------------
    let (quality_all, quality_is_empty): (Vec<u8>, bool) = if config.fasta || is_lite {
        (Vec::new(), true)
    } else {
        let quality_data: Vec<u8> = if !raw.quality_raw.is_empty() {
            let qdecoded = decode_raw(raw.quality_raw, raw.quality_cs, raw.quality_id_range)?;
            let qpage_map = qdecoded.page_map.clone();
            let mut qdata = decode_quality_encoding(&qdecoded)?;
            // Expand quality data via page map data_runs if present.
            // Some blobs (e.g., PacBio) store repeated rows once with
            // data_runs > 1; the decompressed data only contains unique
            // rows and must be expanded to match the total base count.
            if let Some(ref pm) = qpage_map
                && !pm.mapping.is_identity()
            {
                qdata = pm.expand_rows(&qdata, 1)?;
            }
            // The `q4` Illumina schema stores four log-odds channels per
            // base rather than one phred byte. The logical phred column is
            // `log_odds_to_phred(cut<0>(.QUALITY))`, so de-interleave channel
            // 0 and map it; reading the raw stream as phred yields values far
            // outside the phred range (#113).
            qdata
        } else {
            Vec::new()
        };

        // Tally the raw Phred values for the end-of-run comparison against
        // `STATS/QUALITY`. Done here, on the whole decoded blob, for two
        // reasons: these are the exact bytes the loader's `qual_stats`
        // trigger saw (whole QUALITY rows, before the +33 FASTQ offset), and
        // counting the blob rather than the emitted records keeps the total a
        // property of the archive rather than of `--skip-technical` /
        // `--min-read-len`.
        //
        // Accumulated in a stack-local and published once per blob; an atomic
        // per base would be contended across every rayon worker.
        if verify_quality && !quality_data.is_empty() {
            let mut local = [0u64; QUALITY_HISTOGRAM_BINS];
            for &q in &quality_data {
                local[q as usize] += 1;
            }
            diag.quality_histogram.publish(&local);
        }

        let quality_len = quality_data.len();
        let (all, is_empty) = encode_raw_quality_for_fastq(quality_data);
        if is_empty && quality_len != 0 {
            diag.all_zero_quality_blobs.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                "quality blob {} is all-zero ({} bytes) — synthesizing Phred fallback",
                blob_idx,
                quality_len,
            );
        }
        (all, is_empty)
    };

    // Invariant: the decoded quality stream covers exactly the bases this
    // blob decoded. Both are one byte per base.
    //
    // The per-spot slicing below cannot check this. It takes
    // `spot_total_bases` from wherever the cursor points, so a quality buffer
    // of the wrong total size still yields a correctly *sized* slice for every
    // spot — of the wrong bytes. #111 (0.75x) and #113 (3.13x) both shipped
    // through that blind spot with sequences, names and counts all correct.
    if !quality_is_empty && quality_all.len() != read_data.len() {
        diag.quality_blob_length_mismatch
            .fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            "blob {blob_idx}: decoded quality is {} bytes for {} bases — the quality \
             stream does not correspond to the sequence stream, so records from this \
             blob would carry quality read from the wrong offsets",
            quality_all.len(),
            read_data.len(),
        );
    }

    // ------------------------------------------------------------------
    // N-masking: ALTREAD (4na) ambiguity merge.
    //
    // Physical ALTREAD is always <INSDC:4na:bin> — it holds the 4na
    // ambiguity mask that the VDB schema `bit_or`s over the 2na basecalls
    // to produce the canonical READ column. The X+Y columns enable NAME
    // reconstruction but don't change ALTREAD's semantics; earlier
    // versions of this code mistakenly assumed X+Y-present meant
    // "ALTREAD is a name template" and skipped the merge, producing
    // garbage for Illumina runs.
    //
    // No quality-based N-masking fallback: fasterq-dump emits the raw
    // 2na basecalls for low-quality positions (Q <= 2 is common in
    // late-cycle Illumina reads) and only replaces with N where ALTREAD
    // says so. A Q-based mask over-writes real bases, causing
    // FAIL_SEQ divergences validated on accessions like DRR006688.
    // ------------------------------------------------------------------
    if raw.has_altread && !raw.altread_raw.is_empty() {
        apply_altread_merge(
            &mut read_data,
            raw,
            read_page_map.as_ref(),
            actual_bases,
            blob_idx,
        )?;
    }

    // Quality fallback buffer for SRA-lite / empty quality. Default to the
    // SRA-Lite *pass* constant (Q30 / '?') because fasterq-dump's
    // syn_quality emits Q30 for any spot that passes the read filter, and
    // fast-filter data is the overwhelming majority of SRA-Lite runs. The
    // previous code used REJECT (Q3 / '$') under `is_lite`, which diverged
    // from fasterq-dump's output for every record on DRR035195-style
    // delite-processed runs.
    let lite_qual_char =
        crate::vdb::encoding::SRA_LITE_PASS_QUAL + crate::vdb::encoding::QUAL_PHRED_OFFSET;
    let mut lite_qual_buf: Option<Vec<u8>> = if quality_is_empty {
        Some(vec![lite_qual_char; read_data.len()])
    } else {
        None
    };

    // ------------------------------------------------------------------
    // Decode READ_LEN blob -> irzip/izip -> u32 lengths.
    // ------------------------------------------------------------------
    let (read_lengths, reads_per_spot): (Vec<u32>, usize) = if raw.has_read_len
        && !raw.read_len_raw.is_empty()
    {
        let rldecoded = decode_raw(raw.read_len_raw, raw.read_len_cs, raw.read_len_id_range)?;

        let rps = rldecoded
            .page_map
            .as_ref()
            .and_then(|pm| pm.lengths.first().copied())
            .unwrap_or(1) as usize;

        // Rows of the READ_LEN blob that pair with this READ blob. Its blob
        // may cover far more rows than READ's (DRR023226, SRR18959644).
        let skip_rows = (raw.read_start_id - raw.read_len_start_id).max(0) as usize;
        let take_rows = raw.read_id_range as usize;
        let windowed = decode_irzip_rows(&rldecoded, skip_rows, take_rows)?;
        let is_windowed = windowed.is_some();
        let rl_bytes = match windowed {
            Some(bytes) => bytes,
            None => decode_irzip_column(&rldecoded)?,
        };

        let mut lengths: Vec<u32> = rl_bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&chunk| u32::from_le_bytes(chunk))
            .collect();

        // Without a page map the values are one record per row: skip
        // `skip_rows * rps` of them and keep `take_rows * rps`.
        let row_offset = skip_rows * rps;
        let row_take = take_rows * rps;
        if !is_windowed && (row_offset > 0 || lengths.len() > row_take) {
            let end = (row_offset + row_take).min(lengths.len());
            let start = row_offset.min(end);
            // In-place trim: shift the kept window to the front, then
            // truncate. Avoids reallocating a fresh Vec<u32> on every
            // blob whose READ_LEN spans more rows than READ does.
            if start > 0 {
                lengths.copy_within(start..end, 0);
            }
            lengths.truncate(end - start);
        }

        if blob_idx == 0 {
            tracing::debug!(
                "READ_LEN: {} values, reads_per_spot={}, first_10={:?}",
                lengths.len(),
                rps,
                &lengths[..lengths.len().min(10)],
            );
        }

        (lengths, rps)
    } else if !raw.has_read_len {
        // No READ_LEN column. Use fallback read structure from API or
        // VDB metadata.
        if let Some(ref api_lens) = raw.fallback_read_lengths {
            // Fallback: we know the exact per-read lengths.
            let rps = api_lens.len();
            let spot_len: u32 = api_lens.iter().sum();
            let total_bases = read_data.len() as u32;
            let n_spots = total_bases / spot_len.max(1);

            if blob_idx == 0 {
                tracing::debug!(
                    "using fallback read lengths: {:?}, spot_len={}, n_spots={}",
                    api_lens,
                    spot_len,
                    n_spots,
                );
            }

            let mut row_lengths = Vec::with_capacity(n_spots as usize * rps);
            for _ in 0..n_spots {
                row_lengths.extend_from_slice(api_lens);
            }
            // Handle remainder (partial last spot).
            let used = n_spots * spot_len;
            if used < total_bases {
                let remainder = total_bases - used;
                row_lengths.push(remainder);
            }
            (row_lengths, rps)
        } else {
            // Fallback: use page map / metadata heuristics.
            let meta_rps = raw.metadata_reads_per_spot.unwrap_or(1);
            if let Some(ref pm) = read_page_map {
                if blob_idx == 0 {
                    tracing::debug!(
                        "READ page_map (no READ_LEN): lengths={:?}, leng_runs={:?}, data_recs={}",
                        &pm.lengths[..pm.lengths.len().min(10)],
                        &pm.leng_runs[..pm.leng_runs.len().min(10)],
                        pm.data_recs,
                    );
                }
                let mut row_lengths = Vec::new();
                // Determine the expected per-spot length from the most
                // common (smallest reasonable) page-map entry.
                let typical_spot_len = pm
                    .lengths
                    .iter()
                    .copied()
                    .filter(|&l| l > 0 && l <= 100_000)
                    .min()
                    .unwrap_or(0);

                for (len, run) in pm.lengths.iter().zip(pm.leng_runs.iter()) {
                    for _ in 0..*run {
                        if *len <= 100_000 || typical_spot_len == 0 {
                            // Normal per-spot entry: split into reads.
                            let spot_len = *len;
                            if meta_rps > 1 && spot_len > 0 {
                                let per_read = spot_len / meta_rps as u32;
                                for r in 0..meta_rps as u32 {
                                    if r < meta_rps as u32 - 1 {
                                        row_lengths.push(per_read);
                                    } else {
                                        row_lengths.push(spot_len - per_read * r);
                                    }
                                }
                            } else {
                                row_lengths.push(spot_len);
                            }
                        } else {
                            // Blob-aggregate entry: split into individual
                            // spots using the typical spot length.
                            let n_spots = *len / typical_spot_len;
                            let remainder = *len - n_spots * typical_spot_len;
                            for s in 0..n_spots {
                                let spot_len = if s == n_spots - 1 {
                                    typical_spot_len + remainder
                                } else {
                                    typical_spot_len
                                };
                                if meta_rps > 1 {
                                    let per_read = spot_len / meta_rps as u32;
                                    for r in 0..meta_rps as u32 {
                                        if r < meta_rps as u32 - 1 {
                                            row_lengths.push(per_read);
                                        } else {
                                            row_lengths.push(spot_len - per_read * r);
                                        }
                                    }
                                } else {
                                    row_lengths.push(spot_len);
                                }
                            }
                        }
                    }
                }
                (row_lengths, meta_rps)
            } else if let Some(spot_len) = raw.fixed_spot_len.filter(|_| meta_rps > 1) {
                // No page map but we know the fixed spot length from the
                // READ column metadata. Split blob into uniform spots.
                let total = read_data.len() as u32;
                let n_spots = total / spot_len.max(1);
                let mut row_lengths = Vec::with_capacity(n_spots as usize * meta_rps);
                for s in 0..n_spots {
                    let sl = if s < n_spots - 1 {
                        spot_len
                    } else {
                        total - spot_len * s
                    };
                    let per_read = sl / meta_rps as u32;
                    for r in 0..meta_rps as u32 {
                        if r < meta_rps as u32 - 1 {
                            row_lengths.push(per_read);
                        } else {
                            row_lengths.push(sl - per_read * r);
                        }
                    }
                }
                (row_lengths, meta_rps)
            } else {
                (vec![read_data.len() as u32], 1)
            }
        }
    } else {
        // has_read_len but raw is empty (blob out of range).
        (vec![read_data.len() as u32], 1)
    };

    // ------------------------------------------------------------------
    // Decode NAME blob.
    // ------------------------------------------------------------------
    let spot_names: Option<FlatBytes> = if raw.has_name && !raw.name_raw.is_empty() {
        let ndecoded = decode_raw(raw.name_raw, raw.name_cs, raw.name_id_range)?;
        let name_bytes = decode_zip_encoding(&ndecoded)?;

        let num_spots = read_lengths
            .len()
            .checked_div(reads_per_spot)
            .unwrap_or(read_lengths.len());

        if let Some(ref pm) = ndecoded.page_map {
            let mut names = FlatBytes::with_capacity(num_spots, name_bytes.len());
            let mut offset = 0usize;
            for (len, run) in pm.lengths.iter().zip(pm.leng_runs.iter()) {
                let name_len = *len as usize;
                for _ in 0..*run {
                    if offset + name_len <= name_bytes.len() {
                        names.push(&name_bytes[offset..offset + name_len]);
                        offset += name_len;
                    }
                }
            }
            if blob_idx == 0 {
                tracing::debug!(
                    "NAME: {} names decoded, first={:?}",
                    names.len(),
                    names.get(0).map(String::from_utf8_lossy),
                );
            }
            Some(names)
        } else if let Some(row_len) = ndecoded.row_length {
            let rl = row_len as usize;
            name_bytes.len().checked_div(rl).map(|row_count| {
                let mut names = FlatBytes::with_capacity(row_count, name_bytes.len());
                for c in name_bytes.chunks(rl) {
                    names.push(c);
                }
                names
            })
        } else {
            let delimiter = if name_bytes.contains(&0) { 0u8 } else { b'\n' };
            let mut names = FlatBytes::with_capacity(num_spots, name_bytes.len());
            for s in name_bytes
                .split(|&b| b == delimiter)
                .filter(|s| !s.is_empty())
            {
                names.push(s);
            }
            if !names.is_empty() { Some(names) } else { None }
        }
    } else {
        None
    };

    // ------------------------------------------------------------------
    // Illumina name reconstruction from skey templates + X + Y columns.
    // When NAME is absent but X/Y are present, fill in $X/$Y placeholders
    // in the skey-derived template for each spot. ALTREAD is NOT required:
    // its bytes carry the 4na ambiguity mask (handled separately above);
    // the templates themselves live in the skey index.
    // ------------------------------------------------------------------
    let spot_names: Option<FlatBytes> = if spot_names.is_none()
        && raw.has_illumina_name_parts
        && !raw.x_raw.is_empty()
        && !raw.y_raw.is_empty()
    {
        // Decode ALTREAD blob → name format template(s).
        // ALTREAD stores ASCII name templates — use raw decoded data directly
        // (not zip_encoding, as these are plain text strings).
        // Use name templates preloaded from the skey index.

        // Decode X column → u32 coordinates (irzip/izip encoded integers).
        let x_decoded = decode_raw(raw.x_raw, raw.x_cs, raw.x_id_range)?;
        let x_bytes = decode_irzip_column(&x_decoded)?;

        // Decode Y column → u32 coordinates (irzip/izip encoded integers).
        let y_decoded = decode_raw(raw.y_raw, raw.y_cs, raw.y_id_range)?;
        let y_bytes = decode_irzip_column(&y_decoded)?;

        // ALTREAD is a per-spot ASCII template (may vary per tile).
        // Parse templates: each spot's template is stored as a fixed-length or
        // page-map-delineated string.
        let num_spots = read_lengths
            .len()
            .checked_div(reads_per_spot)
            .unwrap_or(read_lengths.len());

        // The skey index maps spot ranges to name templates. Each blob covers
        // a contiguous spot range corresponding to one tile. Use the ALTREAD
        // blob index to determine which template this blob uses.
        // For now, use blob_idx to index into the templates list. If the
        // blob count exceeds the template count, wrap around.
        let all_templates: &[Vec<u8>] = raw.name_templates;

        // X/Y values are already decoded as u32 by irzip/izip (stored as
        // little-endian 4-byte groups in the output Vec<u8>).
        let x_vals: Vec<u32> = x_bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&c| u32::from_le_bytes(c))
            .collect();

        let y_vals: Vec<u32> = y_bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&c| u32::from_le_bytes(c))
            .collect();

        // Pick the template per spot using the skey spot_start mapping.
        // A single blob can span multiple tile ranges, so we look up the
        // correct template for each spot_id via binary search.
        let has_templates = !all_templates.is_empty() && !raw.name_spot_starts.is_empty();

        if blob_idx == 0 && has_templates {
            tracing::debug!(
                "name reconstruction: {} templates, x_vals={}, y_vals={}",
                all_templates.len(),
                x_vals.len(),
                y_vals.len(),
            );
        }

        // Decode NAME_FMT (when present) for per-spot template overrides.
        // NAME_FMT stores variable-length strings per row: empty means
        // "use the skey range mapping," non-empty means "use this exact
        // template for this spot." Required to reproduce fasterq's
        // interleaved-tile assignments on Illumina HiSeq archives where
        // two tiles alternate at fine granularity along the spot axis
        // (DRR040793: tile 1101/1102 interleave starting at spot 7637).
        //
        // Rows are pulled straight from their extents: under repeat counts a
        // record stored once is emitted for each row it covers, and under a
        // random-access map each row indexes its own template out of a
        // deduplicated pool. Both shapes appear in real archives.
        let name_fmt_per_row: Option<FlatBytes> =
            if raw.has_name_fmt && !raw.name_fmt_raw.is_empty() {
                decode_raw(raw.name_fmt_raw, raw.name_fmt_cs, raw.name_fmt_id_range)
                    .ok()
                    .and_then(|nfd| {
                        let pm = nfd.page_map.as_ref()?;
                        let total_rows = pm.total_rows() as usize;
                        let bytes = decode_zip_encoding(&nfd).ok()?;
                        let extents = pm.row_extents().ok()?;
                        if extents.len() != total_rows {
                            return None;
                        }
                        let mut rows = FlatBytes::with_capacity(total_rows, bytes.len());
                        for extent in &extents {
                            let start = extent.offset as usize;
                            let end = start.checked_add(extent.len as usize)?;
                            if end > bytes.len() {
                                return None;
                            }
                            rows.push(&bytes[start..end]);
                        }
                        if blob_idx == 0 {
                            let nonempty = (0..rows.len())
                                .filter(|&i| rows.get(i).is_some_and(|r| !r.is_empty()))
                                .count();
                            tracing::debug!(
                                "NAME_FMT blob 0: {} rows ({:?}), {} non-empty overrides",
                                rows.len(),
                                std::mem::discriminant(&pm.mapping),
                                nonempty,
                            );
                        }
                        Some(rows)
                    })
            } else {
                None
            };

        if has_templates && !x_vals.is_empty() && !y_vals.is_empty() {
            // Average template length ~30 chars + ~20 chars of expanded
            // X/Y digits; pre-sizing avoids repeated buffer realloc.
            let mut names = FlatBytes::with_capacity(num_spots, num_spots * 50);
            let mut itoa_x = itoa::Buffer::new();
            let mut itoa_y = itoa::Buffer::new();
            let mut scratch: Vec<u8> = Vec::with_capacity(64);
            for spot_i in 0..num_spots {
                let spot_id = spots_before as i64 + spot_i as i64 + 1;
                // NAME_FMT override (when present and non-empty) wins
                // over the skey range mapping.
                let nf_override: Option<&[u8]> = name_fmt_per_row
                    .as_ref()
                    .and_then(|rows| rows.get(spot_i))
                    .filter(|r| !r.is_empty());
                let tmpl: &[u8] = if let Some(t) = nf_override {
                    t
                } else {
                    let tmpl_idx = match raw.name_spot_starts.binary_search(&spot_id) {
                        Ok(i) => i,
                        Err(i) => i.saturating_sub(1),
                    };
                    &all_templates[tmpl_idx.min(all_templates.len() - 1)]
                };
                let x = x_vals.get(spot_i).copied().unwrap_or(0);
                let y = y_vals.get(spot_i).copied().unwrap_or(0);

                // Substitute $X and $Y in the template.
                let x_str = itoa_x.format(x);
                let y_str = itoa_y.format(y);
                scratch.clear();
                let mut ti = 0;
                while ti < tmpl.len() {
                    if tmpl[ti] == b'$' && ti + 1 < tmpl.len() {
                        if tmpl[ti + 1] == b'X' {
                            scratch.extend_from_slice(x_str.as_bytes());
                            ti += 2;
                            continue;
                        } else if tmpl[ti + 1] == b'Y' {
                            scratch.extend_from_slice(y_str.as_bytes());
                            ti += 2;
                            continue;
                        }
                    }
                    scratch.push(tmpl[ti]);
                    ti += 1;
                }
                names.push(&scratch);
            }

            if blob_idx == 0 && !names.is_empty() {
                tracing::debug!(
                    "Illumina name reconstructed: first={:?}",
                    names.get(0).map(String::from_utf8_lossy),
                );
            }
            Some(names)
        } else {
            None
        }
    } else {
        spot_names
    };

    // ------------------------------------------------------------------
    // Native long-read names from the skey text index (PacBio/ONT
    // GenericFastq runs with no physical NAME column and no X/Y). The names
    // are global and row-ordered; slice out this blob's spot range.
    // ------------------------------------------------------------------
    let spot_names: Option<FlatBytes> = match (spot_names, skey_spot_names) {
        (None, Some(global)) => {
            let num_spots = read_lengths
                .len()
                .checked_div(reads_per_spot)
                .unwrap_or(read_lengths.len());
            let start = (spots_before as usize).min(global.len());
            let end = (start + num_spots).min(global.len());
            let slice = &global[start..end];
            let total: usize = slice.iter().map(|n| n.len()).sum();
            let mut names = FlatBytes::with_capacity(slice.len(), total);
            for n in slice {
                names.push(n);
            }
            Some(names)
        }
        (other, _) => other,
    };

    // ------------------------------------------------------------------
    // Decode READ_TYPE blob -> byte array of per-read INSDC xread_type
    // codes (bit 0 = biological flag, bits 1-2 = orientation). Interpret
    // via `read_is_biological`, never by comparing against 0.
    //
    // The blob stores only the *distinct* type rows plus a page map saying
    // how many consecutive spots share each; expand it so the buffer holds
    // one row per spot and can be indexed positionally below.
    // ------------------------------------------------------------------
    let read_type_data: Vec<u8> = if raw.has_read_type && !raw.read_type_raw.is_empty() {
        let rtdecoded = decode_raw(raw.read_type_raw, raw.read_type_cs, raw.read_type_id_range)?;
        let raw_bytes = decode_zip_encoding(&rtdecoded)?;
        let page_map = rtdecoded.page_map;
        let bytes = if !raw_bytes.is_empty() {
            raw_bytes
        } else {
            rtdecoded.data.into_owned()
        };
        read_type_rows_for_blob(
            &bytes,
            page_map.as_ref(),
            reads_per_spot.max(1),
            (raw.read_start_id - raw.read_type_start_id).max(0) as usize,
            raw.read_id_range as usize,
        )
    } else {
        Vec::new()
    };

    // READ_FILTER has the same shape as READ_TYPE (one u8 per read, run-length
    // encoded across spots), so it is expanded the same way. Only read when a
    // `--read-filter` or the SRA-lite quality synthesis needs it.
    let read_filter_data: Vec<u8> = if raw.has_read_filter && !raw.read_filter_raw.is_empty() {
        let rfdecoded = decode_raw(
            raw.read_filter_raw,
            raw.read_filter_cs,
            raw.read_filter_id_range,
        )?;
        let raw_bytes = decode_zip_encoding(&rfdecoded)?;
        let page_map = rfdecoded.page_map;
        let bytes = if !raw_bytes.is_empty() {
            raw_bytes
        } else {
            rfdecoded.data.into_owned()
        };
        read_type_rows_for_blob(
            &bytes,
            page_map.as_ref(),
            reads_per_spot.max(1),
            (raw.read_start_id - raw.read_filter_start_id).max(0) as usize,
            raw.read_id_range as usize,
        )
    } else {
        Vec::new()
    };

    if let Some(buf) = lite_qual_buf.as_mut()
        && !read_filter_data.is_empty()
    {
        apply_reject_quality(buf, &read_lengths, &read_filter_data);
    }

    if blob_idx == 0 {
        tracing::debug!(
            "READ_TYPE: {} values, has_read_type={}, first_10={:?}",
            read_type_data.len(),
            raw.has_read_type,
            &read_type_data[..read_type_data.len().min(10)],
        );
    }

    // ------------------------------------------------------------------
    // Iterate spots and produce FASTQ records directly (fused path).
    //
    // Instead of building intermediate SpotRecord structs, we slice
    // directly into the decoded column data and call format_read.
    // ------------------------------------------------------------------
    let rps = reads_per_spot.max(1);
    let spot_groups: Option<FlatBytes> =
        decode_spot_groups(raw, read_lengths.len().checked_div(rps).unwrap_or(0))?;
    // Per-slot output accumulators. At most 2-4 slots in realistic configs
    // (Split3 -> Read1/Read2/Unpaired, SplitSpot/Interleaved -> Single,
    // SplitFiles -> ReadN(0..rps)). Use a fixed-size LUT indexed by slot
    // discriminant for O(1) lookup; the previous Vec + iter().find() was
    // O(rps) per emit and showed up as a hotspot on millions-of-spots runs.
    // SLOT_LUT_SIZE = 4 fixed variants + up to 12 ReadN values (SRA's
    // reads-per-spot is bounded by metadata to ~4 in practice). The
    // overflow path preserves correctness for any larger rps.
    const SLOT_LUT_SIZE: usize = 16;
    let mut slot_lut: [Option<BlobSlotOutput>; SLOT_LUT_SIZE] = std::array::from_fn(|_| None);
    let mut slot_overflow: Vec<BlobSlotOutput> = Vec::new();

    // Pre-size each slot's output buffer. Starting from `Vec::new()` made the
    // thousands of `append_fastq_record` calls per blob re-grow the buffer by
    // repeated doubling — `RawVec::finish_grow` was ~10% of decode self-time in
    // a flamegraph of `run_fastq`. The decoded blob tells us the output size up
    // front: ~1 byte/base for FASTA, ~2 (seq+qual) for FASTQ, plus a defline
    // allowance per record. Split across the slots a given mode actually emits,
    // so the reserve matches usage rather than ballooning RSS (decode keeps
    // many blobs' buffers live at once — see QUEUED_BATCHES).
    const DEFLINE_OVERHEAD: usize = 40;
    let expected_slots = match config.split_mode {
        SplitMode::SplitSpot | SplitMode::Interleaved => 1,
        SplitMode::Split3 => 2,
        SplitMode::SplitFiles => rps,
    };
    let bytes_per_base = if config.fasta { 1 } else { 2 };
    let est_output = read_data.len() * bytes_per_base + read_lengths.len() * DEFLINE_OVERHEAD;
    let per_slot_reserve = est_output / expected_slots.max(1);
    let mut seq_offset: usize = 0;
    let mut qual_offset: usize = 0;
    // `read_type_rows_for_blob` already trimmed to this blob's rows, so this
    // walks it from the start, one row per spot.
    let mut rt_offset: usize = 0;
    let mut spot_idx_in_blob: usize = 0;
    let mut rl_cursor = 0usize;

    // Reusable buffer for itoa spot-name formatting.
    let mut itoa_buf = itoa::Buffer::new();

    // Per-spot segment list reused across spots — allocated once per blob
    // instead of once per spot. `rps` is typically 1 or 2. `mate_idx` is
    // the original 1-based read index in the spot (before technical /
    // zero-length / min-length filtering); fasterq-dump's `--split-spot`
    // uses it as the `/N` suffix in interleaved deflines so e.g. a run
    // whose read 1 is technical-only emits the biological read as `/2`,
    // not `/1`.
    struct ReadSeg {
        start: usize,
        len: usize,
        mate_idx: u32,
        biological: bool,
    }
    let mut segments: Vec<ReadSeg> = Vec::with_capacity(rps);
    let mut bio_bases_in_blob: u64 = 0;
    let mut spots_outside_window: u64 = 0;

    while rl_cursor + rps <= read_lengths.len() {
        let spot_read_lengths = &read_lengths[rl_cursor..rl_cursor + rps];
        let spot_total_bases: usize = spot_read_lengths.iter().map(|&l| l as usize).sum();

        let seq_end = seq_offset + spot_total_bases;
        if seq_end > read_data.len() {
            diag.truncated_spots.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(
                "blob {blob_idx}, spot {spot_idx_in_blob}: sequence overrun at offset \
                 {seq_offset} + {spot_total_bases} > {}; stopping blob",
                read_data.len(),
            );
            break;
        }

        // Spot window (`-N`/`-X`): step over spots outside it, advancing every
        // per-spot cursor exactly as a decoded spot would so the spots inside
        // the window read the same bytes as in a full conversion.
        if let Some((first, last)) = config.spot_range {
            let spot_number = spots_before + spot_idx_in_blob as u64 + 1;
            if spot_number < first || spot_number > last {
                seq_offset = seq_end;
                if !quality_is_empty {
                    qual_offset += spot_total_bases;
                }
                rt_offset += rps;
                rl_cursor += rps;
                spot_idx_in_blob += 1;
                spots_outside_window += 1;
                continue;
            }
        }

        // Borrow slices directly -- no .to_vec().
        let sequence = &read_data[seq_offset..seq_end];
        seq_offset = seq_end;

        let quality: &[u8] = if quality_is_empty {
            &lite_qual_buf.as_ref().unwrap()[seq_offset - spot_total_bases..seq_offset]
        } else {
            let qual_end = qual_offset + spot_total_bases;
            if qual_end > quality_all.len() {
                diag.quality_overruns.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    "blob {blob_idx}, spot {spot_idx_in_blob}: quality overrun at offset \
                     {qual_offset} + {spot_total_bases} > {}; using fallback quality",
                    quality_all.len(),
                );
                // Advance qual_offset so subsequent spots don't re-read stale data.
                qual_offset = qual_end;
                // Lazily allocate fallback buffer on first overrun (rare path).
                if lite_qual_buf.is_none() {
                    lite_qual_buf = Some(vec![lite_qual_char; read_data.len()]);
                }
                &lite_qual_buf.as_ref().unwrap()[seq_offset - spot_total_bases..seq_offset]
            } else {
                let q = &quality_all[qual_offset..qual_end];
                qual_offset = qual_end;
                q
            }
        };

        // Invariant: quality must be exactly as long as sequence. The
        // slicing above satisfies this by construction today, so the branch
        // costs a length compare and never taken — but it is the last gate
        // before bytes reach the writer, and a `debug_assert!` here would be
        // compiled out of exactly the builds users run.
        if quality.len() != sequence.len() {
            diag.quality_length_mismatches
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                "blob {blob_idx}, spot {spot_idx_in_blob}: quality length {} != \
                 sequence length {}",
                quality.len(),
                sequence.len(),
            );
        }

        // Spot number: always numeric 1-based index.
        let spot_number_str = itoa_buf.format(spots_before as usize + spot_idx_in_blob + 1);
        let spot_number = spot_number_str.as_bytes();

        // Original read name from the NAME column (if present).
        let original_name: Option<&[u8]> = spot_names
            .as_ref()
            .and_then(|names| names.get(spot_idx_in_blob));

        // Default-defline description, matching fasterq-dump's `dflt_seq_defline`:
        // when the table exposes spot names the `$sn` field is emitted — the
        // reconstructed name when available, otherwise the spot number as
        // fasterq-dump's synthesized fallback (`DSD_FASTQ_SYN_NAME`); when the
        // table has no NAME column (PacBio/ONT CONSENSUS reads) the field is
        // omitted entirely (`DSD_FASTQ_NO_NAME`) rather than substituting the
        // spot id. `has_name_column` is the table-level flag (true for SEQUENCE,
        // false for CONSENSUS); note a physical NAME column may be absent even
        // when names exist (Illumina names are reconstructed from ALTREAD+X+Y).
        let description: Option<&[u8]> = if has_name_column {
            Some(original_name.unwrap_or(spot_number))
        } else {
            None
        };

        // Read types for this spot: borrow from decoded data or default to biological.
        let spot_read_types: &[u8] = if rt_offset + rps <= read_type_data.len() {
            let rt = &read_type_data[rt_offset..rt_offset + rps];
            rt_offset += rps;
            rt
        } else if let Some(meta_rt) = raw.fallback_read_types.filter(|rt| rt.len() == rps) {
            rt_offset += rps;
            meta_rt
        } else {
            rt_offset += rps;
            &[] // empty = all biological (checked below)
        };

        let spot_read_filters: &[u8] = read_filter_data
            .get(spot_idx_in_blob * rps..(spot_idx_in_blob + 1) * rps)
            .unwrap_or(&[]);
        let spot_group: &[u8] = spot_groups
            .as_ref()
            .and_then(|g| g.get(spot_idx_in_blob))
            .unwrap_or(&[]);

        // ------------------------------------------------------------------
        // Inline format_spot logic: split reads, filter, route, format.
        // ------------------------------------------------------------------
        segments.clear();
        let mut read_offset: usize = 0;
        for (i, &rlen) in spot_read_lengths.iter().enumerate() {
            let rlen_usize = rlen as usize;
            let end = read_offset + rlen_usize;
            if end > spot_total_bases {
                break;
            }

            // Filter: skip zero-length reads — fasterq-dump drops these,
            // so mirroring keeps split-3 routing consistent (e.g., SINGLE
            // runs with a 0-length placeholder segment would otherwise
            // route into `_1.fastq`/`_2.fastq` instead of `.fastq`).
            // The slot is still consumed: `mate_idx` below preserves it.
            if rlen_usize == 0 {
                read_offset = end;
                continue;
            }

            let biological = crate::fastq::read_is_biological(spot_read_types, i);
            if biological {
                // Tallied before the technical and min-length filters so the
                // total is a property of the archive, not of the user's flags.
                // Accumulated locally and published once per blob — an atomic
                // per read would be contended across every rayon worker.
                bio_bases_in_blob += rlen_usize as u64;
            }

            // Filter: skip technical reads if configured.
            if config.skip_technical && !biological {
                read_offset = end;
                continue;
            }

            // Filter: keep only reads with the requested READ_FILTER value
            // (`--read-filter`); a run without the column counts as `pass`.
            if let Some(want) = config.read_filter
                && spot_read_filters.get(i).copied().unwrap_or(0) != want.code()
            {
                read_offset = end;
                continue;
            }

            // Filter: skip reads shorter than the minimum length.
            if let Some(min_len) = config.min_read_len
                && rlen < min_len
            {
                read_offset = end;
                continue;
            }

            segments.push(ReadSeg {
                start: read_offset,
                len: rlen_usize,
                mate_idx: (i + 1) as u32,
                biological,
            });
            read_offset = end;
        }

        if !segments.is_empty() {
            // Append a segment's formatted record to the slot's accumulated
            // buffer, inserting a new slot on first use. Record rendering
            // (FASTA/FASTQ, custom deflines, the `/MATE` suffix) is the
            // shared `append_segment_record`, the same one the cSRA path
            // uses, so the two cannot drift.
            let style = crate::fastq::RecordStyle {
                fasta: config.fasta,
                seq_defline: config.seq_defline.as_ref(),
                qual_defline: config.qual_defline.as_ref(),
            };
            let mut emit = |slot: OutputSlot, seg: &ReadSeg| {
                let lut_idx = slot_lut_index(slot);
                let buf = if let Some(i) = lut_idx {
                    slot_lut[i].get_or_insert_with(|| BlobSlotOutput {
                        slot,
                        bytes: Vec::with_capacity(per_slot_reserve),
                        records: 0,
                    })
                } else {
                    // Overflow path for ReadN(n) where n exceeds the
                    // LUT capacity — virtually impossible in practice
                    // (SRA's max reads-per-spot is bounded by metadata),
                    // but kept correct for forward compatibility.
                    match slot_overflow.iter().position(|s| s.slot == slot) {
                        Some(i) => &mut slot_overflow[i],
                        None => {
                            slot_overflow.push(BlobSlotOutput {
                                slot,
                                bytes: Vec::with_capacity(per_slot_reserve),
                                records: 0,
                            });
                            slot_overflow.last_mut().unwrap()
                        }
                    }
                };
                let range = seg.start..seg.start + seg.len;
                crate::fastq::append_segment_record(
                    &mut buf.bytes,
                    style,
                    config.split_mode,
                    &crate::fastq::SegmentRecord {
                        run_name,
                        spot_number,
                        mate_idx: seg.mate_idx,
                        original_name,
                        description,
                        // Only cSRA archives (bam-load) carry a linkage group.
                        linkage_group: &[],
                        spot_group,
                        sequence: &sequence[range.clone()],
                        // FASTA output never reads quality; don't index it.
                        quality: if config.fasta { &[] } else { &quality[range] },
                    },
                    Some(diag),
                );
                buf.records += 1;
            };

            // `slot_for_segment` sends every segment to the single stream in
            // split-spot/interleaved mode, so one routing loop covers all modes.
            let bio_reads = segments.iter().filter(|s| s.biological).count();
            for (emit_idx, seg) in segments.iter().enumerate() {
                let slot = crate::fastq::slot_for_segment(
                    config.split_mode,
                    seg.mate_idx,
                    emit_idx,
                    bio_reads,
                    spot_read_lengths.len(),
                );
                emit(slot, seg);
            }
        }

        rl_cursor += rps;
        spot_idx_in_blob += 1;
    }

    // Invariant: the spots consumed exactly the bases this blob decoded.
    //
    // The loop above catches per-spot *overrun* — READ_LEN claiming more bases
    // than remain — but nothing notices the other direction, where the spot
    // boundaries stop short and the tail of `read_data` is silently dropped.
    // Either way the two streams disagree about where spots begin, so every
    // record after the first divergence carries bases from the wrong offsets.
    // This is the sequence-side analogue of the quality check above (#115,
    // #117).
    if seq_offset != read_data.len() {
        diag.sequence_blob_length_mismatch
            .fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            "blob {blob_idx}: READ_LEN accounts for {seq_offset} of {} decoded bases \
             after {spot_idx_in_blob} spots — the spot boundaries do not match the \
             sequence stream",
            read_data.len(),
        );
    }

    if bio_bases_in_blob != 0 {
        diag.bio_bases_seen
            .fetch_add(bio_bases_in_blob, Ordering::Relaxed);
    }

    // Collect populated LUT entries in slot-index order, then overflow.
    let mut records: Vec<BlobSlotOutput> = Vec::with_capacity(4);
    for entry in slot_lut.into_iter().flatten() {
        records.push(entry);
    }
    records.extend(slot_overflow);

    Ok((records, spot_idx_in_blob as u64 - spots_outside_window))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vdb::blob::PageMap;

    // -----------------------------------------------------------------------
    // expand_read_type_rows — run-length-encoded READ_TYPE blobs
    //
    // READ_TYPE blobs store only the distinct type rows. Indexing the
    // unexpanded buffer per spot reads the wrong row for every spot after
    // the first, which cost SRR18959644 exactly one read: the spot whose
    // `[biological, technical]` row was read as its neighbour's
    // `[technical, biological]`, leaving nothing to emit.
    // -----------------------------------------------------------------------

    fn page_map(lengths: Vec<u32>, leng_runs: Vec<u32>, repeats: Vec<u32>) -> PageMap {
        let data_recs = repeats.len() as u64;
        let mapping = if repeats.is_empty() {
            crate::vdb::blob::RowMapping::Identity
        } else {
            crate::vdb::blob::RowMapping::RepeatCounts(repeats)
        };
        PageMap {
            data_recs,
            lengths,
            leng_runs,
            mapping,
        }
    }

    #[test]
    fn read_type_constant_row_expands_to_every_spot() {
        // One record covering 4 spots of 2 reads each.
        let pm = page_map(vec![2], vec![4], vec![4]);
        let out = read_type_rows_for_blob(&[1, 0], Some(&pm), 2, 0, 4);
        assert_eq!(out, vec![1, 0, 1, 0, 1, 0, 1, 0]);
    }

    #[test]
    fn read_type_blob_spanning_a_change_expands_both_rows() {
        // The SRR18959644 shape: [biological, technical] for the first two
        // spots, then [technical, biological] for the next three.
        let pm = page_map(vec![2], vec![5], vec![2, 3]);
        let out = read_type_rows_for_blob(&[1, 0, 0, 1], Some(&pm), 2, 0, 5);
        assert_eq!(out, vec![1, 0, 1, 0, 0, 1, 0, 1, 0, 1]);

        // Spot 1 must keep its own row rather than borrowing spot 2's — that
        // borrow is what cost SRR18959644 a read.
        assert!(crate::fastq::read_is_biological(&out[2..4], 0));
        assert!(!crate::fastq::read_is_biological(&out[4..6], 0));
    }

    #[test]
    fn read_type_window_starts_at_the_requested_row() {
        // A READ blob starting mid-record only materializes its own rows,
        // so a long constant run costs nothing to skip past.
        let pm = page_map(vec![2], vec![5], vec![2, 3]);
        let out = read_type_rows_for_blob(&[1, 0, 0, 1], Some(&pm), 2, 1, 3);
        assert_eq!(out, vec![1, 0, 0, 1, 0, 1]);

        let tail = read_type_rows_for_blob(&[1, 0, 0, 1], Some(&pm), 2, 4, 4);
        assert_eq!(tail, vec![0, 1], "window clamps at the last row");
    }

    #[test]
    fn read_type_without_page_map_is_sliced_not_expanded() {
        let data = [1, 0, 0, 1];
        assert_eq!(read_type_rows_for_blob(&data, None, 2, 0, 2), data.to_vec());
        assert_eq!(read_type_rows_for_blob(&data, None, 2, 1, 1), vec![0, 1]);

        // An identity page map already holds one row per spot.
        let pm = page_map(vec![2], vec![2], vec![]);
        assert_eq!(
            read_type_rows_for_blob(&data, Some(&pm), 2, 0, 2),
            data.to_vec()
        );
    }

    #[test]
    fn read_type_single_row_without_runs_is_treated_as_constant() {
        // No page map to describe the repeat, but one row against many spots
        // can only mean a column that never varies.
        assert_eq!(
            read_type_rows_for_blob(&[1, 0], None, 2, 0, 3),
            vec![1, 0, 1, 0, 1, 0]
        );
    }

    #[test]
    fn read_type_falls_back_when_row_length_exceeds_data() {
        // Truncated payload: yield nothing rather than panicking on
        // chunks_exact or fabricating rows. An empty result reads as "no
        // READ_TYPE", which treats every read as biological.
        let pm = page_map(vec![4], vec![2], vec![2]);
        assert!(read_type_rows_for_blob(&[1, 0], Some(&pm), 4, 0, 2).is_empty());
    }

    // -----------------------------------------------------------------------
    // encode_raw_quality_for_fastq — PHRED+33 invariant
    //
    // The contract: raw numeric Phred bytes always get +33 applied. An
    // earlier heuristic mis-detected already-encoded inputs and silently
    // skipped the offset, producing systematic off-by-33 quality divergence
    // on DRR040728-style archives whose raw distribution happened to fall
    // within [33, 126]. These tests pin that boundary.
    // -----------------------------------------------------------------------

    #[test]
    fn encode_raw_quality_empty_input_is_empty() {
        let (out, is_empty) = encode_raw_quality_for_fastq(Vec::new());
        assert!(out.is_empty());
        assert!(is_empty);
    }

    #[test]
    fn encode_raw_quality_all_zero_reports_empty() {
        // All-zero is the sentinel for "quality column absent or
        // placeholder" — the caller must synthesize a fallback rather
        // than emitting a run of '!'.
        let (out, is_empty) = encode_raw_quality_for_fastq(vec![0; 8]);
        assert!(out.is_empty());
        assert!(is_empty);
    }

    #[test]
    fn encode_raw_quality_q0_maps_to_bang_when_mixed() {
        // Q0 mixed with other scores must pass through as '!' — srf-load
        // archives (e.g. DRR000918) legitimately store Q0.
        let raw = [0u8, 30, 0, 40, 0];
        let (out, is_empty) = encode_raw_quality_for_fastq(raw.to_vec());
        assert!(!is_empty);
        assert_eq!(out, vec![b'!', b'?', b'!', b'I', b'!']);
    }

    #[test]
    fn encode_raw_quality_known_phred_values() {
        let raw = [0u8, 10, 20, 30, 40, 50, 60];
        let (out, is_empty) = encode_raw_quality_for_fastq(raw.to_vec());
        assert!(!is_empty);
        assert_eq!(out, raw.iter().map(|&b| b + 33).collect::<Vec<_>>());
    }

    #[test]
    fn encode_raw_quality_does_not_double_offset_ascii_like_input() {
        // Bytes in [33, 126] are NOT treated as already-encoded. This
        // regression test pins the boundary: any non-zero numeric input
        // must have +33 applied.
        let raw = *b"?I"; // 63, 73 — plausibly ASCII, must still +33
        let (out, is_empty) = encode_raw_quality_for_fastq(raw.to_vec());
        assert!(!is_empty);
        assert_eq!(out, vec![63 + 33, 73 + 33]);
    }

    #[test]
    fn encode_raw_quality_saturates_on_overflow() {
        let raw = [250u8];
        let (out, is_empty) = encode_raw_quality_for_fastq(raw.to_vec());
        assert!(!is_empty);
        assert_eq!(out, vec![255u8]); // saturating_add caps at u8::MAX
    }
}
