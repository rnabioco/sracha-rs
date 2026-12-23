//! High-level cSRA cursor — the user-facing API for reference-compressed
//! aligned SRA archives.
//!
//! Combines [`AlignmentCursor`] (PRIMARY_ALIGNMENT), [`ReferenceCursor`]
//! (REFERENCE), and a SEQUENCE-side column set (CMP_READ,
//! PRIMARY_ALIGNMENT_ID, READ_LEN, READ_TYPE, QUALITY) into one object
//! that can decode a spot's full bases + quality with a single call.
//! This is the building block Phase 3 wires into the FASTQ pipeline.

use std::io::{Read, Seek};
use std::path::Path;
use std::sync::Arc;

use crate::alignment::{AlignmentCursor, AlignmentRowScratch};
use crate::cache::{CachedColumn, ColLabel, ColumnKind};
use crate::error::{Error, Result};
use crate::inspect;
use crate::kar::KarArchive;
use crate::kdb::ColumnReader;
use crate::reference::ReferenceCursor;
use crate::reference::ReferenceLayout;
use crate::refseq::RefSeqStore;
use crate::restore::{
    SRA_READ_TYPE_FORWARD, SRA_READ_TYPE_REVERSE, align_restore_read, align_restore_read_into,
    align_restore_ungapped_into, reverse_complement_4na, seq_restore_read_into,
};

/// Given a `.sra` path, return the canonical `.sra.vdbcache` sibling path
/// (NCBI's default layout — `sracha fetch` saves the vdbcache with that
/// suffix when the SDL response lists one). The file may or may not
/// exist; callers are expected to gate on `.exists()`.
pub fn vdbcache_sidecar_path(sra_path: &Path) -> std::path::PathBuf {
    let mut p = sra_path.as_os_str().to_owned();
    p.push(".vdbcache");
    std::path::PathBuf::from(p)
}

/// Does the KAR TOC contain `tbl/{table}` as a directory entry (either at
/// the archive root or nested under a single accession prefix)?
pub(crate) fn archive_has_table<R: Read + Seek>(archive: &KarArchive<R>, table: &str) -> bool {
    let suffix = format!("/tbl/{table}");
    let exact = format!("tbl/{table}");
    archive
        .entries()
        .keys()
        .any(|k| k == &exact || k.ends_with(&suffix))
}

/// Does the KAR TOC contain `tbl/SEQUENCE/col/{col}` (at the archive root
/// or nested under a single accession prefix)? Cheap TOC scan — no column
/// open — so callers can branch on archive shape before doing any work.
fn archive_has_seq_col<R: Read + Seek>(archive: &KarArchive<R>, col: &str) -> bool {
    let exact = format!("tbl/SEQUENCE/col/{col}");
    let nested = format!("/tbl/SEQUENCE/col/{col}");
    archive.entries().keys().any(|k| {
        k == &exact
            || k.ends_with(&nested)
            || k.starts_with(&format!("{exact}/"))
            || k.contains(&format!("{nested}/"))
    })
}

/// True when the archive has a `REFERENCE/col/CMP_READ` column — i.e.
/// reference bases are embedded in the archive rather than fetched from
/// an external refseq service. The detector is a cheap TOC scan so the
/// caller can surface an actionable error without attempting to open
/// the column.
fn archive_has_reference_cmp_read<R: Read + Seek>(archive: &KarArchive<R>) -> bool {
    let exact = "tbl/REFERENCE/col/CMP_READ";
    let nested = "/tbl/REFERENCE/col/CMP_READ";
    archive.entries().keys().any(|k| {
        k == exact
            || k.ends_with(nested)
            || k.starts_with(&format!("{exact}/"))
            || k.contains(&format!("{nested}/"))
    })
}

/// Inspect the KAR archive at `sra_path` (and optional `.vdbcache`
/// sidecar) and return true if the pair looks like a reference-
/// compressed cSRA decodable by `CsraCursor`. The SEQUENCE half always
/// lives in the main archive (it is never sidecar'd) and must carry
/// either `CMP_READ` (partially-aligned runs keep their unaligned
/// residue there) or, for fully-aligned runs, `PRIMARY_ALIGNMENT_ID`
/// with no physical `READ` at all. `PRIMARY_ALIGNMENT` and `REFERENCE`
/// may live in either archive — older monolithic cSRA (VDB-3418) keeps
/// them in main, some NCBI uploads split them into `.sra.vdbcache`.
///
/// Pure TOC scan — no column reads — so safe to call up-front from
/// `pipeline::run_fastq`.
pub fn looks_like_decodable_csra(sra_path: &Path, vdbcache_path: Option<&Path>) -> Result<bool> {
    let main = open_kar(sra_path)?;
    let cache = match vdbcache_path {
        Some(p) if p.exists() => Some(open_kar(p)?),
        _ => None,
    };

    let has_seq_cmp_read = archive_has_seq_col(&main, "CMP_READ");
    // Fully-aligned runs (e.g. ERR10213669) store no unaligned residue
    // whatsoever: bam-load emits neither CMP_READ nor a physical READ, and
    // every base is reconstructed from PRIMARY_ALIGNMENT. Requiring
    // CMP_READ would skip them; requiring the absence of READ keeps plain
    // (unaligned) SRA out.
    let fully_aligned = !has_seq_cmp_read
        && archive_has_seq_col(&main, "PRIMARY_ALIGNMENT_ID")
        && !archive_has_seq_col(&main, "READ");
    let has_primary = archive_has_table(&main, "PRIMARY_ALIGNMENT")
        || cache
            .as_ref()
            .map(|c| archive_has_table(c, "PRIMARY_ALIGNMENT"))
            .unwrap_or(false);
    let has_reference = archive_has_table(&main, "REFERENCE")
        || cache
            .as_ref()
            .map(|c| archive_has_table(c, "REFERENCE"))
            .unwrap_or(false);

    Ok((has_seq_cmp_read || fully_aligned) && has_primary && has_reference)
}

fn open_kar(path: &Path) -> Result<KarArchive<std::io::BufReader<std::fs::File>>> {
    let file = std::fs::File::open(path)?;
    KarArchive::open(std::io::BufReader::new(file))
}

/// Build the user-facing error for archives whose REFERENCE table has
/// no embedded `CMP_READ` — i.e. reference bases are fetched from an
/// external NCBI refseq service (common on modern SRR-prefix cSRA).
/// sracha doesn't yet implement the external fetcher; returning an
/// actionable message beats the opaque "idx1 not found" that bubbles
/// up from `ColumnReader::open`.
fn external_refseq_error() -> Error {
    Error::CsraUnsupported(
        "cSRA: REFERENCE table has no embedded CMP_READ column — reference \
         bases are stored externally (fetched from NCBI refseq by SEQ_ID), \
         which sracha does not yet reconstruct."
            .into(),
    )
}

/// Per-spot read lengths: a physical `READ_LEN` column, or — when every spot
/// has the same layout — the single value bam-load stores as static metadata
/// (`col/READ_LEN/row`) in place of a column.
enum ReadLens {
    Column(CachedColumn),
    Fixed(Vec<u32>),
}

impl ReadLens {
    fn row_into(&self, row_id: i64, out: &mut Vec<u32>) -> Result<()> {
        match self {
            Self::Column(c) => c.read_u32_row_into(row_id, out),
            Self::Fixed(lens) => {
                out.clear();
                out.extend_from_slice(lens);
                Ok(())
            }
        }
    }

    #[cfg(test)]
    fn row(&self, row_id: i64) -> Result<Vec<u32>> {
        let mut out = Vec::new();
        self.row_into(row_id, &mut out)?;
        Ok(out)
    }
}

/// Decode the little-endian `u32` array of a static `READ_LEN` value.
fn parse_fixed_read_lens(bytes: &[u8]) -> Option<Vec<u32>> {
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    Some(
        bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| u32::from_le_bytes(*c))
            .collect(),
    )
}

/// Build the user-facing error for archives that have neither a physical
/// `SEQUENCE.READ_LEN` column nor a usable static `READ_LEN` value.
fn missing_readlen_error() -> Error {
    Error::CsraUnsupported(
        "cSRA: SEQUENCE.READ_LEN is neither a physical column nor a static \
         metadata value, so the spot layout cannot be determined."
            .into(),
    )
}

/// Does `col_base/{col_name}` exist as a directory under the SEQUENCE
/// table? Used to check for physical columns without opening them.
fn archive_has_seq_column<R: Read + Seek>(
    archive: &KarArchive<R>,
    col_base: &str,
    col_name: &str,
) -> bool {
    let exact = format!("{col_base}/{col_name}");
    let prefix = format!("{exact}/");
    archive
        .entries()
        .keys()
        .any(|k| k == &exact || k.starts_with(&prefix))
}

/// Per-accession state shared by every cSRA decode worker.
///
/// Each decode worker constructs its own [`CsraCursor`] (cursors hold
/// per-worker blob caches), so anything whose cost scales with the archive rather than
/// the chunk belongs here, built once and shared by `Arc`.
#[derive(Default, Clone)]
pub struct CsraShared {
    /// Locally-materialised external reference objects, keyed by SEQ_ID.
    pub refseqs: Option<Arc<RefSeqStore>>,
    /// The REFERENCE table's chunk layout.
    pub reference: Option<Arc<ReferenceLayout>>,
    /// Open the `LINKAGE_GROUP` / `CMP_LINKAGE_GROUP` columns so
    /// [`CsraCursor::linkage_group`] can serve them. Off by default: runs
    /// that never ask for the barcode read neither column.
    pub linkage_group: bool,
    /// Open `RD_FILTER` so spots carry per-read `READ_FILTER` values. Off by
    /// default: only `--read-filter` needs them.
    pub read_filter: bool,
    /// Skip opening and decompressing `SEQUENCE.QUALITY` (e.g. for `--fasta`
    /// output, where quality bytes are never emitted).
    pub skip_quality: bool,
}

pub struct CsraCursor {
    // SEQUENCE-side columns. `cmp_read` is absent on fully-aligned runs,
    // where no spot has unaligned residue to splice in.
    cmp_read: Option<CachedColumn>,
    /// Ambiguity mask over `cmp_read`, when the archive stores one. 2na
    /// cannot represent N, so without this the unaligned half of a read
    /// decodes its Ns as a confident `A`.
    cmp_altread: Option<CachedColumn>,
    primary_alignment_id: CachedColumn,
    read_len: ReadLens,
    read_type: CachedColumn,
    /// Per-read `READ_FILTER`. Only opened when requested via
    /// [`CsraShared::read_filter`], and absent on some archives.
    read_filter: Option<CachedColumn>,
    quality: Option<CachedColumn>,
    /// `CMP_LINKAGE_GROUP`: the linkage group of spots with no alignment
    /// (their `PRIMARY_ALIGNMENT.LINKAGE_GROUP` row does not exist). Only
    /// opened when requested via [`CsraShared::linkage_group`].
    cmp_linkage_group: Option<CachedColumn>,
    /// Linkage groups were requested via [`CsraShared::linkage_group`];
    /// batch decode then fills [`SpotBatch::linkage`].
    want_linkage_group: bool,

    alignment: AlignmentCursor,
    reference: ReferenceCursor,

    row_count: u64,
    first_row: i64,
}

/// Summary stats for [`CsraCursor::write_fastq`].
#[derive(Debug, Clone, Copy)]
pub struct FastqStats {
    pub spots: u64,
}

/// Per-spot decoded values.
#[derive(Debug, Clone)]
pub struct SpotRead {
    /// Reconstructed bases in 4na-bin (A=1, C=2, G=4, T=8, N=15). Length
    /// equals `read_lens.iter().sum::<u32>()`.
    pub bases: Vec<u8>,
    /// Phred quality bytes, one per base. Same length as `bases`.
    pub quality: Vec<u8>,
    /// Per-read length (same as SEQUENCE.READ_LEN for this spot).
    pub read_lens: Vec<u32>,
    /// Per-read type bitfield (SEQUENCE.READ_TYPE).
    pub read_types: Vec<u8>,
}

/// Reusable per-worker buffers for [`CsraCursor::read_spot_into`], so the
/// hot loop allocates nothing per spot once the buffers have grown.
#[derive(Debug, Default)]
pub struct SpotScratch {
    /// Reconstructed bases in 4na-bin; same meaning as [`SpotRead::bases`].
    pub bases: Vec<u8>,
    /// Raw Phred bytes, one per base.
    pub quality: Vec<u8>,
    /// Per-read lengths.
    pub read_lens: Vec<u32>,
    /// Per-read INSDC `xread_type` bytes.
    pub read_types: Vec<u8>,
    /// Per-read `READ_FILTER` values; empty (all `pass`) unless requested.
    pub read_filter: Vec<u8>,
    align_ids: Vec<i64>,
    cmp_read: Vec<u8>,
    altmask: Vec<u8>,
}

/// Per-spot offsets into a [`SpotBatch`]'s flat buffers.
#[derive(Debug, Clone, Copy)]
pub struct BatchSpotMeta {
    pub row_id: i64,
    pub base_start: usize,
    pub base_len: usize,
    pub qual_start: usize,
    pub qual_len: usize,
    pub read_start: usize,
    pub read_count: usize,
    /// Range of this spot's linkage group in [`SpotBatch::linkage`] (empty
    /// unless the cursor was opened with [`CsraShared::linkage_group`]).
    pub lg_start: usize,
    pub lg_len: usize,
}

/// Best linkage-group candidate seen so far for one spot while pass 2 walks
/// aligned reads in `align_id` order: the non-empty value from the earliest
/// read (lowest `read_idx`) wins, as in [`CsraCursor::linkage_group`].
#[derive(Debug, Clone, Copy)]
struct LgCandidate {
    read_idx: u32,
    start: usize,
    len: usize,
}

/// One deferred aligned read within a [`SpotBatch`], sorted by `align_id`
/// before lookup so `PRIMARY_ALIGNMENT` and `REFERENCE`/`RefSeq` blobs are
/// scanned monotonically rather than randomly thrashed.
#[derive(Debug, Clone, Copy)]
struct AlignedReadTask {
    align_id: i64,
    dst_off: usize,
    len: u32,
    reverse: bool,
    spot_idx: u32,
    read_idx: u32,
}

/// Reusable per-worker batch buffers for [`CsraCursor::read_spots_batch_into`].
#[derive(Debug, Default)]
pub struct SpotBatch {
    pub spots: Vec<BatchSpotMeta>,
    /// Reconstructed 4na-bin bases concatenated across all spots in the batch.
    pub bases: Vec<u8>,
    /// Raw Phred quality bytes concatenated across all spots (empty when
    /// `CsraShared::skip_quality` is set).
    pub quality: Vec<u8>,
    /// Per-read lengths concatenated across all spots.
    pub read_lens: Vec<u32>,
    /// Per-read INSDC `xread_type` bytes concatenated across all spots.
    pub read_types: Vec<u8>,
    /// Per-read `READ_FILTER` values, laid out like `read_types`; empty
    /// unless `CsraShared::read_filter` is set and the column exists.
    pub read_filter: Vec<u8>,
    /// Per-spot linkage groups concatenated across the batch, addressed by
    /// [`BatchSpotMeta::lg_start`] / `lg_len`. Empty unless requested.
    pub linkage: Vec<u8>,
    // Internal scratch reused across batches.
    lg_cands: Vec<u8>,
    lg_best: Vec<Option<LgCandidate>>,
    lg_scratch: Vec<u8>,
    tasks: Vec<AlignedReadTask>,
    align_ids: Vec<i64>,
    spot_read_lens: Vec<u32>,
    spot_read_types: Vec<u8>,
    spot_read_filter: Vec<u8>,
    spot_cmp_read: Vec<u8>,
    spot_altmask: Vec<u8>,
    spot_quality: Vec<u8>,
    pa_scratch: AlignmentRowScratch,
    ref_scratch: Vec<u8>,
}

impl CsraCursor {
    pub fn open<R: Read + Seek>(archive: &mut KarArchive<R>, sra_path: &Path) -> Result<Self> {
        Self::open_any::<R>(archive, sra_path, None)
    }

    /// vdbcache-aware open: SEQUENCE columns come from `main`, but
    /// `PRIMARY_ALIGNMENT` / `REFERENCE` are routed to whichever archive
    /// carries them (modern NCBI cSRA keeps them in the `.sra.vdbcache`
    /// sidecar). Pass `None` for monolithic archives like VDB-3418 — the
    /// legacy behaviour.
    pub fn open_any<R: Read + Seek>(
        main: &mut KarArchive<R>,
        main_path: &Path,
        vdbcache: Option<(&mut KarArchive<R>, &Path)>,
    ) -> Result<Self> {
        Self::open_with_shared(main, main_path, vdbcache, None)
    }

    /// As [`open_any`](Self::open_any), plus the per-accession state in
    /// [`CsraShared`] — external reference objects for archives that leave
    /// their bases in NCBI refseq objects, and the REFERENCE chunk layout.
    /// Pass `None` for a one-shot open; decode paths should build a
    /// `CsraShared` once and hand the same one to every worker.
    pub fn open_with_shared<R: Read + Seek>(
        main: &mut KarArchive<R>,
        main_path: &Path,
        vdbcache: Option<(&mut KarArchive<R>, &Path)>,
        shared: Option<&CsraShared>,
    ) -> Result<Self> {
        let refseqs = shared.and_then(|s| s.refseqs.as_ref());
        let layout = shared.and_then(|s| s.reference.as_ref());
        let want_lg = shared.is_some_and(|s| s.linkage_group);
        let skip_quality = shared.is_some_and(|s| s.skip_quality);
        // SEQUENCE-side columns always live in the main archive — the
        // vdbcache only carries the alignment + reference halves.
        let col_base = inspect::column_base_path_public(main, Some("SEQUENCE"))?;
        let open_col = |archive: &mut KarArchive<R>, name: &str| -> Result<ColumnReader> {
            ColumnReader::open(archive, &format!("{col_base}/{name}"), main_path)
                .map_err(|e| Error::Format(format!("SEQUENCE/{name}: {e}")))
        };
        // Pre-flight: surface actionable errors for known-unsupported
        // shapes before we start opening columns. These checks are cheap
        // TOC scans so the error fires with useful guidance rather than
        // an opaque "idx1 not found" deep in the decoder.
        let fixed_read_lens = if archive_has_seq_column(main, &col_base, "READ_LEN") {
            None
        } else {
            let lens = crate::cursor::archive_static_column(main, "SEQUENCE", "READ_LEN")
                .and_then(|b| parse_fixed_read_lens(&b))
                .ok_or_else(missing_readlen_error)?;
            Some(lens)
        };
        // Reference bases must come from somewhere: embedded CMP_READ in
        // either archive, or external refseq objects the caller fetched.
        let have_refseqs = refseqs.is_some_and(|s| !s.is_empty());
        let main_has_ref_cmp_read = archive_has_reference_cmp_read(main);
        let cache_has_ref_cmp_read =
            matches!(&vdbcache, Some((c, _)) if archive_has_reference_cmp_read(c));
        if !main_has_ref_cmp_read && !cache_has_ref_cmp_read && !have_refseqs {
            return Err(external_refseq_error());
        }

        // Absent on fully-aligned runs — `read_spot` then splices from an
        // empty unaligned buffer, which `seq_restore_read` handles as long
        // as every read really is aligned (it errors loudly otherwise).
        let cmp_read = if archive_has_seq_column(main, &col_base, "CMP_READ") {
            Some(open_col(main, "CMP_READ")?)
        } else {
            None
        };
        // `NCBI:align:tbl:cmp_base_space` pairs CMP_READ with CMP_ALTREAD
        // and bit_ors them; archives without ambiguity codes omit it.
        let cmp_altread = if archive_has_seq_column(main, &col_base, "CMP_ALTREAD") {
            Some(open_col(main, "CMP_ALTREAD")?)
        } else {
            None
        };
        let cmp_linkage_group =
            if want_lg && archive_has_seq_column(main, &col_base, "CMP_LINKAGE_GROUP") {
                Some(open_col(main, "CMP_LINKAGE_GROUP")?)
            } else {
                None
            };
        let primary_alignment_id = open_col(main, "PRIMARY_ALIGNMENT_ID")?;
        let read_len = match fixed_read_lens {
            Some(lens) => ReadLens::Fixed(lens),
            None => ReadLens::Column(
                CachedColumn::new(
                    open_col(main, "READ_LEN")?,
                    ColumnKind::Irzip { elem_bits: 32 },
                )
                .labelled(ColLabel::SeqReadLen),
            ),
        };
        let read_type = open_col(main, "READ_TYPE")?;
        let want_filter = shared.is_some_and(|s| s.read_filter);
        let read_filter = if want_filter {
            [crate::cursor::COL_RD_FILTER, crate::cursor::COL_READ_FILTER]
                .into_iter()
                .find(|name| archive_has_seq_column(main, &col_base, name))
                .map(|name| open_col(main, name))
                .transpose()?
        } else {
            None
        };
        // Same QUALITY/ORIGINAL_QUALITY duality the plain cursor handles
        // (see `cursor.rs`); bam-load-produced cSRA often has only the
        // latter. Skipped entirely when `skip_quality` is set (FASTA output).
        let quality = if skip_quality {
            None
        } else if archive_has_seq_column(main, &col_base, "QUALITY") {
            Some(open_col(main, "QUALITY")?)
        } else {
            Some(open_col(main, "ORIGINAL_QUALITY")?)
        };

        let primary_in_main = archive_has_table(main, "PRIMARY_ALIGNMENT");
        let reference_in_main = archive_has_table(main, "REFERENCE");

        // Destructure vdbcache once so we can reborrow the inner refs
        // per sub-cursor; each `AlignmentCursor::open` /
        // `ReferenceCursor::open` call only borrows the archive for the
        // duration of its scope.
        let (alignment, reference) = match vdbcache {
            None => {
                if !main_has_ref_cmp_read && !have_refseqs {
                    return Err(external_refseq_error());
                }
                let alignment = AlignmentCursor::open_with(main, main_path, want_lg)?;
                let reference =
                    ReferenceCursor::open_with_external(main, main_path, refseqs, layout)?;
                (alignment, reference)
            }
            Some((cache, cache_path)) => {
                let alignment = if primary_in_main {
                    AlignmentCursor::open_with(main, main_path, want_lg)?
                } else if archive_has_table(cache, "PRIMARY_ALIGNMENT") {
                    AlignmentCursor::open_with(cache, cache_path, want_lg)?
                } else {
                    return Err(Error::Format(
                        "cSRA: PRIMARY_ALIGNMENT table not found in main archive or vdbcache"
                            .into(),
                    ));
                };
                let reference = if reference_in_main {
                    if !main_has_ref_cmp_read && !have_refseqs {
                        return Err(external_refseq_error());
                    }
                    ReferenceCursor::open_with_external(main, main_path, refseqs, layout)?
                } else if archive_has_table(cache, "REFERENCE") {
                    if !archive_has_reference_cmp_read(cache) && !have_refseqs {
                        return Err(external_refseq_error());
                    }
                    ReferenceCursor::open_with_external(cache, cache_path, refseqs, layout)?
                } else {
                    return Err(Error::Format(
                        "cSRA: REFERENCE table not found in main archive or vdbcache".into(),
                    ));
                };
                (alignment, reference)
            }
        };

        // Row extent comes from PRIMARY_ALIGNMENT_ID rather than CMP_READ:
        // it is the one SEQUENCE column present on every cSRA shape.
        let first_row = primary_alignment_id.first_row_id().unwrap_or(1);
        let row_count = primary_alignment_id.row_count();

        Ok(Self {
            cmp_read: cmp_read
                .map(|c| CachedColumn::new(c, ColumnKind::TwoNa).labelled(ColLabel::SeqCmpRead)),
            cmp_altread: cmp_altread
                .map(|c| CachedColumn::new(c, ColumnKind::Zip).labelled(ColLabel::SeqCmpAltread)),
            primary_alignment_id: CachedColumn::new(
                primary_alignment_id,
                ColumnKind::Irzip { elem_bits: 64 },
            )
            .labelled(ColLabel::SeqAlignId),
            read_len,
            read_type: CachedColumn::new(read_type, ColumnKind::Zip)
                .labelled(ColLabel::SeqReadType),
            read_filter: read_filter.map(|c| CachedColumn::new(c, ColumnKind::Zip)),
            quality: quality
                .map(|c| CachedColumn::new(c, ColumnKind::Zip).labelled(ColLabel::SeqQuality)),
            cmp_linkage_group: cmp_linkage_group.map(|c| CachedColumn::new(c, ColumnKind::Zip)),
            want_linkage_group: want_lg,
            alignment,
            reference,
            row_count,
            first_row,
        })
    }

    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    pub fn first_row(&self) -> i64 {
        self.first_row
    }

    /// Decode the archive and write a single FASTQ file named
    /// `{accession}.fastq` into `output_dir`. Returns the output path and
    /// the number of spots written. For v1 this ignores split / compression
    /// / stdout config and always writes one uncompressed file; richer
    /// options land when cSRA moves to the batched pipeline.
    pub fn write_fastq_to_dir(
        &self,
        accession: &str,
        output_dir: &Path,
    ) -> Result<(std::path::PathBuf, FastqStats)> {
        std::fs::create_dir_all(output_dir).map_err(|e| {
            Error::Format(format!("cSRA output: create {}: {e}", output_dir.display()))
        })?;
        let out_path = output_dir.join(format!("{accession}.fastq"));
        let out_file = std::fs::File::create(&out_path).map_err(|e| {
            Error::Format(format!("cSRA output: create {}: {e}", out_path.display()))
        })?;
        let buf_writer = std::io::BufWriter::new(out_file);
        let stats = self.write_fastq(accession, buf_writer)?;
        Ok((out_path, stats))
    }

    /// Write a minimal FASTQ rendering of every spot in the archive to
    /// `writer`, matching `fasterq-dump --split-files`'s single-file
    /// default format:
    ///
    /// ```text
    /// @{accession}.{spot_id} {spot_id} length={total_len}
    /// {bases}
    /// +{accession}.{spot_id} {spot_id} length={total_len}
    /// {phred+33 quality}
    /// ```
    ///
    /// This intentionally bypasses the existing FASTQ pipeline for the
    /// first end-to-end cSRA integration so we can validate byte-parity
    /// with sra-tools before plumbing into the split / compression /
    /// naming subsystems in Phase 3c.
    pub fn write_fastq<W: std::io::Write>(
        &self,
        accession: &str,
        mut writer: W,
    ) -> Result<FastqStats> {
        use crate::restore::fourna_to_ascii;
        let mut spots = 0u64;
        for row_id in self.first_row..(self.first_row + self.row_count as i64) {
            let spot = self.read_spot(row_id)?;
            let ascii = fourna_to_ascii(&spot.bases);
            let total: u32 = spot.read_lens.iter().sum();
            let qual: Vec<u8> = spot.quality.iter().map(|q| q.wrapping_add(33)).collect();

            writeln!(writer, "@{accession}.{row_id} {row_id} length={total}")
                .map_err(|e| Error::Format(format!("fastq write: {e}")))?;
            writer
                .write_all(&ascii)
                .map_err(|e| Error::Format(format!("fastq write: {e}")))?;
            writer
                .write_all(b"\n")
                .map_err(|e| Error::Format(format!("fastq write: {e}")))?;
            writeln!(writer, "+{accession}.{row_id} {row_id} length={total}")
                .map_err(|e| Error::Format(format!("fastq write: {e}")))?;
            writer
                .write_all(&qual)
                .map_err(|e| Error::Format(format!("fastq write: {e}")))?;
            writer
                .write_all(b"\n")
                .map_err(|e| Error::Format(format!("fastq write: {e}")))?;
            spots += 1;
        }
        Ok(FastqStats { spots })
    }

    /// The spot's `LINKAGE_GROUP` text (e.g. `CB:ACGT-1|UB:TTGA`), empty when
    /// the run has none or the cursor was not opened with
    /// [`CsraShared::linkage_group`].
    ///
    /// bam-load stores it per alignment (`PRIMARY_ALIGNMENT.LINKAGE_GROUP`),
    /// joined to the spot through `SEQUENCE.PRIMARY_ALIGNMENT_ID`; a spot
    /// with no alignment carries it in `SEQUENCE.CMP_LINKAGE_GROUP` instead.
    /// The first aligned read with a non-empty value wins, then the
    /// unaligned fallback.
    pub fn linkage_group(&self, row_id: i64) -> Result<Vec<u8>> {
        let align_ids = self.primary_alignment_id.read_i64_row(row_id)?;
        resolve_linkage_group(
            &align_ids,
            |id| self.alignment.read_linkage_group(id),
            || match &self.cmp_linkage_group {
                Some(c) => c.read_byte_row(row_id),
                None => Ok(Vec::new()),
            },
        )
    }

    /// Decode one SEQUENCE row's full bases + quality.
    pub fn read_spot(&self, row_id: i64) -> Result<SpotRead> {
        let mut sc = SpotScratch::default();
        self.read_spot_into(row_id, &mut sc)?;
        Ok(SpotRead {
            bases: sc.bases,
            quality: sc.quality,
            read_lens: sc.read_lens,
            read_types: sc.read_types,
        })
    }

    /// [`read_spot`](Self::read_spot) into reusable buffers.
    pub fn read_spot_into(&self, row_id: i64, sc: &mut SpotScratch) -> Result<()> {
        self.primary_alignment_id
            .read_i64_row_into(row_id, &mut sc.align_ids)?;
        self.read_len.row_into(row_id, &mut sc.read_lens)?;
        self.read_type
            .read_byte_row_into(row_id, &mut sc.read_types)?;
        sc.read_filter.clear();
        if let Some(c) = &self.read_filter {
            c.read_byte_row_into(row_id, &mut sc.read_filter)?;
        }
        sc.cmp_read.clear();
        if let Some(c) = &self.cmp_read {
            c.append_2na_range(row_id, 0, usize::MAX, &mut sc.cmp_read)?;
        }
        // Restore ambiguity codes into the unaligned bases before splicing:
        // 2na has no N, so the mask is the only thing that distinguishes an
        // uncalled base from an A.
        if let Some(alt) = &self.cmp_altread
            && !sc.cmp_read.is_empty()
        {
            alt.read_byte_row_into(row_id, &mut sc.altmask)?;
            crate::refseq::overlay_altread(&mut sc.cmp_read, &sc.altmask);
        }
        if let Some(q) = &self.quality {
            q.read_byte_row_into(row_id, &mut sc.quality)?;
        } else {
            sc.quality.clear();
        }

        if sc.read_lens.len() != sc.align_ids.len() || sc.read_types.len() != sc.align_ids.len() {
            return Err(Error::Format(format!(
                "csra row {row_id}: inconsistent per-read array lengths \
                 (align_ids={}, read_lens={}, read_types={})",
                sc.align_ids.len(),
                sc.read_lens.len(),
                sc.read_types.len(),
            )));
        }

        // Splice via seq_restore_read. fetch_aligned resolves an alignment
        // row id to its reference-oriented bases via align_restore_read.
        seq_restore_read_into(
            &sc.cmp_read,
            &sc.align_ids,
            &sc.read_lens,
            &sc.read_types,
            |alignment_id| {
                let row = self.alignment.read_row(alignment_id)?;
                let ref_read = self
                    .reference
                    .fetch_span(row.global_ref_start, row.ref_span())?;
                align_restore_read(
                    &ref_read,
                    &row.has_mismatch,
                    &row.mismatch,
                    &row.has_ref_offset,
                    &row.ref_offset,
                    row.has_mismatch.len(),
                )
            },
            &mut sc.bases,
        )
    }

    /// Decode a contiguous range of spots `[start, end)` into reusable batch
    /// buffers, sorting aligned-read lookups by `PRIMARY_ALIGNMENT` row id.
    ///
    /// Sorting converts random-access thrashing across `PRIMARY_ALIGNMENT` and
    /// `REFERENCE`/`RefSeq` blobs into a monotonic linear scan while returning
    /// every spot's bases and quality in exact original spot-id order.
    pub fn read_spots_batch_into(&self, start: i64, end: i64, batch: &mut SpotBatch) -> Result<()> {
        batch.spots.clear();
        batch.bases.clear();
        batch.quality.clear();
        batch.read_lens.clear();
        batch.read_types.clear();
        batch.read_filter.clear();
        batch.tasks.clear();
        batch.linkage.clear();
        batch.lg_cands.clear();
        batch.lg_best.clear();

        let n_spots = end.saturating_sub(start) as usize;
        batch.spots.reserve(n_spots);

        // Pass 1: sequential scan over SEQUENCE columns (100% blob-cache hit).
        for row_id in start..end {
            self.primary_alignment_id
                .read_i64_row_into(row_id, &mut batch.align_ids)?;
            self.read_len.row_into(row_id, &mut batch.spot_read_lens)?;
            self.read_type
                .read_byte_row_into(row_id, &mut batch.spot_read_types)?;

            let num_reads = batch.align_ids.len();
            if batch.spot_read_lens.len() != num_reads || batch.spot_read_types.len() != num_reads {
                return Err(Error::Format(format!(
                    "csra row {row_id}: inconsistent per-read array lengths \
                     (align_ids={num_reads}, read_lens={}, read_types={})",
                    batch.spot_read_lens.len(),
                    batch.spot_read_types.len(),
                )));
            }

            let has_unaligned = batch.align_ids.iter().any(|&id| id <= 0);
            batch.spot_cmp_read.clear();
            if has_unaligned && let Some(c) = &self.cmp_read {
                c.append_2na_range(row_id, 0, usize::MAX, &mut batch.spot_cmp_read)?;
                if let Some(alt) = &self.cmp_altread
                    && !batch.spot_cmp_read.is_empty()
                {
                    alt.read_byte_row_into(row_id, &mut batch.spot_altmask)?;
                    crate::refseq::overlay_altread(&mut batch.spot_cmp_read, &batch.spot_altmask);
                }
            }

            let qual_start = batch.quality.len();
            let qual_len = if let Some(q) = &self.quality {
                q.read_byte_row_into(row_id, &mut batch.spot_quality)?;
                batch.quality.extend_from_slice(&batch.spot_quality);
                batch.spot_quality.len()
            } else {
                0
            };

            let read_start = batch.read_lens.len();
            batch.read_lens.extend_from_slice(&batch.spot_read_lens);
            batch.read_types.extend_from_slice(&batch.spot_read_types);
            if let Some(c) = &self.read_filter {
                c.read_byte_row_into(row_id, &mut batch.spot_read_filter)?;
                // Keep one value per read; a missing one counts as `pass`.
                batch.spot_read_filter.resize(num_reads, 0);
                batch.read_filter.extend_from_slice(&batch.spot_read_filter);
            }

            let base_start = batch.bases.len();
            let total_spot_bases: usize = batch.spot_read_lens.iter().map(|&n| n as usize).sum();
            batch.bases.resize(base_start + total_spot_bases, 0);

            let mut dst = base_start;
            let mut cmp_cursor = 0usize;
            for i in 0..num_reads {
                let len = batch.spot_read_lens[i] as usize;
                let align_id = batch.align_ids[i];
                if align_id > 0 {
                    let rt = batch.spot_read_types[i];
                    let reverse = if rt & SRA_READ_TYPE_FORWARD != 0 {
                        false
                    } else if rt & SRA_READ_TYPE_REVERSE != 0 {
                        true
                    } else {
                        return Err(Error::Format(format!(
                            "seq_restore_read: read {i} has READ_TYPE={rt:#x} without FORWARD or REVERSE bit"
                        )));
                    };
                    batch.tasks.push(AlignedReadTask {
                        align_id,
                        dst_off: dst,
                        len: len as u32,
                        reverse,
                        spot_idx: batch.spots.len() as u32,
                        read_idx: i as u32,
                    });
                } else {
                    let cmp_end = cmp_cursor + len;
                    if cmp_end > batch.spot_cmp_read.len() {
                        return Err(Error::Format(format!(
                            "seq_restore_read: read {i} wants {len} unaligned bases at offset {cmp_cursor}, cmp_rd has {}",
                            batch.spot_cmp_read.len()
                        )));
                    }
                    batch.bases[dst..dst + len]
                        .copy_from_slice(&batch.spot_cmp_read[cmp_cursor..cmp_end]);
                    cmp_cursor = cmp_end;
                }
                dst += len;
            }

            batch.spots.push(BatchSpotMeta {
                row_id,
                base_start,
                base_len: total_spot_bases,
                qual_start,
                qual_len,
                read_start,
                read_count: num_reads,
                lg_start: 0,
                lg_len: 0,
            });
            if self.want_linkage_group {
                batch.lg_best.push(None);
            }
        }

        // Pass 2: sort aligned reads by alignment_id so PRIMARY_ALIGNMENT and
        // REFERENCE / RefSeq blobs are visited monotonically (eliminating
        // cross-blob cache thrashing) with zero per-read heap allocations.
        batch.tasks.sort_unstable_by_key(|t| t.align_id);

        for &task in &batch.tasks {
            self.alignment
                .read_row_lazy_into(task.align_id, &mut batch.pa_scratch)?;
            let expected_len = task.len as usize;
            let dst_slice = &mut batch.bases[task.dst_off..task.dst_off + expected_len];

            if batch.pa_scratch.ref_offset.is_empty() {
                // Ungapped fast path (no indels/splices/clips): ref_span == expected_len.
                self.reference.fetch_span_into(
                    batch.pa_scratch.global_ref_start,
                    expected_len as u32,
                    &mut batch.ref_scratch,
                )?;
                align_restore_ungapped_into(
                    &batch.ref_scratch,
                    &batch.pa_scratch.has_mismatch,
                    &batch.pa_scratch.mismatch,
                    dst_slice,
                )?;
            } else {
                // Gapped / clipped path: ensure both flag arrays have length expected_len.
                if batch.pa_scratch.has_ref_offset.len() != expected_len {
                    return Err(Error::Format(format!(
                        "seq_restore_read: alignment {} returned {} bases, expected {}",
                        task.align_id,
                        batch.pa_scratch.has_ref_offset.len(),
                        expected_len
                    )));
                }
                if batch.pa_scratch.mismatch.is_empty() {
                    batch.pa_scratch.has_mismatch.resize(expected_len, 0);
                } else if batch.pa_scratch.has_mismatch.len() != expected_len {
                    return Err(Error::Format(format!(
                        "seq_restore_read: alignment {} returned {} bases, expected {}",
                        task.align_id,
                        batch.pa_scratch.has_mismatch.len(),
                        expected_len
                    )));
                }
                let ref_span = batch.pa_scratch.ref_span();
                self.reference.fetch_span_into(
                    batch.pa_scratch.global_ref_start,
                    ref_span,
                    &mut batch.ref_scratch,
                )?;
                align_restore_read_into(
                    &batch.ref_scratch,
                    &batch.pa_scratch.has_mismatch,
                    &batch.pa_scratch.mismatch,
                    &batch.pa_scratch.has_ref_offset,
                    &batch.pa_scratch.ref_offset,
                    dst_slice,
                )?;
            }
            if task.reverse {
                reverse_complement_4na(dst_slice);
            }

            // Linkage group rides along in the sorted PRIMARY_ALIGNMENT
            // scan instead of a second random pass per spot.
            if self.want_linkage_group {
                self.alignment
                    .read_linkage_group_into(task.align_id, &mut batch.lg_scratch)?;
                if !batch.lg_scratch.is_empty() {
                    let slot = &mut batch.lg_best[task.spot_idx as usize];
                    if slot.is_none_or(|c| task.read_idx < c.read_idx) {
                        *slot = Some(LgCandidate {
                            read_idx: task.read_idx,
                            start: batch.lg_cands.len(),
                            len: batch.lg_scratch.len(),
                        });
                        batch.lg_cands.extend_from_slice(&batch.lg_scratch);
                    }
                }
            }
        }

        if self.want_linkage_group {
            self.finish_linkage_groups(batch)?;
        }

        Ok(())
    }

    /// Assemble [`SpotBatch::linkage`] in spot order: the winning aligned
    /// read's value, else the spot's own `CMP_LINKAGE_GROUP` (a sequential
    /// SEQUENCE read).
    fn finish_linkage_groups(&self, batch: &mut SpotBatch) -> Result<()> {
        for (idx, sp) in batch.spots.iter_mut().enumerate() {
            sp.lg_start = batch.linkage.len();
            if let Some(c) = batch.lg_best[idx] {
                batch
                    .linkage
                    .extend_from_slice(&batch.lg_cands[c.start..c.start + c.len]);
            } else if let Some(col) = &self.cmp_linkage_group {
                col.read_byte_row_into(sp.row_id, &mut batch.lg_scratch)?;
                batch.linkage.extend_from_slice(&batch.lg_scratch);
            }
            sp.lg_len = batch.linkage.len() - sp.lg_start;
        }
        Ok(())
    }
}

/// Pick a spot's linkage group: the first aligned read whose alignment row
/// has a non-empty one, else the spot's own unaligned `CMP_LINKAGE_GROUP`.
/// An `align_id` of 0 means the read is unaligned.
fn resolve_linkage_group(
    align_ids: &[i64],
    mut aligned: impl FnMut(i64) -> Result<Vec<u8>>,
    unaligned: impl FnOnce() -> Result<Vec<u8>>,
) -> Result<Vec<u8>> {
    for &id in align_ids {
        if id > 0 {
            let lg = aligned(id)?;
            if !lg.is_empty() {
                return Ok(lg);
            }
        }
    }
    unaligned()
}

#[cfg(test)]
mod linkage_group_tests {
    use super::resolve_linkage_group;

    fn lookup(id: i64) -> crate::error::Result<Vec<u8>> {
        Ok(match id {
            1 => b"CB:AAAA-1|UB:CCCC".to_vec(),
            2 => b"CB:GGGG-1|UB:TTTT".to_vec(),
            _ => Vec::new(),
        })
    }

    fn cmp() -> crate::error::Result<Vec<u8>> {
        Ok(b"CB:NNNN-1|UB:NNNN".to_vec())
    }

    #[test]
    fn aligned_spot_uses_alignment_row() {
        let lg = resolve_linkage_group(&[2], lookup, cmp).unwrap();
        assert_eq!(lg, b"CB:GGGG-1|UB:TTTT");
    }

    #[test]
    fn first_aligned_read_wins_and_skips_unaligned_slots() {
        let lg = resolve_linkage_group(&[0, 1, 2], lookup, cmp).unwrap();
        assert_eq!(lg, b"CB:AAAA-1|UB:CCCC");
    }

    #[test]
    fn unaligned_spot_falls_back_to_cmp_linkage_group() {
        let lg = resolve_linkage_group(&[0], lookup, cmp).unwrap();
        assert_eq!(lg, b"CB:NNNN-1|UB:NNNN");
    }

    #[test]
    fn no_linkage_group_anywhere_is_empty() {
        let lg = resolve_linkage_group(&[7], lookup, || Ok(Vec::new())).unwrap();
        assert!(lg.is_empty());
    }
}

#[cfg(test)]
mod fixed_read_len_tests {
    use super::{ReadLens, parse_fixed_read_lens};

    #[test]
    fn parses_little_endian_u32s() {
        // SRR9161642: one 98-base read per spot.
        assert_eq!(parse_fixed_read_lens(&[98, 0, 0, 0]), Some(vec![98]));
        assert_eq!(
            parse_fixed_read_lens(&[50, 0, 0, 0, 0, 1, 0, 0]),
            Some(vec![50, 256]),
        );
    }

    #[test]
    fn rejects_empty_or_ragged() {
        assert_eq!(parse_fixed_read_lens(&[]), None);
        assert_eq!(parse_fixed_read_lens(&[1, 0, 0]), None);
    }

    #[test]
    fn fixed_lens_are_the_same_for_every_row() {
        let lens = ReadLens::Fixed(vec![50, 50]);
        assert_eq!(lens.row(1).unwrap(), vec![50, 50]);
        assert_eq!(lens.row(1_000_000).unwrap(), vec![50, 50]);
    }
}

#[cfg(test)]
mod looks_like_tests {
    use super::looks_like_decodable_csra;
    use std::path::Path;

    #[test]
    fn real_csra_detected() {
        // VDB-3418 is the reference-compressed cSRA in our fixtures —
        // SEQUENCE/col/CMP_READ + PRIMARY_ALIGNMENT + REFERENCE all
        // present. Skip silently when the fixture isn't materialised
        // (CI may not have run the download).
        let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/VDB-3418.sra");
        if !p.exists() {
            return;
        }
        assert!(
            looks_like_decodable_csra(&p, None).unwrap(),
            "VDB-3418 should pass the cSRA detector"
        );
    }

    #[test]
    fn non_csra_not_detected() {
        // DRR045255 is a flat-SEQUENCE bam-load-residue archive that
        // decodes via the plain VdbCursor path, not CsraCursor — the
        // detector must NOT claim it.
        let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/DRR045255.sra");
        if !p.exists() {
            return;
        }
        assert!(
            !looks_like_decodable_csra(&p, None).unwrap(),
            "DRR045255 should not be routed through CsraCursor"
        );
    }

    #[test]
    fn missing_file_returns_io_error() {
        let p = Path::new("/this/path/does/not/exist.sra");
        assert!(looks_like_decodable_csra(p, None).is_err());
    }
}
