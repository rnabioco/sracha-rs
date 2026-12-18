//! PRIMARY_ALIGNMENT table reader for reference-compressed cSRA.
//!
//! Exposes the per-row columns required by `align_restore_read` to
//! reconstruct aligned bases from REFERENCE + mismatch overlay.
//! See `docs/internal/csra-format-notes.md` for the algorithm.

use std::io::{Read, Seek};
use std::path::Path;

use crate::cache::{CachedColumn, ColLabel, ColumnKind};
use crate::error::{Error, Result};
use crate::inspect;
use crate::kar::KarArchive;
use crate::kdb::ColumnReader;

/// Blobs kept per PRIMARY_ALIGNMENT column: a spot's mates resolve to
/// alignment ids that can sit in different blobs.
const PA_SLOTS: usize = 16;

/// All per-row fields sracha needs to reconstruct an aligned read.
///
/// Byte slices are in the row's own encoding — conversion to the
/// `align_restore_read` inputs (4na-bin MISMATCH bytes, i32 REF_OFFSET
/// values) happens at the call site.
///
/// REF_ORIENTATION is intentionally absent: `seq_restore_read` takes
/// strand information from `SEQUENCE.READ_TYPE` (see
/// `ncbi-vdb/libs/axf/seq-restore-read.c:531`), which bam-load keeps
/// consistent with the alignment's orientation at load time.
#[derive(Debug, Clone)]
pub struct AlignmentRow {
    pub global_ref_start: u64,
    /// One byte per base of the final reconstructed read; `1` at positions
    /// that differ from the reference, `0` otherwise.
    pub has_mismatch: Vec<u8>,
    /// One byte per base of the final reconstructed read; `1` at positions
    /// where `ref_offset` advances or rewinds the reference cursor (indels).
    pub has_ref_offset: Vec<u8>,
    /// 4na-bin bases, length = number of `1`s in `has_mismatch`.
    pub mismatch: Vec<u8>,
    /// Signed offsets, length = number of `1`s in `has_ref_offset`.
    pub ref_offset: Vec<i32>,
}

/// Reusable per-worker buffers for [`AlignmentCursor::read_row_into`].
#[derive(Debug, Default)]
pub struct AlignmentRowScratch {
    pub global_ref_start: u64,
    pub has_mismatch: Vec<u8>,
    pub has_ref_offset: Vec<u8>,
    pub mismatch: Vec<u8>,
    pub ref_offset: Vec<i32>,
}

impl AlignmentRowScratch {
    #[inline]
    pub fn ref_span(&self) -> u32 {
        compute_ref_span(&self.has_mismatch, &self.has_ref_offset, &self.ref_offset)
    }
}

fn compute_ref_span(has_mismatch: &[u8], has_ref_offset: &[u8], ref_offset: &[i32]) -> u32 {
    let mut rri: i64 = 0;
    let mut bi: i64 = 0;
    let mut oi = 0usize;
    let mut needed: i64 = 0;
    // Fast path: most alignments have no indels/clips at all.
    if ref_offset.is_empty() {
        return has_mismatch.len() as u32;
    }
    for di in 0..has_mismatch.len() {
        if has_ref_offset.get(di).copied().unwrap_or(0) != 0
            && bi >= 0
            && let Some(&off) = ref_offset.get(oi)
        {
            bi = i64::from(off);
            rri += bi;
            oi += 1;
        }
        needed = needed.max(rri + 1);
        rri += 1;
        bi += 1;
    }
    needed.max(0) as u32
}

impl AlignmentRow {
    /// How many reference bases the restore actually walks.
    pub fn ref_span(&self) -> u32 {
        compute_ref_span(&self.has_mismatch, &self.has_ref_offset, &self.ref_offset)
    }
}

/// Handle to the PRIMARY_ALIGNMENT table columns we consume during cSRA decode.
pub struct AlignmentCursor {
    global_ref_start: CachedColumn,
    ref_len: CachedColumn,
    has_mismatch: CachedColumn,
    has_ref_offset: CachedColumn,
    mismatch: CachedColumn,
    ref_offset: CachedColumn,
    /// `LINKAGE_GROUP` (bam-load's `CB:..|UB:..` tag text). Opened only on
    /// request, and only when the archive has it.
    linkage_group: Option<CachedColumn>,
    row_count: u64,
    first_row: i64,
}

impl AlignmentCursor {
    /// Open the PRIMARY_ALIGNMENT columns in the archive.
    pub fn open<R: Read + Seek>(archive: &mut KarArchive<R>, sra_path: &Path) -> Result<Self> {
        Self::open_with(archive, sra_path, false)
    }

    /// As [`open`](Self::open); with `with_linkage_group` also opens the
    /// optional `LINKAGE_GROUP` column so [`read_linkage_group`](Self::read_linkage_group)
    /// can serve it. Runs that never ask for it pay nothing.
    pub fn open_with<R: Read + Seek>(
        archive: &mut KarArchive<R>,
        sra_path: &Path,
        with_linkage_group: bool,
    ) -> Result<Self> {
        let col_base = inspect::column_base_path_public(archive, Some("PRIMARY_ALIGNMENT"))?;
        let open = |archive: &mut KarArchive<R>, name: &str| -> Result<ColumnReader> {
            ColumnReader::open(archive, &format!("{col_base}/{name}"), sra_path)
                .map_err(|e| Error::Format(format!("PRIMARY_ALIGNMENT/{name}: {e}")))
        };
        let global_ref_start = open(archive, "GLOBAL_REF_START")?;
        let ref_len = open(archive, "REF_LEN")?;
        let has_mismatch = open(archive, "HAS_MISMATCH")?;
        let has_ref_offset = open(archive, "HAS_REF_OFFSET")?;
        let mismatch = open(archive, "MISMATCH")?;
        let ref_offset = open(archive, "REF_OFFSET")?;
        let linkage_group = if with_linkage_group {
            open(archive, "LINKAGE_GROUP").ok()
        } else {
            None
        };

        let first_row = global_ref_start.first_row_id().unwrap_or(1);
        let row_count = global_ref_start.row_count();

        Ok(Self {
            global_ref_start: CachedColumn::new(
                global_ref_start,
                ColumnKind::Irzip { elem_bits: 64 },
            )
            .slots(PA_SLOTS)
            .labelled(ColLabel::PaGlobalRefStart),
            ref_len: CachedColumn::new(ref_len, ColumnKind::Irzip { elem_bits: 32 }),
            has_mismatch: CachedColumn::new(has_mismatch, ColumnKind::Zip)
                .slots(PA_SLOTS)
                .labelled(ColLabel::PaHasMismatch),
            has_ref_offset: CachedColumn::new(has_ref_offset, ColumnKind::Zip)
                .slots(PA_SLOTS)
                .labelled(ColLabel::PaHasRefOffset),
            mismatch: CachedColumn::new(mismatch, ColumnKind::Zip)
                .slots(PA_SLOTS)
                .labelled(ColLabel::PaMismatch),
            ref_offset: CachedColumn::new(ref_offset, ColumnKind::Irzip { elem_bits: 32 })
                .slots(PA_SLOTS)
                .labelled(ColLabel::PaRefOffset),
            linkage_group: linkage_group.map(|c| CachedColumn::new(c, ColumnKind::Zip)),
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

    /// Return the alignment row 1's GLOBAL_REF_START — smoke-test hook for
    /// wiring verification during early Phase 1 development.
    pub fn first_global_ref_start(&self) -> Result<u64> {
        self.global_ref_start
            .read_scalar_i64(self.first_row)
            .map(|v| v as u64)
    }

    pub fn first_ref_len(&self) -> Result<u32> {
        self.ref_len.read_scalar_u32(self.first_row)
    }

    /// `LINKAGE_GROUP` text of alignment `row_id`; empty when the column was
    /// not requested or the archive lacks it.
    pub fn read_linkage_group(&self, row_id: i64) -> Result<Vec<u8>> {
        match &self.linkage_group {
            Some(c) => c.read_byte_row(row_id),
            None => Ok(Vec::new()),
        }
    }

    /// [`read_linkage_group`](Self::read_linkage_group) into a caller-owned
    /// buffer (cleared first), avoiding a per-read allocation.
    pub fn read_linkage_group_into(&self, row_id: i64, out: &mut Vec<u8>) -> Result<()> {
        match &self.linkage_group {
            Some(c) => c.read_byte_row_into(row_id, out),
            None => {
                out.clear();
                Ok(())
            }
        }
    }

    /// Read one alignment row end-to-end: all six columns' values for
    /// `row_id`. Blobs stay cached per-column across calls, so sequential
    /// rows within the same blob amortise the decode over thousands of
    /// reads rather than re-running deflate / irzip per row.
    pub fn read_row(&self, row_id: i64) -> Result<AlignmentRow> {
        let mut sc = AlignmentRowScratch::default();
        self.read_row_into(row_id, &mut sc)?;
        Ok(AlignmentRow {
            global_ref_start: sc.global_ref_start,
            has_mismatch: sc.has_mismatch,
            has_ref_offset: sc.has_ref_offset,
            mismatch: sc.mismatch,
            ref_offset: sc.ref_offset,
        })
    }

    /// [`read_row`](Self::read_row) into reusable per-worker buffers, avoiding
    /// per-read heap allocations on the hot path.
    pub fn read_row_into(&self, row_id: i64, sc: &mut AlignmentRowScratch) -> Result<()> {
        sc.global_ref_start = self.global_ref_start.read_scalar_i64(row_id)? as u64;
        self.has_mismatch
            .read_bool_row_into(row_id, &mut sc.has_mismatch)?;
        self.has_ref_offset
            .read_bool_row_into(row_id, &mut sc.has_ref_offset)?;
        self.mismatch.read_byte_row_into(row_id, &mut sc.mismatch)?;
        self.ref_offset
            .read_i32_row_into(row_id, &mut sc.ref_offset)?;
        Ok(())
    }

    /// Fast variant of [`read_row_into`](Self::read_row_into) for batch cSRA
    /// decode: reads `MISMATCH` and `REF_OFFSET` first and skips unpacking the
    /// bit-packed `HAS_MISMATCH` / `HAS_REF_OFFSET` columns whenever the
    /// corresponding payload is empty (since any `1` flag would require at
    /// least one entry in that payload).
    pub fn read_row_lazy_into(&self, row_id: i64, sc: &mut AlignmentRowScratch) -> Result<()> {
        sc.global_ref_start = self.global_ref_start.read_scalar_i64(row_id)? as u64;
        self.mismatch.read_byte_row_into(row_id, &mut sc.mismatch)?;
        self.ref_offset
            .read_i32_row_into(row_id, &mut sc.ref_offset)?;
        if sc.mismatch.is_empty() {
            sc.has_mismatch.clear();
        } else {
            self.has_mismatch
                .read_bool_row_into(row_id, &mut sc.has_mismatch)?;
        }
        if sc.ref_offset.is_empty() {
            sc.has_ref_offset.clear();
        } else {
            self.has_ref_offset
                .read_bool_row_into(row_id, &mut sc.has_ref_offset)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod ref_span_tests {
    use super::AlignmentRow;

    /// `at` places each offset at a read position, setting HAS_REF_OFFSET.
    fn row(read_len: usize, at: &[(usize, i32)]) -> AlignmentRow {
        let mut has_ref_offset = vec![0u8; read_len];
        let mut ref_offset = Vec::new();
        for &(pos, off) in at {
            has_ref_offset[pos] = 1;
            ref_offset.push(off);
        }
        AlignmentRow {
            global_ref_start: 0,
            has_mismatch: vec![0; read_len],
            has_ref_offset,
            mismatch: Vec::new(),
            ref_offset,
        }
    }

    fn closing_sum(r: &AlignmentRow) -> i64 {
        r.has_mismatch.len() as i64 + r.ref_offset.iter().map(|&o| i64::from(o)).sum::<i64>()
    }

    /// No indels: the projection is exactly the read length.
    #[test]
    fn ungapped_span_is_read_len() {
        assert_eq!(row(100, &[]).ref_span(), 100);
    }

    /// A deletion widens the reference projection past the read length.
    #[test]
    fn deletion_widens_span() {
        assert_eq!(row(100, &[(50, 5)]).ref_span(), 105);
    }

    /// An insertion narrows it.
    #[test]
    fn insertion_narrows_span() {
        assert_eq!(row(100, &[(50, -3)]).ref_span(), 97);
    }

    /// A large insertion near the end leaves the cursor's high-water mark
    /// far above where it closes. Sizing the projection by the closing sum
    /// — what `get_ref_len #2` computes — reads past the end partway
    /// through. This is the shape that broke SRR622461.
    #[test]
    fn peak_reach_beats_closing_sum() {
        let r = row(100, &[(95, -50)]);
        assert_eq!(closing_sum(&r), 50);
        assert_eq!(r.ref_span(), 95);
    }

    /// Offsets that would drive it negative clamp at zero rather than
    /// wrapping into a huge unsigned span.
    #[test]
    fn over_shortening_clamps_to_zero() {
        assert_eq!(row(10, &[(0, -50)]).ref_span(), 0);
    }
}
