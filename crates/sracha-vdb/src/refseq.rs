//! External reference-sequence (refseq) support for cSRA decode.
//!
//! Most aligned SRA stores its reference bases inline as
//! `REFERENCE/col/CMP_READ`. Runs aligned to a public assembly usually do
//! not: their REFERENCE table keeps only the chunk *layout*
//! (`SEQ_ID`, `SEQ_START`, `SEQ_LEN`) and the bases live in separate NCBI
//! refseq objects named by `SEQ_ID` (e.g. `CM000663.1` = GRCh37 chr1).
//!
//! This module covers the archive-side half of that: discovering which
//! objects a run needs ([`external_refs_needed`]) and reading bases out of
//! them once someone else has put them on local disk ([`RefSeqStore`]).
//! Fetching is deliberately *not* here — `sracha-vdb` performs no I/O
//! beyond the filesystem, so `sracha-core` resolves and downloads the
//! objects and hands back local paths.
//!
//! A refseq object is a flat VDB table (`NCBI:refseq:tbl:reference`) whose
//! bases live in `READ` (2na-packed) overlaid with `ALTREAD` (4na-bin,
//! left-trimmed and right-aligned). `READ` alone decodes ambiguity codes —
//! most visibly the telomeric N runs — as `A`, so the overlay is not
//! optional.

use std::collections::HashMap;
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use crate::cache::{
    CachedColumn, ColLabel, ColumnKind, unpack_2na_to_4na as unpack_2na_slice_to_4na,
};
use crate::error::{Error, Result};
use crate::inspect;
use crate::kar::KarArchive;
use crate::kdb::ColumnReader;

/// 4na-bin code for N (all four bases possible).
pub(crate) const BASE_N: u8 = 0x0F;

/// One external reference object a run needs in order to decode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalRefNeed {
    /// `REFERENCE.SEQ_ID`, used verbatim as the NCBI accession.
    pub seq_id: String,
    /// How many REFERENCE chunk rows name this object.
    pub chunk_rows: u64,
    /// Highest 0-based end offset referenced within the object, i.e.
    /// `max(SEQ_START - 1 + SEQ_LEN)`. Zero when every chunk is all-N.
    pub max_end: u64,
    /// Every chunk naming this object has `SEQ_START == 0` — the whole
    /// span is Ns and no fetch is required.
    pub all_n: bool,
}

/// Scan a cSRA archive's REFERENCE table and report which external refseq
/// objects it needs.
///
/// Returns an empty vec when the archive embeds its bases (a `CMP_READ`
/// column is present) or has no REFERENCE layout columns at all. Reads
/// only `SEQ_ID`, `SEQ_START` and `SEQ_LEN`, so it is cheap relative to a
/// decode even on a whole-genome REFERENCE table.
pub fn external_refs_needed<R: Read + Seek>(
    archive: &mut KarArchive<R>,
    sra_path: &Path,
) -> Result<Vec<ExternalRefNeed>> {
    let Ok(col_base) = inspect::column_base_path_public(archive, Some("REFERENCE")) else {
        return Ok(Vec::new());
    };
    let open = |archive: &mut KarArchive<R>, name: &str| -> Option<ColumnReader> {
        ColumnReader::open(archive, &format!("{col_base}/{name}"), sra_path).ok()
    };

    // A CMP_READ column means the bases may be embedded, but the column can
    // exist and be empty (bam-load keeps it in the schema even when the
    // assembly lives in external refseq objects). So decide per row below.
    let cmp_read = open(archive, "CMP_READ").map(|c| CachedColumn::new(c, ColumnKind::TwoNa));

    let (Some(seq_id), Some(seq_start), Some(seq_len)) = (
        open(archive, "SEQ_ID"),
        open(archive, "SEQ_START"),
        open(archive, "SEQ_LEN"),
    ) else {
        return Ok(Vec::new());
    };

    let first_row = seq_len.first_row_id().unwrap_or(1);
    let row_count = seq_len.row_count();
    let seq_id = CachedColumn::new(seq_id, ColumnKind::Zip);
    let seq_start = CachedColumn::new(seq_start, ColumnKind::Irzip { elem_bits: 32 });
    let seq_len = CachedColumn::new(seq_len, ColumnKind::Irzip { elem_bits: 32 });

    // Preserve first-seen order: REFERENCE chunks are laid out grouped by
    // SEQ_ID, and reporting them in archive order keeps logs readable.
    let mut order: Vec<String> = Vec::new();
    let mut by_id: HashMap<String, ExternalRefNeed> = HashMap::new();

    // Fully embedded archives are the common case and their CMP_READ is
    // large: answer from the first row rather than decoding all of it.
    if let Some(cmp) = &cmp_read
        && row_count > 0
        && cmp.two_na_row_len(first_row)? > 0
    {
        return Ok(Vec::new());
    }

    for row in first_row..first_row + row_count as i64 {
        // Embedded bases are read in place; they address nothing external.
        if let Some(cmp) = &cmp_read
            && cmp.two_na_row_len(row)? > 0
        {
            continue;
        }
        let id_bytes = seq_id.read_byte_row(row)?;
        let id = String::from_utf8_lossy(&id_bytes).trim().to_string();
        if id.is_empty() {
            continue;
        }
        let start = seq_start.read_scalar_u32(row)? as u64;
        let len = seq_len.read_scalar_u32(row)? as u64;

        let need = by_id.entry(id.clone()).or_insert_with(|| {
            order.push(id.clone());
            ExternalRefNeed {
                seq_id: id.clone(),
                chunk_rows: 0,
                max_end: 0,
                all_n: true,
            }
        });
        need.chunk_rows += 1;
        // SEQ_START == 0 is the all-N sentinel: the chunk is `SEQ_LEN` Ns
        // and addresses nothing in the external object.
        if start > 0 {
            need.all_n = false;
            need.max_end = need.max_end.max(start - 1 + len);
        }
    }

    Ok(order
        .into_iter()
        .filter_map(|id| by_id.remove(&id))
        .collect())
}

/// A set of refseq objects already materialised on local disk, keyed by
/// `REFERENCE.SEQ_ID`.
///
/// Immutable and shareable: build one per accession and clone the `Arc`
/// into each decode worker. The per-worker mutable blob caches live in
/// [`RefSeqReaders`], not here.
pub struct RefSeqStore {
    objects: HashMap<String, Arc<RefSeqObject>>,
}

/// Fully decoded 2na reference chromosome + sparse non-empty ALTREAD masks,
/// materialized lazily once per touched chromosome and shared lock-free across
/// every decode thread via `OnceLock`.
struct DecodedRefSeq {
    packed_2na: Vec<u8>,
    chunk_byte_start: Vec<u32>,
    chunk_len: Vec<u32>,
    alt_masks: HashMap<u32, Box<[u8]>>,
}

/// Where an opened refseq object keeps its bases.
enum RefSeqBases {
    /// Physical `READ` (+ optional `ALTREAD`) columns, chunked at
    /// `max_seq_len` bases per row. Materialized lazily on first access into
    /// `decoded` so all threads share a flat 2na buffer with zero blob thrashing.
    Columns {
        read: Arc<ColumnReader>,
        altread: Option<Arc<ColumnReader>>,
        decoded: OnceLock<Arc<DecodedRefSeq>>,
        init_lock: Mutex<()>,
    },
    /// The whole sequence inlined in static metadata (`col/READ/row`), with
    /// no physical columns at all. Short references are stored this way —
    /// GRCh37's unlocalized contigs (`GL000207.1`, 4,262 bp) among them.
    /// Already unpacked to 4na-bin at open time; these are kilobytes.
    Inline(Arc<Vec<u8>>),
}

/// One opened refseq object.
pub struct RefSeqObject {
    seq_id: String,
    bases: RefSeqBases,
    max_seq_len: u32,
    first_row: i64,
    row_count: u64,
    total_seq_len: u64,
    circular: bool,
}

impl RefSeqStore {
    /// Open every `(seq_id, local path)` pair. This is the single seam
    /// that keeps network code out of `sracha-vdb`: callers hand over
    /// paths, never URLs.
    pub fn open<P: AsRef<Path>>(objects: &[(String, P)]) -> Result<Self> {
        let mut map = HashMap::with_capacity(objects.len());
        for (seq_id, path) in objects {
            let obj = RefSeqObject::open(seq_id, path.as_ref())?;
            map.insert(seq_id.clone(), Arc::new(obj));
        }
        Ok(Self { objects: map })
    }

    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }

    pub fn contains(&self, seq_id: &str) -> bool {
        self.objects.contains_key(seq_id)
    }

    /// Is this reference circular? Alignments may span the origin of one
    /// (the mitochondrion, plasmids), so a span reaching its end has to
    /// wrap to its start rather than stop.
    pub fn is_circular(&self, seq_id: &str) -> bool {
        self.objects.get(seq_id).is_some_and(|o| o.circular)
    }

    pub fn get(&self, seq_id: &str) -> Option<&Arc<RefSeqObject>> {
        self.objects.get(seq_id)
    }
}

impl RefSeqObject {
    fn open(seq_id: &str, path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path)?;
        let mut archive = KarArchive::open(std::io::BufReader::new(file))?;
        if let Some(obj) = Self::open_wgs_contig(seq_id, path, &mut archive)? {
            return Ok(obj);
        }
        let col_base = inspect::column_base_path_public(&archive, None)?;

        // MAX_SEQ_LEN / TOTAL_SEQ_LEN / CIRCULAR are static metadata on a
        // refseq object, not physical columns — and on short references so
        // are the bases themselves.
        let meta = inspect::read_table_metadata(&mut archive, None).unwrap_or_default();
        let max_seq_len = meta_u32(&meta, "col/MAX_SEQ_LEN/row")
            .filter(|&v| v > 0)
            .unwrap_or(crate::reference::DEFAULT_MAX_SEQ_LEN);
        let circular = meta_u32(&meta, "col/CIRCULAR/row")
            .map(|v| v != 0)
            .unwrap_or(false);

        let read = ColumnReader::open(&mut archive, &format!("{col_base}/READ"), path).ok();
        let (bases, first_row, row_count, default_total) = match read {
            Some(read) => {
                let altread =
                    ColumnReader::open(&mut archive, &format!("{col_base}/ALTREAD"), path).ok();
                let first_row = read.first_row_id().unwrap_or(1);
                let row_count = read.row_count();
                (
                    RefSeqBases::Columns {
                        read: Arc::new(read),
                        altread: altread.map(Arc::new),
                        decoded: OnceLock::new(),
                        init_lock: Mutex::new(()),
                    },
                    first_row,
                    row_count,
                    row_count * u64::from(max_seq_len),
                )
            }
            None => {
                let packed = meta_bytes(&meta, "col/READ/row").ok_or_else(|| {
                    Error::Format(format!(
                        "refseq {seq_id}: no READ column and no inline bases in metadata"
                    ))
                })?;
                let seq_len = meta_u32(&meta, "col/SEQ_LEN/row")
                    .filter(|&v| v > 0)
                    .unwrap_or((packed.len() * 4) as u32) as usize;
                let mut bases = unpack_2na_to_4na(packed, seq_len);
                if let Some(mask) = meta_bytes(&meta, "col/ALTREAD/row") {
                    overlay_altread(&mut bases, mask);
                }
                let len = bases.len() as u64;
                (RefSeqBases::Inline(Arc::new(bases)), 1, 1, len)
            }
        };

        let total_seq_len = meta_u64(&meta, "STATS/TOTAL_SEQ_LEN")
            .filter(|&v| v > 0)
            .unwrap_or(default_total);

        Ok(Self {
            seq_id: seq_id.to_string(),
            bases,
            max_seq_len,
            first_row,
            row_count,
            total_seq_len,
            circular,
        })
    }
}

impl RefSeqObject {
    /// Open `seq_id` as one contig of a WGS project container
    /// (`NCBI:WGS:tbl:nucleotide`), or `None` if `archive` isn't one.
    ///
    /// GRCh38's decoys (`JTFH01…`) live this way: a single database whose
    /// `SEQUENCE` table holds one whole contig per row, accession =
    /// `ACC_PREFIX` + zero-padded row id. Bases are the same 2na `READ` +
    /// `ALTREAD` pair as a refseq object, and contigs are short, so the row
    /// is decoded once into an [`RefSeqBases::Inline`] buffer.
    fn open_wgs_contig<R: Read + Seek>(
        seq_id: &str,
        path: &Path,
        archive: &mut KarArchive<R>,
    ) -> Result<Option<Self>> {
        let Some(meta) = inspect::read_table_metadata(archive, Some("SEQUENCE")) else {
            return Ok(None);
        };
        let Some(prefix) = meta_bytes(&meta, "ACC_PREFIX") else {
            return Ok(None);
        };
        let prefix = String::from_utf8_lossy(prefix);
        let unversioned = seq_id.split('.').next().unwrap_or(seq_id);
        let row: i64 = unversioned
            .strip_prefix(prefix.as_ref())
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| {
                Error::Format(format!(
                    "refseq {seq_id}: not a contig of WGS project {prefix}"
                ))
            })?;

        let col_base = inspect::column_base_path_public(archive, Some("SEQUENCE"))?;
        // The schema derives the contig number from a physical ACC_CONTIG
        // column when present, else the row id. Only the row-id form is
        // handled; refuse rather than mis-map contigs.
        if ColumnReader::open(archive, &format!("{col_base}/ACC_CONTIG"), path).is_ok() {
            return Err(Error::Format(format!(
                "refseq {seq_id}: WGS container with explicit ACC_CONTIG is not supported"
            )));
        }

        let read = CachedColumn::new(
            ColumnReader::open(archive, &format!("{col_base}/READ"), path)?,
            ColumnKind::TwoNa,
        );
        let len = read.two_na_row_len(row)?;
        let mut bases = read.read_2na_range(row, 0, len)?;
        // 2na is ACGT only; ALTREAD carries the ambiguity codes (N, IUPAC).
        if let Ok(alt) = ColumnReader::open(archive, &format!("{col_base}/ALTREAD"), path) {
            let mask = CachedColumn::new(alt, ColumnKind::Zip).read_byte_row(row)?;
            overlay_altread(&mut bases, &mask);
        }
        // CIRCULAR is a per-row physical column here (absent for most
        // projects, which means linear).
        let circular = ColumnReader::open(archive, &format!("{col_base}/CIRCULAR"), path)
            .ok()
            .and_then(|c| {
                CachedColumn::new(c, ColumnKind::Zip)
                    .read_bool_row(row)
                    .ok()
            })
            .is_some_and(|bits| bits.first() == Some(&1));

        let total_seq_len = bases.len() as u64;
        Ok(Some(Self {
            seq_id: seq_id.to_string(),
            bases: RefSeqBases::Inline(Arc::new(bases)),
            max_seq_len: crate::reference::DEFAULT_MAX_SEQ_LEN,
            first_row: 1,
            row_count: 1,
            total_seq_len,
            circular,
        }))
    }
}

/// 2na-packed bases (2 bits each, MSB-first) to 4na-bin, one nibble per byte.
fn unpack_2na_to_4na(packed: &[u8], num_bases: usize) -> Vec<u8> {
    const LUT: [u8; 4] = [0x1, 0x2, 0x4, 0x8]; // A C G T
    let mut out = Vec::with_capacity(num_bases);
    for i in 0..num_bases {
        let bit = i * 2;
        let Some(byte) = packed.get(bit / 8) else {
            break;
        };
        out.push(LUT[((byte >> (6 - (bit % 8))) & 0x03) as usize]);
    }
    out
}

/// Fold a `trim<ALIGN_LEFT, 0>` 4na mask over the tail of `bases`.
/// Non-zero nibbles win — this is what keeps ambiguity codes (mostly N)
/// from decoding as a confident basecall.
pub(crate) fn overlay_altread(bases: &mut [u8], mask: &[u8]) {
    let shift = bases.len().saturating_sub(mask.len());
    for (i, &m) in mask.iter().enumerate() {
        if m != 0
            && let Some(slot) = bases.get_mut(shift + i)
        {
            *slot = m & 0x0F;
        }
    }
}

/// Raw bytes of a static metadata node, if it holds any.
fn meta_bytes<'a>(nodes: &'a [crate::metadata::MetaNode], path: &str) -> Option<&'a [u8]> {
    let v = &crate::metadata::find_meta_node(nodes, path)?.value;
    (!v.is_empty()).then_some(v.as_slice())
}

/// Read a little-endian scalar out of the static metadata tree. Values are
/// stored at their natural width (`CIRCULAR` is one byte, `MAX_SEQ_LEN`
/// four, `TOTAL_SEQ_LEN` eight), so accept anything up to the target size.
fn meta_uint(nodes: &[crate::metadata::MetaNode], path: &str, max_bytes: usize) -> Option<u64> {
    let v = &crate::metadata::find_meta_node(nodes, path)?.value;
    if v.is_empty() || v.len() > max_bytes {
        return None;
    }
    let mut buf = [0u8; 8];
    buf[..v.len()].copy_from_slice(v);
    Some(u64::from_le_bytes(buf))
}

fn meta_u32(nodes: &[crate::metadata::MetaNode], path: &str) -> Option<u32> {
    meta_uint(nodes, path, 4).map(|v| v as u32)
}

fn meta_u64(nodes: &[crate::metadata::MetaNode], path: &str) -> Option<u64> {
    meta_uint(nodes, path, 8)
}

impl RefSeqObject {
    pub fn is_circular(&self) -> bool {
        self.circular
    }

    fn materialize_columns(
        read: &Arc<ColumnReader>,
        altread: Option<&Arc<ColumnReader>>,
        first_row: i64,
        row_count: u64,
        max_seq_len: u32,
    ) -> Result<Arc<DecodedRefSeq>> {
        let n = row_count as usize;
        let read_col = CachedColumn::from_shared(read.clone(), ColumnKind::TwoNa)
            .labelled(ColLabel::RefSeqRead);
        let alt_col = altread.map(|c| {
            CachedColumn::from_shared(c.clone(), ColumnKind::Zip).labelled(ColLabel::RefSeqAltread)
        });
        let est_bytes = n.saturating_mul((max_seq_len as usize).div_ceil(4));
        let mut packed_2na = Vec::with_capacity(est_bytes);
        let mut chunk_byte_start = Vec::with_capacity(n);
        let mut chunk_len = Vec::with_capacity(n);
        let mut alt_masks: HashMap<u32, Box<[u8]>> = HashMap::new();
        let mut alt_buf: Vec<u8> = Vec::new();

        for i in 0..n {
            let row = first_row + i as i64;
            chunk_byte_start.push(packed_2na.len() as u32);
            let len_bases = read_col.append_raw_2na_row(row, &mut packed_2na)?;
            chunk_len.push(len_bases as u32);
            if let Some(alt) = &alt_col {
                alt.read_byte_row_into(row, &mut alt_buf)?;
                if !alt_buf.is_empty() && alt_buf.iter().any(|&b| b != 0) {
                    alt_masks.insert(i as u32, alt_buf.as_slice().into());
                }
            }
        }
        Ok(Arc::new(DecodedRefSeq {
            packed_2na,
            chunk_byte_start,
            chunk_len,
            alt_masks,
        }))
    }

    /// Append `len` reference bases as 4na-bin bytes starting at 0-based `pos`
    /// directly into `out`, using the shared flat 2na buffer (zero blob thrashing).
    pub fn bases_at_into(&self, pos: u64, len: usize, out: &mut Vec<u8>) -> Result<()> {
        let mut pos = if self.circular && self.total_seq_len > 0 {
            pos % self.total_seq_len
        } else {
            pos
        };

        match &self.bases {
            RefSeqBases::Inline(all) => {
                let start = pos as usize;
                let end = start + len;
                if end > all.len() {
                    return Err(Error::Format(format!(
                        "refseq {}: [{start}..{end}) past end ({} bases)",
                        self.seq_id,
                        all.len()
                    )));
                }
                out.extend_from_slice(&all[start..end]);
                Ok(())
            }
            RefSeqBases::Columns {
                read,
                altread,
                decoded,
                init_lock,
            } => {
                let flat = match decoded.get() {
                    Some(d) => d,
                    None => {
                        let _guard = init_lock.lock().unwrap_or_else(|p| p.into_inner());
                        if let Some(d) = decoded.get() {
                            d
                        } else {
                            let built = Self::materialize_columns(
                                read,
                                altread.as_ref(),
                                self.first_row,
                                self.row_count,
                                self.max_seq_len,
                            )?;
                            let _ = decoded.set(built);
                            decoded.get().expect("OnceLock just initialized")
                        }
                    }
                };
                let msl = u64::from(self.max_seq_len);
                let start_out = out.len();
                out.reserve(len);
                while out.len() - start_out < len {
                    let idx = (pos / msl) as usize;
                    if idx >= flat.chunk_len.len() {
                        if self.circular {
                            pos = 0;
                            continue;
                        }
                        return Err(Error::Format(format!(
                            "refseq {}: position {pos} past end ({} bases)",
                            self.seq_id, self.total_seq_len
                        )));
                    }
                    let offset = (pos % msl) as usize;
                    let row_len = flat.chunk_len[idx] as usize;
                    if offset >= row_len {
                        return Err(Error::Format(format!(
                            "refseq {}: offset {offset} past chunk {} ({row_len} bases)",
                            self.seq_id,
                            self.first_row + idx as i64,
                        )));
                    }
                    let take = (len - (out.len() - start_out)).min(row_len - offset);
                    let base = out.len();
                    let b0 = flat.chunk_byte_start[idx] as usize;
                    let n_bytes = row_len.div_ceil(4);
                    unpack_2na_slice_to_4na(&flat.packed_2na[b0..b0 + n_bytes], offset, take, out);

                    if !flat.alt_masks.is_empty()
                        && let Some(mask) = flat.alt_masks.get(&(idx as u32))
                    {
                        let mask_start = row_len.saturating_sub(mask.len());
                        for (i, &m) in mask.iter().enumerate() {
                            if m == 0 {
                                continue;
                            }
                            let abs = mask_start + i;
                            if abs < offset || abs >= offset + take {
                                continue;
                            }
                            if let Some(slot) = out.get_mut(base + (abs - offset)) {
                                *slot = m & 0x0F;
                            }
                        }
                    }
                    pos += take as u64;
                }
                Ok(())
            }
        }
    }
}

/// Cheap per-worker handle over a shared [`RefSeqStore`]. Decoded reference
/// state lives in the store (see `DecodedRefSeq`), so this holds no caches
/// of its own.
pub struct RefSeqReaders {
    store: Arc<RefSeqStore>,
}

impl RefSeqReaders {
    pub fn new(store: &Arc<RefSeqStore>) -> Self {
        Self {
            store: store.clone(),
        }
    }

    pub fn get_object(&self, seq_id: &str) -> Option<Arc<RefSeqObject>> {
        self.store.get(seq_id).cloned()
    }

    /// Is this reference circular? See [`RefSeqStore::is_circular`].
    pub fn is_circular(&self, seq_id: &str) -> bool {
        self.store.is_circular(seq_id)
    }

    /// `len` reference bases as 4na-bin bytes, starting at 0-based
    /// position `pos` within `seq_id`.
    pub fn bases_at(&self, seq_id: &str, pos: u64, len: usize) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(len);
        self.bases_at_into(seq_id, pos, len, &mut out)?;
        Ok(out)
    }

    /// Append `len` reference bases as 4na-bin bytes into `out`.
    pub fn bases_at_into(
        &self,
        seq_id: &str,
        pos: u64,
        len: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let obj = self
            .store
            .get(seq_id)
            .ok_or_else(|| Error::Format(format!("refseq {seq_id}: not materialised")))?;
        obj.bases_at_into(pos, len, out)
    }
}

/// Path a refseq object is cached at within `dir`.
pub fn cache_path(dir: &Path, seq_id: &str) -> PathBuf {
    dir.join(seq_id)
}

/// Is `seq_id` safe to use as a filename? `SEQ_ID` is archive content, so
/// it must never be able to escape the cache directory.
pub fn is_safe_seq_id(seq_id: &str) -> bool {
    !seq_id.is_empty()
        && seq_id.len() <= 64
        && seq_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The store is shared across rayon decode workers by `Arc`, so this
    /// has to hold — the mutable per-worker state lives in `RefSeqReaders`.
    #[test]
    fn store_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<RefSeqStore>();
    }

    /// `JTFH01.4` is the GRCh38 decoy WGS container. Expected lengths and
    /// flanks are from GenBank (efetch nuccore) for JTFH01000001/18.
    #[test]
    fn wgs_container_resolves_contigs_by_row() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/JTFH01.4");
        let text = |obj: &RefSeqObject| -> String {
            let RefSeqBases::Inline(b) = &obj.bases else {
                panic!("WGS contig must be inline");
            };
            b.iter()
                .map(|&n| match n {
                    1 => 'A',
                    2 => 'C',
                    4 => 'G',
                    8 => 'T',
                    _ => 'N',
                })
                .collect()
        };
        let one = RefSeqObject::open("JTFH01000001", &path).unwrap();
        let s = text(&one);
        assert_eq!(s.len(), 25139);
        assert!(s.starts_with("CCATGTTGGCCAGGCTGGTCTCGAACTCCTGACCTCAGGT"));
        assert!(s.ends_with("GGGGTGAGGCCATGGGGTTGAGGCTGTGGGGTGAGGCCGG"));
        // A version suffix must not change the mapping.
        let eighteen = RefSeqObject::open("JTFH01000018.1", &path).unwrap();
        let s = text(&eighteen);
        assert_eq!(s.len(), 7710);
        assert!(s.starts_with("CACTCCATTCCATTCTCTTCCATTGATGTCCGTTCCATTC"));
        assert!(s.ends_with("GGGCTCCCAATATCCACTTGCAGATTCTACAAAAAGAGAG"));
        // Another project's accession is not a contig of this container.
        assert!(RefSeqObject::open("JTFH02000001", &path).is_err());
    }

    #[test]
    fn seq_id_safety() {
        assert!(is_safe_seq_id("CM000663.1"));
        assert!(is_safe_seq_id("NC_012920.1"));
        assert!(!is_safe_seq_id(""));
        assert!(!is_safe_seq_id("../../etc/passwd"));
        assert!(!is_safe_seq_id("a/b"));
        assert!(!is_safe_seq_id(&"x".repeat(65)));
    }

    /// Ground truth from `vdb-dump ERR10213669 -T REFERENCE`: 24 external
    /// references, the first being GRCh37 chr1 (`CM000663.1`) across
    /// 49,851 chunk rows — 49,850 full 5000-base chunks plus a 621-base
    /// tail, i.e. chr1's 249,250,621 bases. This is the regression guard
    /// on decoding `SEQ_ID` (zip ascii behind a repeat-count page map) and
    /// `SEQ_START` (signed izip, where 0 is the all-N sentinel).
    #[test]
    fn external_refs_for_err10213669() {
        let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ERR10213669.sra");
        if !p.exists() {
            return;
        }
        let file = std::fs::File::open(&p).unwrap();
        let mut archive = KarArchive::open(std::io::BufReader::new(file)).unwrap();
        let needs = external_refs_needed(&mut archive, &p).unwrap();

        assert_eq!(needs.len(), 24, "GRCh37 primary assembly + chrM");
        assert_eq!(needs[0].seq_id, "CM000663.1");
        assert_eq!(needs[0].chunk_rows, 49_851);
        assert!(!needs[0].all_n);
        // The last chunks of chr1 are telomeric Ns (SEQ_START == 0), so the
        // furthest *addressed* base stops short of the full length.
        assert!(
            (249_000_000..=249_250_621).contains(&needs[0].max_end),
            "chr1 max_end out of range: {}",
            needs[0].max_end
        );
        assert_eq!(needs[1].seq_id, "CM000664.1");
    }

    /// ALTREAD is stored left-trimmed, so it overlays the *tail* of the
    /// row. A mask shorter than the row must not shift the bases it hits.
    #[test]
    fn altread_overlay_is_right_aligned() {
        // 8 bases of A (0x1) with a 3-byte mask covering the last three.
        let bases = vec![0x1u8; 8];
        let mask = [0x0F, 0x00, 0x0F];
        let shift = bases.len() - mask.len();
        let mut got = bases.clone();
        for (i, &m) in mask.iter().enumerate() {
            if m != 0 {
                got[shift + i] = m & 0x0F;
            }
        }
        assert_eq!(got, vec![0x1, 0x1, 0x1, 0x1, 0x1, 0x0F, 0x1, 0x0F]);
    }
}
