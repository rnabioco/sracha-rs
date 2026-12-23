//! Reconstruction primitives for reference-compressed cSRA.
//!
//! Two pure functions, transcribed from
//! `ncbi-vdb/libs/axf/{align,seq}-restore-read.c`:
//!
//! - [`align_restore_read`] — builds one aligned read in *reference
//!   orientation* from the REFERENCE span plus HAS_MISMATCH / MISMATCH /
//!   HAS_REF_OFFSET / REF_OFFSET.
//! - [`seq_restore_read`] — splices a spot's full READ together from
//!   CMP_READ (unaligned halves) and per-read alignment results, applying
//!   strand based on SEQUENCE.READ_TYPE.
//!
//! Output byte format is INSDC:4na:bin: one nibble per base in the low
//! four bits, with values 0x1=A, 0x2=C, 0x4=G, 0x8=T and combinations for
//! ambiguity codes (0xF = N). The 4na → ASCII mapping lives next to the
//! FASTQ formatter once Phase 3 wires this into the pipeline.

use crate::error::{Error, Result};

/// 4na-bin reverse-complement lookup (from `seq-restore-read.c:362-379`):
/// A↔T (1↔8), C↔G (2↔4), N↔N (15↔15), ambiguity codes map to their
/// complement bits.
pub const COMPLEMENT_4NA: [u8; 16] = [0, 8, 4, 12, 2, 10, 6, 14, 1, 9, 5, 13, 3, 11, 7, 15];

/// READ_TYPE bit values, verified against
/// `ncbi-vdb/interfaces/insdc/insdc.h:330-342`:
///
/// - `BIOLOGICAL` (bit 0 = `0x01`): biological vs technical read; technical
///   reads are `0`.
/// - `FORWARD` (bit 1 = `0x02`): read is in forward orientation (w.r.t. the
///   sequencing template).
/// - `REVERSE` (bit 2 = `0x04`): read is reverse-complemented.
///
/// `seq_restore_read` consults only `FORWARD` and `REVERSE` (C source at
/// `seq-restore-read.c:531-546`); `BIOLOGICAL` is a FASTQ-formatting hint.
pub const SRA_READ_TYPE_BIOLOGICAL: u8 = 0x01;
pub const SRA_READ_TYPE_FORWARD: u8 = 0x02;
pub const SRA_READ_TYPE_REVERSE: u8 = 0x04;

/// Build the aligned read's bases in reference orientation.
///
/// Transcribed from `libs/axf/align-restore-read.c:45-135`. Inputs are
/// already decoded into byte-per-element buffers by `AlignmentCursor`:
///
/// - `ref_read`: 4na-bin reference bases covering the alignment's span
///   (fetched via `ReferenceCursor::fetch_span`).
/// - `has_mismatch`: `0` or `1` per base of the output read; length =
///   `read_len`.
/// - `mismatch`: 4na-bin bases for the `has_mismatch == 1` positions
///   only, in order.
/// - `has_ref_offset`: `0` or `1` per base of the output read; length =
///   `read_len`. A `1` signals that the reference cursor jumps by
///   `ref_offset[roi]` before consuming the next base (positive jumps
///   skip reference bases for an insertion; negative jumps rewind for a
///   deletion).
/// - `ref_offset`: signed jump amounts, in order, one per
///   `has_ref_offset == 1` position.
/// - `read_len`: the alignment's read length (= length of HAS_MISMATCH).
///
/// Returns a fresh `Vec<u8>` of length `read_len` in 4na-bin form.
pub fn align_restore_read(
    ref_read: &[u8],
    has_mismatch: &[u8],
    mismatch: &[u8],
    has_ref_offset: &[u8],
    ref_offset: &[i32],
    read_len: usize,
) -> Result<Vec<u8>> {
    let mut out = vec![0u8; read_len];
    align_restore_read_into(
        ref_read,
        has_mismatch,
        mismatch,
        has_ref_offset,
        ref_offset,
        &mut out,
    )?;
    Ok(out)
}

/// [`align_restore_read`] writing directly into a pre-sized `out` slice
/// (length `read_len`), avoiding per-read heap allocation.
pub fn align_restore_read_into(
    ref_read: &[u8],
    has_mismatch: &[u8],
    mismatch: &[u8],
    has_ref_offset: &[u8],
    ref_offset: &[i32],
    out: &mut [u8],
) -> Result<()> {
    let read_len = out.len();
    if has_mismatch.len() != read_len || has_ref_offset.len() != read_len {
        return Err(Error::Format(format!(
            "align_restore_read: length mismatch — read_len={read_len}, \
             has_mismatch.len={}, has_ref_offset.len={}",
            has_mismatch.len(),
            has_ref_offset.len(),
        )));
    }
    let mut mmi = 0usize; // mismatch read cursor
    let mut roi = 0usize; // ref_offset read cursor
    let mut rri: i64 = 0; // reference read cursor (signed — ref_offset may rewind)
    let mut bi: i64 = 0;

    let mut di = 0usize;
    while di < read_len {
        if di + 8 <= read_len && rri >= 0 {
            let r = rri as usize;
            let flags = u64::from_ne_bytes(has_mismatch[di..di + 8].try_into().unwrap())
                | u64::from_ne_bytes(has_ref_offset[di..di + 8].try_into().unwrap());
            if flags == 0 && r + 8 <= ref_read.len() {
                out[di..di + 8].copy_from_slice(&ref_read[r..r + 8]);
                di += 8;
                rri += 8;
                bi += 8;
                continue;
            }
        }

        if has_ref_offset[di] != 0 && bi >= 0 {
            let off = *ref_offset.get(roi).ok_or_else(|| {
                Error::Format(format!(
                    "align_restore_read: ref_offset cursor {roi} past array of {}",
                    ref_offset.len()
                ))
            })?;
            bi = off as i64;
            rri += bi;
            roi += 1;
        }

        if has_mismatch[di] != 0 {
            let m = *mismatch.get(mmi).ok_or_else(|| {
                Error::Format(format!(
                    "align_restore_read: mismatch cursor {mmi} past array of {}",
                    mismatch.len()
                ))
            })?;
            out[di] = m;
            mmi += 1;
        } else {
            if rri < 0 || rri as usize >= ref_read.len() {
                return Err(Error::Format(format!(
                    "align_restore_read: ref cursor {rri} outside ref_read ({})",
                    ref_read.len()
                )));
            }
            out[di] = ref_read[rri as usize];
        }

        rri += 1;
        bi += 1;
        di += 1;
    }
    Ok(())
}

/// Ungapped specialisation of [`align_restore_read_into`]: no `REF_OFFSET`
/// entries, so base `i` of the read is reference base `i` unless
/// `has_mismatch[i]` replaces it from `mismatch`.
///
/// `ref_read` may be shorter than `out` (a read overhanging the end of a
/// linear reference); that is only an error when a base past the end of
/// `ref_read` is *not* supplied by `mismatch`, matching the general path.
/// `has_mismatch` may be empty when `mismatch` is empty.
pub fn align_restore_ungapped_into(
    ref_read: &[u8],
    has_mismatch: &[u8],
    mismatch: &[u8],
    out: &mut [u8],
) -> Result<()> {
    let n = out.len();
    let avail = ref_read.len().min(n);
    out[..avail].copy_from_slice(&ref_read[..avail]);
    if mismatch.is_empty() {
        if avail < n {
            return Err(Error::Format(format!(
                "align_restore_read: ref cursor {avail} outside ref_read ({})",
                ref_read.len()
            )));
        }
        return Ok(());
    }
    if has_mismatch.len() != n {
        return Err(Error::Format(format!(
            "align_restore_read: length mismatch — read_len={n}, has_mismatch.len={}",
            has_mismatch.len()
        )));
    }
    let mut mmi = 0usize;
    for (di, &flag) in has_mismatch.iter().enumerate() {
        if flag != 0 {
            out[di] = *mismatch.get(mmi).ok_or_else(|| {
                Error::Format(format!(
                    "align_restore_read: mismatch cursor {mmi} past array of {}",
                    mismatch.len()
                ))
            })?;
            mmi += 1;
        } else if di >= avail {
            return Err(Error::Format(format!(
                "align_restore_read: ref cursor {di} outside ref_read ({})",
                ref_read.len()
            )));
        }
    }
    Ok(())
}

/// Reverse-complement a 4na-bin read in place.
pub fn reverse_complement_4na(bases: &mut [u8]) {
    bases.reverse();
    for b in bases.iter_mut() {
        *b = COMPLEMENT_4NA[(*b & 0x0F) as usize];
    }
}

/// Convert a 4na-bin slice to ASCII IUPAC characters (A/C/G/T plus
/// ambiguity codes; `N` for anything outside the standard 15-value
/// range, including the 0-nibble "gap").
pub fn fourna_to_ascii(bases: &[u8]) -> Vec<u8> {
    bases
        .iter()
        .map(|&b| FOURNA_ASCII[(b & 0x0F) as usize])
        .collect()
}

/// Indexed by low 4 bits. 0x0 = gap (we emit 'N' rather than '-' to
/// keep FASTQ callers happy). This is the same mapping vdb-dump uses.
const FOURNA_ASCII: [u8; 16] = *b"NACMGRSVTWYHKDBN";

/// [`fourna_to_ascii`], rewriting `bases` in place.
pub fn fourna_to_ascii_in_place(bases: &mut [u8]) {
    for b in bases {
        *b = FOURNA_ASCII[(*b & 0x0F) as usize];
    }
}

/// Splice a full SEQUENCE spot's bases together from per-read alignment
/// lookups plus the spot's CMP_READ (unaligned halves).
///
/// Transcribed from `ncbi-vdb/libs/axf/seq-restore-read.c:454-574`.
///
/// Inputs are per-spot arrays of length `num_reads` (= SEQUENCE.NREADS):
/// - `cmp_rd`: 4na-bin bases for the unaligned halves of this spot,
///   stored contiguously in read order. Consumed sequentially as the
///   splice walks reads where `align_ids[i] == 0`.
/// - `align_ids`: PRIMARY_ALIGNMENT row ids, one per read. `0` means
///   the read is unaligned and bases live in `cmp_rd`.
/// - `read_lens`: final length in bases of each read in the output.
/// - `read_types`: per-read bitfield. Only `SRA_READ_TYPE_FORWARD`
///   (`0x01`) and `SRA_READ_TYPE_REVERSE` (`0x02`) matter for strand;
///   higher bits are FASTQ formatting flags and are ignored here.
/// - `fetch_aligned`: closure that, given an alignment row id, returns
///   the 4na-bin bases in *reference orientation* (what
///   `align_restore_read` produces). Length must equal the
///   corresponding `read_lens[i]`; mismatch is an error. The closure is
///   a callback so the caller controls caching of PRIMARY_ALIGNMENT /
///   REFERENCE blob reads.
///
/// Strand handling follows C source lines 531-546: a read with
/// `READ_TYPE & FORWARD` copies aligned bases as-is; a read with
/// `READ_TYPE & REVERSE` reverses and complements them before copying.
/// Either neither or both unset is an error (bam-load always sets
/// exactly one).
///
/// Returns a fresh `Vec<u8>` of total length `sum(read_lens)` in 4na-bin.
pub fn seq_restore_read(
    cmp_rd: &[u8],
    align_ids: &[i64],
    read_lens: &[u32],
    read_types: &[u8],
    fetch_aligned: impl FnMut(i64) -> Result<Vec<u8>>,
) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    seq_restore_read_into(
        cmp_rd,
        align_ids,
        read_lens,
        read_types,
        fetch_aligned,
        &mut out,
    )?;
    Ok(out)
}

/// [`seq_restore_read`] into a caller-owned buffer (cleared first), so a
/// per-spot loop reuses one allocation.
pub fn seq_restore_read_into(
    cmp_rd: &[u8],
    align_ids: &[i64],
    read_lens: &[u32],
    read_types: &[u8],
    mut fetch_aligned: impl FnMut(i64) -> Result<Vec<u8>>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let num_reads = align_ids.len();
    if read_lens.len() != num_reads || read_types.len() != num_reads {
        return Err(Error::Format(format!(
            "seq_restore_read: inconsistent per-read arrays — \
             align_ids.len={num_reads}, read_lens.len={}, read_types.len={}",
            read_lens.len(),
            read_types.len(),
        )));
    }

    let total: usize = read_lens.iter().map(|&n| n as usize).sum();
    out.clear();
    out.reserve(total);
    let mut cmp_cursor = 0usize;

    for i in 0..num_reads {
        let len = read_lens[i] as usize;
        if align_ids[i] > 0 {
            let aligned = fetch_aligned(align_ids[i])?;
            if aligned.len() != len {
                return Err(Error::Format(format!(
                    "seq_restore_read: alignment {} returned {} bases, expected {}",
                    align_ids[i],
                    aligned.len(),
                    len
                )));
            }
            let rt = read_types[i];
            if rt & SRA_READ_TYPE_FORWARD != 0 {
                out.extend_from_slice(&aligned);
            } else if rt & SRA_READ_TYPE_REVERSE != 0 {
                // Reverse order AND complement each nibble.
                for j in (0..len).rev() {
                    out.push(COMPLEMENT_4NA[(aligned[j] & 0x0F) as usize]);
                }
            } else {
                return Err(Error::Format(format!(
                    "seq_restore_read: read {i} has READ_TYPE={rt:#x} without FORWARD or REVERSE bit"
                )));
            }
        } else {
            // Unaligned: consume len bases from cmp_rd.
            let end = cmp_cursor + len;
            if end > cmp_rd.len() {
                return Err(Error::Format(format!(
                    "seq_restore_read: read {i} wants {len} unaligned bases at offset {cmp_cursor}, cmp_rd has {}",
                    cmp_rd.len()
                )));
            }
            out.extend_from_slice(&cmp_rd[cmp_cursor..end]);
            cmp_cursor = end;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The original one-base-at-a-time implementation, kept as the oracle
    /// for the block-copy fast path.
    fn align_restore_read_scalar(
        ref_read: &[u8],
        has_mismatch: &[u8],
        mismatch: &[u8],
        has_ref_offset: &[u8],
        ref_offset: &[i32],
        read_len: usize,
    ) -> Result<Vec<u8>> {
        let mut out = vec![0u8; read_len];
        let (mut mmi, mut roi, mut rri, mut bi) = (0usize, 0usize, 0i64, 0i64);
        for di in 0..read_len {
            if has_ref_offset[di] != 0 && bi >= 0 {
                let off = *ref_offset
                    .get(roi)
                    .ok_or_else(|| Error::Format("ref_offset".into()))?;
                bi = off as i64;
                rri += bi;
                roi += 1;
            }
            if has_mismatch[di] != 0 {
                out[di] = *mismatch
                    .get(mmi)
                    .ok_or_else(|| Error::Format("mismatch".into()))?;
                mmi += 1;
            } else {
                if rri < 0 || rri as usize >= ref_read.len() {
                    return Err(Error::Format("ref cursor".into()));
                }
                out[di] = ref_read[rri as usize];
            }
            rri += 1;
            bi += 1;
        }
        Ok(out)
    }

    /// Tiny deterministic PRNG so the equivalence test needs no dependency.
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }
    }

    #[test]
    fn ungapped_matches_general_path_including_short_refs() {
        let mut rng = Lcg(0xa11e);
        let (mut oks, mut errs) = (0, 0);
        for case in 0..4000 {
            let read_len = (rng.next() % 60) as usize + 1;
            // Reference shorter than, equal to, or longer than the read.
            let ref_len = (read_len + (rng.next() % 9) as usize).saturating_sub(4);
            let ref_read: Vec<u8> = (0..ref_len).map(|_| 1u8 << (rng.next() % 4)).collect();
            let p_mm = [0, 5, 60][(case % 3) as usize];
            let flags: Vec<u8> = (0..read_len)
                .map(|_| u8::from(rng.next() % 100 < p_mm))
                .collect();
            let n_mm = flags.iter().filter(|&&b| b != 0).count();
            let mismatch: Vec<u8> = (0..n_mm).map(|_| 1u8 << (rng.next() % 4)).collect();
            let zeros = vec![0u8; read_len];
            let general = align_restore_read(&ref_read, &flags, &mismatch, &zeros, &[], read_len);
            // The batch path passes an empty `has_mismatch` when there are
            // no mismatches at all.
            let hm: &[u8] = if mismatch.is_empty() { &[] } else { &flags };
            let mut fast = vec![0u8; read_len];
            let fast_res = align_restore_ungapped_into(&ref_read, hm, &mismatch, &mut fast);
            match (general, fast_res) {
                (Ok(g), Ok(())) => {
                    assert_eq!(g, fast, "case {case}");
                    oks += 1;
                }
                (Err(_), Err(_)) => errs += 1,
                (g, f) => panic!("case {case}: general={g:?} ungapped={f:?}"),
            }
        }
        assert!(oks > 0 && errs > 0, "test must exercise both outcomes");
    }

    #[test]
    fn ungapped_overhang_covered_by_mismatches_succeeds() {
        // Read of 4 over a 2-base reference; bases 2 and 3 are mismatches.
        let mut out = [0u8; 4];
        align_restore_ungapped_into(&[1, 2], &[0, 0, 1, 1], &[4, 8], &mut out).unwrap();
        assert_eq!(out, [1, 2, 4, 8]);
        // Same overhang with base 3 taken from the (absent) reference fails.
        let mut out = [0u8; 4];
        assert!(align_restore_ungapped_into(&[1, 2], &[0, 0, 1, 0], &[4], &mut out).is_err());
    }

    #[test]
    fn block_copy_matches_scalar_on_random_inputs() {
        let mut rng = Lcg(0x5eed);
        for case in 0..4000 {
            let read_len = (rng.next() % 220) as usize;
            let ref_len = read_len + (rng.next() % 12) as usize;
            let ref_read: Vec<u8> = (0..ref_len).map(|_| 1u8 << (rng.next() % 4)).collect();
            // Vary flag density so both the fast path and the scalar path run.
            let p_mm = [0, 2, 20][(case % 3) as usize];
            let p_ro = [0, 1, 10][((case / 3) % 3) as usize];
            let has_mismatch: Vec<u8> = (0..read_len)
                .map(|_| u8::from(rng.next() % 100 < p_mm))
                .collect();
            let has_ref_offset: Vec<u8> = (0..read_len)
                .map(|_| u8::from(rng.next() % 100 < p_ro))
                .collect();
            let n_mm = has_mismatch.iter().filter(|&&b| b != 0).count();
            let n_ro = has_ref_offset.iter().filter(|&&b| b != 0).count();
            let mismatch: Vec<u8> = (0..n_mm).map(|_| 1u8 << (rng.next() % 4)).collect();
            let ref_offset: Vec<i32> = (0..n_ro).map(|_| (rng.next() % 9) as i32 - 3).collect();
            let fast = align_restore_read(
                &ref_read,
                &has_mismatch,
                &mismatch,
                &has_ref_offset,
                &ref_offset,
                read_len,
            );
            let slow = align_restore_read_scalar(
                &ref_read,
                &has_mismatch,
                &mismatch,
                &has_ref_offset,
                &ref_offset,
                read_len,
            );
            match (fast, slow) {
                (Ok(a), Ok(b)) => assert_eq!(a, b, "case {case}"),
                (Err(_), Err(_)) => {}
                (a, b) => panic!("case {case}: fast={a:?} slow={b:?}"),
            }
        }
    }

    /// A BAM `B` (back-up) operation sets one negative REF_OFFSET but
    /// flags every base it rewinds over in HAS_REF_OFFSET. Only the first
    /// of those flags consumes an offset; the rest are part of the same
    /// back-up (`bi >= 0` guard, align-restore-read.c:101). Consuming one
    /// per flag reads past the end of REF_OFFSET and over-advances the
    /// reference cursor.
    #[test]
    fn back_up_operation_consumes_one_ref_offset() {
        // ref = A C G T, read walks 0,1,2 then backs up 2 and re-reads 1,2,3.
        let ref_read = vec![0x1, 0x2, 0x4, 0x8];
        let has_mismatch = vec![0, 0, 0, 0, 0, 0];
        let has_ref_offset = vec![0, 0, 0, 1, 1, 0];
        let ref_offset = vec![-2];

        let out = align_restore_read(
            &ref_read,
            &has_mismatch,
            &[],
            &has_ref_offset,
            &ref_offset,
            6,
        )
        .expect("back-up must not consume a second offset");
        assert_eq!(out, vec![0x1, 0x2, 0x4, 0x2, 0x4, 0x8]);
    }

    #[test]
    fn complement_involution() {
        for i in 0u8..16 {
            let c = COMPLEMENT_4NA[i as usize];
            assert_eq!(COMPLEMENT_4NA[c as usize], i, "complement at {i}");
        }
    }

    #[test]
    fn all_match_simple_case() {
        // read_len=4, no mismatches, no indels → output == ref_read.
        let ref_read = [0x1, 0x2, 0x4, 0x8]; // A C G T
        let out = align_restore_read(&ref_read, &[0; 4], &[], &[0; 4], &[], 4).unwrap();
        assert_eq!(out, ref_read);
    }

    #[test]
    fn mismatch_overlay() {
        // read_len=4, positions 1 and 3 mismatch.
        let ref_read = [0x1, 0x2, 0x4, 0x8]; // A C G T
        // has_mismatch = 0 1 0 1 → mismatches at i=1 and i=3
        let out = align_restore_read(
            &ref_read,
            &[0, 1, 0, 1],
            &[0x4, 0x1], // G, A
            &[0; 4],
            &[],
            4,
        )
        .unwrap();
        assert_eq!(out, [0x1, 0x4, 0x4, 0x1]); // A G G A
    }

    #[test]
    fn seq_splice_all_unaligned() {
        // One-read spot of length 4, no alignment — bases all from cmp_rd.
        let out = seq_restore_read(
            &[0x1, 0x2, 0x4, 0x8], // ACGT
            &[0],
            &[4],
            &[SRA_READ_TYPE_FORWARD | 0x08], // BIOLOGICAL|FORWARD
            |_| panic!("fetch_aligned should not be called for unaligned read"),
        )
        .unwrap();
        assert_eq!(out, [0x1, 0x2, 0x4, 0x8]);
    }

    #[test]
    fn seq_splice_aligned_forward_pair_with_unaligned_tail() {
        // Two-read spot: read 0 aligned (forward), read 1 unaligned.
        let out = seq_restore_read(
            &[0x8, 0x1], // TA — unaligned portion for read 1
            &[42, 0],
            &[3, 2],
            &[SRA_READ_TYPE_FORWARD, SRA_READ_TYPE_FORWARD],
            |id| {
                assert_eq!(id, 42);
                Ok(vec![0x1, 0x2, 0x4]) // ACG
            },
        )
        .unwrap();
        assert_eq!(out, [0x1, 0x2, 0x4, 0x8, 0x1]); // ACG + TA
    }

    #[test]
    fn seq_splice_reverse_read_reverse_complements() {
        // Single aligned read with REVERSE bit set → RC the aligned bases.
        let out = seq_restore_read(&[], &[7], &[4], &[SRA_READ_TYPE_REVERSE], |id| {
            assert_eq!(id, 7);
            Ok(vec![0x1, 0x2, 0x4, 0x8]) // ACGT
        })
        .unwrap();
        // RC(ACGT) = ACGT (palindrome), but let's verify complement order:
        // reverse(ACGT) = TGCA, complement = ACGT. So RC(ACGT) = ACGT.
        assert_eq!(out, [0x1, 0x2, 0x4, 0x8]);
    }

    #[test]
    fn seq_splice_reverse_non_palindrome() {
        // Single aligned read, bases "AAAT" → reverse = TAAA, complement = ATTT.
        let out = seq_restore_read(
            &[],
            &[1],
            &[4],
            &[SRA_READ_TYPE_REVERSE],
            |_| Ok(vec![0x1, 0x1, 0x1, 0x8]), // AAAT
        )
        .unwrap();
        assert_eq!(out, [0x1, 0x8, 0x8, 0x8]); // ATTT
    }

    #[test]
    fn insertion_uses_mismatch_no_ref_advance() {
        // One-base insertion: positions 0..=2 match, position 1 is an
        // insertion in the read (ref cursor rewinds so the inserted base
        // doesn't consume a ref base).
        //   ref_read  = A C G
        //   read      = A X C G  where X is a mismatch-sourced inserted base
        //   has_mismatch   = 0 1 0 0
        //   has_ref_offset = 0 1 0 0   (rewind by -1 before consuming X)
        //   ref_offset     = [-1]
        //   mismatch       = [T]       // 0x8
        let ref_read = [0x1, 0x2, 0x4]; // A C G
        let out =
            align_restore_read(&ref_read, &[0, 1, 0, 0], &[0x8], &[0, 1, 0, 0], &[-1], 4).unwrap();
        assert_eq!(out, [0x1, 0x8, 0x2, 0x4]); // A T C G
    }
}
