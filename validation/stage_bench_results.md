# Stage split on large runs (#268)

Measured 2026-12-24 at 70e533f with `stage_bench.sh`; per-run rows are in
`stage_bench_results.tsv`.

Setup: compute18 (Xeon Gold 6240R), 8 hardware threads on 4 physical cores,
`-t 8`, gnu release build (glibc malloc; shipped musl binaries use mimalloc),
input and output on node-local `/tmp`. Other jobs shared the node
(1-minute load 16-54 on 96 threads).

## Runs

| class | accession | size GiB | spots | layout |
|---|---|---|---|---|
| PacBio HiFi (Revio), no skey names | SRR40797862 | 3.9 | 0.56 M | single |
| PacBio HiFi (Revio), skey names | ERR15489970 | 3.8 | 0.72 M | single |
| ONT (PromethION), no skey names | DRR1098838 | 5.1 | 0.29 M | single |
| ONT (PromethION), skey names | SRR40806721 | 4.8 | 0.29 M | single |
| NovaSeq X Plus | SRR41869922 | 4.1 | 55.3 M | paired 2x150 |
| Ultima UG 100 | SRR42311460 | 6.5 | 58.5 M | single |
| aligned cSRA (HiSeq 2000, GM12878) | SRR622461 | 4.9 | 92.5 M | paired 2x101 |

## Wall time (s, median)

`decode` is `fastq -Z >/dev/null` (includes FASTQ formatting), `plain` is
`--no-gzip` to files, `gzip` is the default. The stages are pipelined, so
compression cost is `gzip - decode` and write cost is `plain - decode`; they do
not add up to a total. `fetch` is one S3 download with MD5 check.

| accession | fetch | decode | gzip | plain | limiting step, gzip | limiting step, plain |
|---|---|---|---|---|---|---|
| SRR40797862 | 11.3 | 6.2 | 30.3 | 60.2 (48-75) | compression | disk write |
| ERR15489970 | 12.8 | 5.5 | 29.0 | - | compression | - |
| DRR1098838 | 14.1 | 5.3 | 25.8 | 20.3 (20-28) | compression | disk write |
| SRR40806721 | 14.0 | 5.4 | 25.6 | - | compression | - |
| SRR41869922 | 12.2 | 12.7 | 51.3 | 144 (141-193) | compression | disk write |
| SRR42311460 | 26.9 | 11.1 | 55.5 | 91 (82-103) | compression | disk write |
| SRR622461 | 18.4 | 422 | 473 | 494 (475-514) | decode | decode |

## CPU seconds by thread role, gzip run

| accession | decode | compress | writer | cores busy (of 8) | compress share |
|---|---|---|---|---|---|
| SRR40797862 | 45 | 181 | 8 | 7.8 | 77% |
| ERR15489970 | 36 | 180 | 8 | 7.7 | 80% |
| DRR1098838 | 37 | 154 | 7 | 7.7 | 78% |
| SRR40806721 | 38 | 154 | 6 | 7.8 | 78% |
| SRR41869922 | 86 | 297 | 16 | 7.8 | 74% |
| SRR42311460 | 90 | 324 | 14 | 7.7 | 76% |
| SRR622461 | 3113 | 359 | 18 | 7.4 | 10% |

## Reading the numbers

- **Unaligned runs, gzip:** all CPUs are busy and about three quarters of the
  time goes to compression. Gzip output takes 4-5x as long as decode alone.
- **Unaligned runs, plain:** the writer thread sits in uninterruptible sleep
  64-81% of the run; local disk took roughly 350 MB/s on the larger outputs.
  This is a property of this disk, not of sracha.
- **Aligned cSRA:** decode takes about 89% of CPU in the gzip run and is the
  limit with or without gzip. It is about 8x slower per base than the unaligned
  NovaSeq X run (18.7 Gbases in 422 s against 16.6 Gbases in 12.7 s).
- **Fetch** (11-27 s, one sample each, network dependent) was shorter than the
  gzip conversion in every case. A single-accession `get` runs the two in turn.

## cSRA writer idle (#262)

SRR622461, two repeats. "Idle" is the share of 100 ms samples in which the
decode threads together used less than half a core.

| variant | wall s | decode idle | cores busy |
|---|---|---|---|
| decode (`/dev/null`) | 422, 422 | 0.00, 0.00 | 7.4 |
| plain | 475, 514 | 0.10, 0.17 | 6.6, 6.1 |
| gzip | 474, 473 | 0.08, 0.08 | 7.4 |

The idle time exists and appears only when output goes to files. For plain
output it accounts for about the whole 53-92 s (11-18%) over decode alone. For
gzip the 51 s increase is also what the added compression CPU would cost on
saturated cores, so overlapping decode with writing would recover less than the
8% idle share there. A faster decode or more cores would likely raise the share;
that was not measured.

## skey spot names (#267)

`nonames` uses a defline without `$sn`, which skips `load_skey_spot_names`.

| accession | reads | decode s, names / no names | peak anonymous MiB, names / no names |
|---|---|---|---|
| SRR40806721 (ONT) | 289 k | 5.4 / 5.1 | 649 / 422 |
| ERR15489970 (HiFi) | 719 k | 5.5 / 4.6 | 752 / 453 |

First output appears 0.1-0.3 s later with names. The wall-time difference is
6% (ONT) and 16% (HiFi) of a decode to `/dev/null`, and about 3% or less of the gzip
conversion (26-29 s). Peak RSS (4-7 GiB) is dominated by the mapped `.sra`, so
the extra 0.2-0.3 GiB of heap matters little there.

## Noise

Three repeats per variant (two for SRR622461). Spread was under 7% for `gzip`
and `decode`, up to 60% for `plain` (disk writeback). The load on the node was
high and variable, so compare variants within a run, not absolute seconds with
other machines. Paired runs use `--split interleaved` for `decode`.

## Not measured

zstd, other thread counts, more physical cores, faster or networked storage,
cold page cache, the musl/mimalloc release build, `--prefer-ena`, the
overlapped multi-accession `get` path, and repeated fetches.
