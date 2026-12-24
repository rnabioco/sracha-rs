---
name: sracha
description: Download and convert sequencing data from SRA/ENA with sracha. Use when fetching FASTQ for SRR/ERR/DRR runs or SRX/SRP/PRJNA/SAMN accessions, checking what a run contains before downloading it, subsampling a run, inspecting a .sra file, or replacing prefetch, fasterq-dump or vdb-dump.
---

# sracha

`sracha <command> --help` is the reference for flags. This file covers the
order to do things in and the places where the obvious reading is wrong.

## 1. Look before downloading

```bash
sracha info --format json SRR28588231       # layout, read lengths/types, platform, size, title
sracha get --dry-run --dry-run-format json PRJNA675068   # every run a project resolves to
```

Status messages go to stderr, so stdout can be piped to `jq`.

- **`info` can exit 0 having printed nothing.** When an accession fails to
  resolve, the error goes only to stderr. Check that the output parses and has
  one object per run you expected, with no `error` key.
- Take read structure from `info` (`read_lengths`, `read_types`), not from
  `--dry-run`, whose `avg_read_len` is NCBI's estimate. Trust it only when
  `read_lengths_source` is `archive`.
- Sum `size_bytes` before starting. FASTQ output and the temporary `.sra` sit on
  disk together.

## 2. Choose how to get the data

| Need | Command |
|---|---|
| FASTQ, the usual case | `sracha get ACC -O dir` |
| A peek, or a subsample from the start | `sracha get ACC -X 100000 -O dir` |
| Keep the archive, convert more than once | `sracha fetch ACC -O dir`, then `sracha fastq dir/ACC.sra -O out` |
| Stream into an aligner | `sracha get ACC -Z \| bwa mem -p ref.fa -` |
| ENA's FASTQ, NCBI as fallback | `sracha get ACC --prefer-ena` |
| ENA's FASTQ or nothing | `sracha get ACC --ena-only` |

- **Technical reads are dropped by default.** For 10x and other barcoded
  libraries, `info` shows `T` entries in `read_types`; use
  `--include-technical --split split-files` to keep barcodes and UMIs.
- The default `split-3` writes `_1`/`_2` plus an unsuffixed file for spots with
  one read. A single-end run produces only the unsuffixed file, so do not
  assume `_1` exists.
- `-X` reads only the needed parts of the archive, but that data is not checked
  against the archive's MD5. `-N`/`-X` do not work on aligned (cSRA) runs.
- Output is gzip by default. Add `--metadata json` to keep sample and library
  information beside the FASTQ.

## 3. Run it unattended

- Projects (any non-run accession that expands to runs) and downloads over
  100 GiB stop with exit 1 unless you pass `-y`. List the runs and their total
  size first, and get the user's agreement before adding `-y` to something
  large.
- Pass `--no-progress` when capturing logs. `-q` does not silence the status
  messages.
- One failed accession does not stop the rest; the exit status is non-zero and
  the failures are listed at the end. `--fail-fast` changes that.
- Re-running the same command is safe: downloads resume, and finished
  accessions are skipped (`.sracha-done-ACC` in the output directory). An
  interrupted conversion starts over. `--force` redoes everything.
- `--threads auto` uses the CPUs the process may use, up to 32, so a scheduler
  allocation is respected. Put large runs in a job, not on a login node.
- Aligned (cSRA) runs may fetch hundreds of MiB of reference sequence from
  NCBI. Set `SRACHA_REFSEQ_DIR` to shared storage so it is fetched once.

## 4. Check the result

Require exit status 0. Converting from an SRA archive also appends one line per
run to `sracha-stats.jsonl` in the output directory:

```bash
jq -c 'select(.integrity.ok == false) | .accession' dir/sracha-stats.jsonl
jq -c '{accession, spots_read, reads_written}' dir/sracha-stats.jsonl
```

The file is append-only, so use the last line for each accession.

- Integrity checks are strict by default. If one fails, report it. Do not add
  `--no-strict` to get past it unless the user accepts that the output may be
  wrong.
- The default checks compare lengths and counts. `--verify` also checks quality
  values against the archive's histogram.
- SRA Lite (`--format sralite`) has placeholder qualities. Do not use it when
  quality scores matter.
- `sracha validate file.sra` checks an archive without writing FASTQ.

## 5. Inspect an unusual archive

`sracha vdb` reads a local file, URL or accession over range requests, without
downloading the archive. Use it instead of `vdb-dump`.

```bash
sracha vdb info --json ACC        # platform, schema, row counts
sracha vdb columns ACC --stats    # what is stored
```

`tables`, `meta`, `schema`, `id-range` and `dump` are also available.

## Limits

454, SOLiD, Ion Torrent and Helicos runs are not supported by the decoder;
`--prefer-ena` or `--ena-only` can still fetch ENA's FASTQ for them.
