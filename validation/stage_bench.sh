#!/usr/bin/env bash
# Split sracha's run time into fetch, decode, compression and write (#268).
#
# Usage (one accession per invocation, inside a Slurm allocation):
#   srun -n 1 -c 8 -t 240 bash validation/stage_bench.sh SRACHA ACCESSION LOG_DIR
#
# The .sra, outputs and refseq cache live in node-local scratch and are removed
# on exit; only small TSV/log files are written to LOG_DIR.
#
# Variants, run in interleaved rounds so load drift hits each about equally:
#   gzip    default gzip FASTQ to files     (decode + compress + write)
#   plain   --no-gzip FASTQ to files        (decode + write)
#   null    -Z > /dev/null                  (decode + format only)
#   nonames -Z with spot-number deflines    (skips spot-name loading, #267)
#
# `nonames` is not run by default. Paired input is interleaved for `null`.
#
# Environment: REPS (3), THREADS (8), FETCH_REPS (2), VARIANTS, WORK.

set -euo pipefail

SRACHA=$1
ACC=$2
LOG=$3
REPS=${REPS:-3}
THREADS=${THREADS:-8}
FETCH_REPS=${FETCH_REPS:-2}
VARIANTS=${VARIANTS:-"gzip plain null"}
SAMPLE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/stage_sample.py"
# Run with srun or bash: sbatch would copy the script away from its sampler.

WORK=${WORK:-$(mktemp -d "/tmp/sracha-stage.XXXXXX")}
trap 'rm -rf "$WORK"' EXIT
mkdir -p "$LOG" "$WORK/out"
LOG=$(cd "$LOG" && pwd)
TSV="$LOG/$ACC.tsv"
rm -f "$TSV"

free_gib=$(df --output=avail -BG "$WORK" | tail -1 | tr -dc 0-9)
echo "host=$(hostname) cpus=$(nproc) load=$(cut -d' ' -f1-3 /proc/loadavg) scratch_free=${free_gib}G"
if ((free_gib < 80)); then
    echo "need 80 GiB free in $WORK" >&2
    exit 1
fi

for i in $(seq "$FETCH_REPS"); do
    rm -rf "$WORK/sra"
    python3 -I "$SAMPLE" "$TSV" "fetch:$i" -- \
        "$SRACHA" fetch "$ACC" -O "$WORK/sra" --no-progress
done
SRA=$(find "$WORK/sra" -name '*.sra' | head -1)
stat -c 'sra_bytes=%s' "$SRA"

args=(fastq "$SRA" -t "$THREADS" -f --no-progress --refseq-cache "$WORK/refseq")

# Warm-up: fills the refseq cache (cSRA) and the page cache; records the
# verbose log, which names the decode path taken.
"$SRACHA" -v "${args[@]}" -Z --split interleaved >/dev/null 2>"$LOG/$ACC.verbose.log"

for rep in $(seq "$REPS"); do
    for v in $VARIANTS; do
        # sracha, not the shell, expands the defline variables.
        # shellcheck disable=SC2016
        case $v in
        gzip) extra=(-O "$WORK/out") ;;
        plain) extra=(-O "$WORK/out" --no-gzip) ;;
        null) extra=(-Z --split interleaved) ;;
        nonames) extra=(-Z --split interleaved --seq-defline '@$ac.$si' --qual-defline '+') ;;
        esac
        python3 -I "$SAMPLE" "$TSV" "$v:$rep" -- "$SRACHA" "${args[@]}" "${extra[@]}" \
            >/dev/null 2>"$LOG/$ACC.last.log"
        if [[ $rep == 1 && ($v == gzip || $v == plain) ]]; then
            du -sb "$WORK/out" | awk -v v="$v" '{print v "_output_bytes=" $1}'
        fi
        rm -rf "$WORK/out"
        mkdir -p "$WORK/out"
        sync
    done
done
rm -f "$LOG/$ACC.last.log"
cat "$TSV"
