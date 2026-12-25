#!/usr/bin/env python3
"""Run a command and attribute its CPU time to pipeline stages by thread.

Usage: stage_sample.py OUT.tsv LABEL -- CMD [ARG...]

Every 100 ms, reads /proc/PID/task/*/{stat,io,comm} and groups threads:
  compress  threads named pargz-* (the gzip pool)
  writer    the other thread with the largest wchar (it owns the output files)
  decode    every remaining thread (rayon decode workers, blob reader)

Appends one row to OUT.tsv. No library instrumentation needed; Linux only.
"""

import os
import sys
import time

TICK = os.sysconf("SC_CLK_TCK")
INTERVAL = 0.1

COLUMNS = [
    "label", "exit", "wall_s", "user_s", "sys_s", "maxrss_mib", "load1",
    "cpu_decode_s", "cpu_compress_s", "cpu_writer_s",
    "writer_busy", "writer_dwait", "decode_idle", "writer_busy_when_idle",
    "first_write_s", "peak_anon_mib",
]  # fmt: skip


def read(path):
    try:
        with open(path) as fh:
            return fh.read()
    except OSError:
        return ""


def main():
    out, label = sys.argv[1], sys.argv[2]
    cmd = sys.argv[sys.argv.index("--") + 1 :]
    load1 = os.getloadavg()[0]
    start = time.monotonic()
    pid = os.posix_spawnp(cmd[0], cmd, os.environ)

    cpu, wchar, comm = {}, {}, {}
    samples = []  # (dt, {tid: cpu delta}, {tid: state})
    first_write = None
    peak_anon = 0
    last = start
    while True:
        done, status, usage = os.wait4(pid, os.WNOHANG)
        if done:
            break
        time.sleep(INTERVAL)
        now = time.monotonic()
        delta, state = {}, {}
        # Heap only: peak RSS is dominated by the mmapped .sra page cache.
        for line in read(f"/proc/{pid}/status").splitlines():
            if line.startswith("RssAnon:"):
                peak_anon = max(peak_anon, int(line.split()[1]))
        try:
            tids = os.listdir(f"/proc/{pid}/task")
        except OSError:
            tids = []
        for tid in tids:
            stat = read(f"/proc/{pid}/task/{tid}/stat")
            if not stat:
                continue
            fields = stat.rsplit(")", 1)[1].split()
            total = (int(fields[11]) + int(fields[12])) / TICK
            delta[tid] = total - cpu.get(tid, 0.0)
            cpu[tid] = total
            state[tid] = fields[0]
            comm[tid] = read(f"/proc/{pid}/task/{tid}/comm").strip()
            for line in read(f"/proc/{pid}/task/{tid}/io").splitlines():
                if line.startswith("wchar:"):
                    wchar[tid] = int(line.split()[1])
        if first_write is None and sum(wchar.values()) > 1 << 20:
            first_write = now - start
        samples.append((now - last, delta, state))
        last = now
    wall = time.monotonic() - start

    compress = {t for t, name in comm.items() if name.startswith("pargz")}
    candidates = [t for t in wchar if t not in compress]
    writer = max(candidates, key=wchar.get) if candidates else None
    decode = set(cpu) - compress - {writer}

    idle_t = idle_writer_cpu = dwait_t = 0.0
    for dt, delta, state in samples:
        if state.get(writer) == "D":
            dwait_t += dt
        # "Idle": the decode side used less than half a core this interval.
        if sum(delta.get(t, 0.0) for t in decode) < 0.5 * dt:
            idle_t += dt
            idle_writer_cpu += delta.get(writer, 0.0)

    row = [
        label,
        os.waitstatus_to_exitcode(status),
        f"{wall:.2f}",
        f"{usage.ru_utime:.2f}",
        f"{usage.ru_stime:.2f}",
        f"{usage.ru_maxrss / 1024:.0f}",
        f"{load1:.1f}",
        f"{sum(cpu[t] for t in decode):.1f}",
        f"{sum(cpu[t] for t in compress):.1f}",
        f"{cpu.get(writer, 0.0):.1f}",
        f"{cpu.get(writer, 0.0) / wall:.2f}",
        f"{dwait_t / wall:.2f}",
        f"{idle_t / wall:.2f}",
        f"{idle_writer_cpu / idle_t if idle_t else 0:.2f}",
        f"{first_write if first_write is not None else wall:.2f}",
        f"{peak_anon / 1024:.0f}",
    ]
    new = not os.path.exists(out)
    with open(out, "a") as fh:
        if new:
            fh.write("\t".join(COLUMNS) + "\n")
        fh.write("\t".join(map(str, row)) + "\n")
    sys.exit(0 if row[1] == 0 else 1)


if __name__ == "__main__":
    main()
