//! CLI black-box tests for the `sracha` binary.
//!
//! Fills the audit gap: the unit tests in `main.rs` only cover helper
//! functions (argument collection, confirmation, disk-space preflight).
//! Here we actually exec the built binary to verify exit codes, argument
//! parsing, flag conflicts, and end-to-end FASTQ output.
//!
//! Tests that need a real SRA file are marked `#[ignore]` and rely on the
//! cached `SRR28588231.sra` fixture from `sracha-core`'s integration tests.
//! Run with `cargo test -p sracha -- --ignored` once the fixture exists.

use std::path::PathBuf;

use assert_cmd::Command;
use predicates::prelude::*;

fn bin() -> Command {
    Command::cargo_bin("sracha").expect("sracha binary must build")
}

/// Path to the shared fixtures directory under sracha-core (where
/// `pipeline.rs` integration tests download SRR28588231.sra on first run).
fn shared_fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("sracha-core")
        .join("tests")
        .join("fixtures")
        .join(name)
}

#[test]
fn info_failures_exit_nonzero_and_keep_their_rows() {
    let dir = tempfile::tempdir().unwrap();
    let corrupt = dir.path().join("corrupt.sra");
    std::fs::write(&corrupt, b"not a KAR archive").unwrap();
    // Neither input reaches the network: one is a bad file, one does not parse.
    bin()
        .args(["-q", "info", "--format", "json"])
        .arg(&corrupt)
        .arg("notanaccession")
        .assert()
        .failure()
        .stdout(predicate::str::contains(r#""accession": "corrupt""#))
        .stdout(predicate::str::contains(r#""accession": "notanaccession""#))
        .stderr(predicate::str::contains("2 of 2 accession(s) failed"));
}

// ---------------------------------------------------------------------------
// Parsing / help
// ---------------------------------------------------------------------------

#[test]
fn prints_top_level_help() {
    bin()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("fastq"))
        .stdout(predicate::str::contains("fetch"))
        .stdout(predicate::str::contains("get"))
        .stdout(predicate::str::contains("validate"));
}

#[test]
fn prints_subcommand_help() {
    bin()
        .args(["fastq", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--split"))
        .stdout(predicate::str::contains("--stdout"));
}

#[test]
fn errors_on_missing_subcommand() {
    bin().assert().failure();
}

// ---------------------------------------------------------------------------
// Flag conflicts — clap declares these, so breaking the #[arg(conflicts_with_all)]
// annotations would silently let them through. These tests fence the conflict
// surface so the next person to touch FastqArgs doesn't regress it.
// ---------------------------------------------------------------------------

#[test]
fn stdout_conflicts_with_zstd() {
    bin()
        .args(["fastq", "--stdout", "--zstd", "dummy.sra"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cannot be used with"));
}

#[test]
fn stdout_conflicts_with_gzip_level() {
    bin()
        .args(["fastq", "--stdout", "--gzip-level", "6", "dummy.sra"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cannot be used with"));
}

#[test]
fn no_gzip_conflicts_with_zstd() {
    bin()
        .args(["fastq", "--no-gzip", "--zstd", "dummy.sra"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cannot be used with"));
}

#[test]
fn zstd_level_out_of_range_rejected() {
    // value_parser range(1..=22) — 99 must fail at parse time.
    bin()
        .args(["fastq", "--zstd", "--zstd-level", "99", "dummy.sra"])
        .assert()
        .failure();
}

// ---------------------------------------------------------------------------
// Error handling on missing input
// ---------------------------------------------------------------------------

#[test]
fn fastq_missing_file_exits_nonzero_after_trying_every_input() {
    let tmp = tempfile::tempdir().unwrap();
    let missing = |name: &str| tmp.path().join(name);
    bin()
        .args(["-q", "fastq"])
        .arg(missing("first-missing.sra"))
        .arg(missing("second-missing.sra"))
        .arg("-O")
        .arg(tmp.path())
        .args(["--no-gzip", "--no-progress"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("file not found").count(2))
        .stderr(predicate::str::contains("2 of 2 input(s) not found"));
}

// ---------------------------------------------------------------------------
// End-to-end: convert a cached fixture (requires the sracha-core fixture
// to be present; skip when absent so CI without the fixture passes).
// ---------------------------------------------------------------------------

#[test]
#[ignore] // requires SRR28588231.sra fixture from sracha-core integration tests
fn fastq_end_to_end_produces_paired_files() {
    let fixture = shared_fixture("SRR28588231.sra");
    if !fixture.exists() {
        eprintln!(
            "skipping: fixture not present at {}; run sracha-core integration tests first",
            fixture.display()
        );
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    bin()
        .args(["fastq"])
        .arg(&fixture)
        .args(["-O"])
        .arg(tmp.path())
        .args(["--no-gzip", "--no-progress", "--force"])
        .assert()
        .success();

    // Split-3 default on paired-end data produces SRR28588231_1.fastq and _2.fastq.
    let r1 = tmp.path().join("SRR28588231_1.fastq");
    let r2 = tmp.path().join("SRR28588231_2.fastq");
    assert!(r1.exists(), "R1 missing at {}", r1.display());
    assert!(r2.exists(), "R2 missing at {}", r2.display());

    let r1_bytes = std::fs::read(&r1).unwrap();
    assert!(!r1_bytes.is_empty(), "R1 empty");
    assert!(
        r1_bytes.starts_with(b"@SRR28588231"),
        "R1 defline unexpected"
    );
}

#[test]
#[ignore] // requires SRR28588231.sra fixture
fn fastq_stdout_mode_streams_fastq() {
    // Covers the stdout-mode code path end-to-end (PipelineConfig.stdout =
    // true). No cleaner way to test this in-process: the pipeline calls
    // `std::io::stdout()` directly, so a subprocess + captured stdout is
    // the only faithful harness.
    let fixture = shared_fixture("SRR28588231.sra");
    if !fixture.exists() {
        eprintln!("skipping: fixture not present at {}", fixture.display());
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let assert = bin()
        .args(["fastq", "--stdout"])
        .arg(&fixture)
        .args(["-O"])
        .arg(tmp.path())
        .args(["--no-progress"])
        .assert()
        .success();

    // Stdout mode produces a single interleaved stream of FASTQ records.
    // We check only the first few bytes to avoid pulling the full 66k-spot
    // output into the test harness.
    let out = assert.get_output().stdout.clone();
    assert!(!out.is_empty(), "stdout mode produced no output");
    assert!(
        out.starts_with(b"@SRR28588231"),
        "stdout FASTQ should start with '@SRR28588231' defline, got: {:?}",
        &out[..out.len().min(80)],
    );
    // Quick structural check: at least one newline-separated record exists.
    let lines: Vec<&[u8]> = out.split(|&b| b == b'\n').take(4).collect();
    assert!(lines.len() >= 4, "expected ≥4 lines in stdout stream");
    assert!(
        lines[2].starts_with(b"+"),
        "line 3 of first record should be '+', got {:?}",
        std::str::from_utf8(lines[2]).unwrap_or("<non-utf8>"),
    );

    // In stdout mode no output files should land in -O.
    let files: Vec<_> = std::fs::read_dir(tmp.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name())
        .collect();
    let fastqs: Vec<_> = files
        .iter()
        .filter(|f| f.to_string_lossy().ends_with(".fastq"))
        .collect();
    assert!(
        fastqs.is_empty(),
        "stdout mode should not create files in -O, found: {fastqs:?}",
    );
}

#[test]
fn fastq_corrupt_input_reports_error() {
    // Garbage content at a valid path — the CLI must at least surface the
    // decode error on stderr. The exit code is intentionally not asserted:
    // whether garbage input should terminate the process or just log an
    // error and move on to the next input is a policy decision, but a
    // silent success here would always be wrong.
    let tmp = tempfile::tempdir().unwrap();
    let corrupt = tmp.path().join("corrupt.sra");
    std::fs::write(&corrupt, b"not a valid VDB archive").unwrap();

    bin()
        .args(["fastq"])
        .arg(&corrupt)
        .args(["-O"])
        .arg(tmp.path())
        .args(["--no-gzip", "--no-progress"])
        .assert()
        .stderr(predicate::str::contains("error").or(predicate::str::contains("Error")));
}

/// Re-running `sracha get` on an accession whose outputs already exist must
/// succeed and say so. The second run skips the download, so there is no temp
/// SRA — a stage that assumed one once failed every rerun with ENOENT.
#[test]
#[ignore] // network: resolves and downloads SRR28588231 (~23 MiB)
fn get_rerun_skips_completed_accession() {
    let tmp = tempfile::tempdir().unwrap();
    let run = || {
        let mut cmd = bin();
        cmd.current_dir(tmp.path()).args(["get", "SRR28588231"]);
        cmd
    };

    run().assert().success();
    let r1 = tmp.path().join("SRR28588231_1.fastq.gz");
    let first = std::fs::read(&r1).expect("first run writes outputs");

    run()
        .assert()
        .success()
        .stderr(predicate::str::contains("outputs already exist"));
    assert_eq!(std::fs::read(&r1).unwrap(), first, "outputs untouched");
}

/// A confirmed project download shows a summary table; with `-Z` it must not
/// be mixed into the records.
#[test]
#[ignore] // network: resolves SRP254688 (10 runs) and reads 5 spots of each
fn get_project_stdout_holds_only_records() {
    let tmp = tempfile::tempdir().unwrap();
    let assert = bin()
        .current_dir(tmp.path())
        .args(["get", "SRP254688", "-y", "-Z", "--split", "interleaved"])
        .args(["-X", "5", "--no-progress"])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    let lines: Vec<&str> = stdout.lines().collect();
    assert!(!lines.is_empty() && lines.len().is_multiple_of(4));
    for record in lines.chunks(4) {
        assert!(record[0].starts_with('@'), "not a record: {:?}", record[0]);
        assert!(record[2].starts_with('+'), "not a record: {:?}", record[2]);
    }
}

// ---------------------------------------------------------------------------
// Ctrl-C during `fastq` (#281)
// ---------------------------------------------------------------------------

/// Each test pre-creates one `.partial` output as a FIFO, so the conversion
/// cannot finish until the test reads it: SIGINT always lands mid-decode.
#[cfg(unix)]
mod ctrl_c {
    use std::fs::File;
    use std::io::{BufRead, BufReader, ErrorKind, Read};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::OpenOptionsExt;
    use std::path::{Path, PathBuf};
    use std::process::{Child, ChildStderr, Command, ExitStatus, Stdio};
    use std::time::{Duration, Instant};

    use super::shared_fixture;

    struct Interrupted {
        child: Child,
        stderr: BufReader<ChildStderr>,
        fifo: File,
        seen: String,
    }

    /// Start `sracha fastq` on `inputs`, wait until it is writing `partial`,
    /// and send one SIGINT.
    fn interrupt(inputs: &[&Path], out: &Path, partial: &str) -> Interrupted {
        let path = out.join(partial);
        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c_path` is a valid NUL-terminated string.
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        // Non-blocking, so opening does not wait for the writer.
        let mut fifo = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path)
            .unwrap();

        let mut child = Command::new(env!("CARGO_BIN_EXE_sracha"))
            .arg("fastq")
            .args(inputs)
            .arg("-O")
            .arg(out)
            .args(["--no-gzip", "--no-progress", "--force", "-t", "2"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = BufReader::new(child.stderr.take().unwrap());

        let start = Instant::now();
        let mut buf = [0u8; 1];
        loop {
            match fifo.read(&mut buf) {
                Ok(n) if n > 0 => break,
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                Err(e) => panic!("reading {partial}: {e}"),
            }
            assert!(child.try_wait().unwrap().is_none(), "child exited early");
            assert!(start.elapsed() < Duration::from_secs(120), "no output");
            std::thread::sleep(Duration::from_millis(5));
        }

        let run = Interrupted {
            child,
            stderr,
            fifo,
            seen: String::new(),
        };
        run.sigint();
        run
    }

    impl Interrupted {
        fn sigint(&self) {
            // SAFETY: plain signal to our own child, which is not yet reaped.
            unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGINT) };
        }

        /// Read stderr until the handler acknowledges the first Ctrl-C.
        fn wait_for_handler(&mut self) {
            while !self.seen.contains("Press Ctrl-C again") {
                let n = self.stderr.read_line(&mut self.seen).unwrap();
                assert!(n > 0, "killed without handling SIGINT: {}", self.seen);
            }
        }

        /// Let the writer run to completion and collect the exit status.
        fn finish(mut self) -> (ExitStatus, String) {
            let mut buf = vec![0u8; 64 * 1024];
            let start = Instant::now();
            while self.child.try_wait().unwrap().is_none() {
                if !matches!(self.fifo.read(&mut buf), Ok(n) if n > 0) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert!(start.elapsed() < Duration::from_secs(120), "child hung");
            }
            self.stderr.read_to_string(&mut self.seen).unwrap();
            (self.child.wait().unwrap(), self.seen)
        }
    }

    fn names(dir: &Path) -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    }

    fn fixture(name: &str) -> Option<PathBuf> {
        let path = shared_fixture(name);
        if !path.exists() {
            eprintln!("skipping: fixture not present at {}", path.display());
            return None;
        }
        Some(path)
    }

    fn assert_cleans_up(name: &str, partial: &str) {
        let Some(fixture) = fixture(name) else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let out = tmp.path().join("out");
        std::fs::create_dir(&out).unwrap();
        // A second input, under its own name, that must never be started.
        let first = tmp.path().join(name);
        let second = tmp.path().join("second.sra");
        std::os::unix::fs::symlink(&fixture, &first).unwrap();
        std::os::unix::fs::symlink(&fixture, &second).unwrap();

        let mut run = interrupt(&[&first, &second], &out, partial);
        run.wait_for_handler();
        let (status, stderr) = run.finish();

        assert_eq!(status.code(), Some(130), "{stderr}");
        assert_eq!(names(&out), Vec::<String>::new(), "{stderr}");
        assert!(!stderr.contains("second"), "{stderr}");
        assert!(first.exists() && fixture.exists(), "input was deleted");
    }

    #[test]
    #[ignore] // requires SRR28588231.sra fixture
    fn ctrl_c_fastq_removes_partials() {
        assert_cleans_up("SRR28588231.sra", "SRR28588231_1.fastq.partial");
    }

    #[test]
    #[ignore] // requires VDB-3418.sra (cSRA) fixture
    fn ctrl_c_fastq_csra_removes_partials() {
        assert_cleans_up("VDB-3418.sra", "VDB-3418.fastq.partial");
    }

    #[test]
    #[ignore] // requires SRR28588231.sra fixture
    fn ctrl_c_twice_force_quits_fastq() {
        let Some(fixture) = fixture("SRR28588231.sra") else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let mut run = interrupt(&[&fixture], tmp.path(), "SRR28588231_1.fastq.partial");
        run.wait_for_handler();
        // Nothing drains the FIFO, so only the second Ctrl-C can end this.
        run.sigint();
        let start = Instant::now();
        let status = loop {
            if let Some(status) = run.child.try_wait().unwrap() {
                break status;
            }
            assert!(start.elapsed() < Duration::from_secs(30), "did not quit");
            std::thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(status.code(), Some(1));
    }
}
