//! `sracha get --ena-only`: download ENA's FASTQ files or fail.
//!
//! No NCBI service is contacted. A run that ENA cannot serve is reported as
//! a failure instead of being converted from the SRA archive, so one output
//! directory never mixes the two sources.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use sracha_core::ena::{self, EnaResolved};
use sracha_core::fastq::SplitMode;
use sracha_core::status;
use sracha_core::util::format_size;

use crate::{cli, style};

/// Expand every input into its ENA runs. Returns the runs ENA can serve and
/// `(accession, reason)` for everything it cannot.
async fn resolve(
    client: &reqwest::Client,
    inputs: &[String],
    fail_fast: bool,
) -> Result<(Vec<EnaResolved>, Vec<(String, String)>)> {
    let mut runs: Vec<EnaResolved> = Vec::new();
    let mut failed: Vec<(String, String)> = Vec::new();
    let mut seen = std::collections::HashSet::new();

    for input in inputs {
        let accession = match sracha_core::accession::parse_input(input)? {
            sracha_core::accession::InputAccession::Run(acc) => acc.to_string(),
            sracha_core::accession::InputAccession::Project(proj) => proj.to_string(),
        };
        let rows = match ena::resolve_ena_runs(client, &accession).await {
            Ok(rows) if rows.is_empty() => Err("ENA has no runs for this accession".to_string()),
            Ok(rows) => Ok(rows),
            Err(e) => Err(e.to_string()),
        };
        match rows {
            Ok(rows) => {
                for (run, resolved) in rows {
                    if !seen.insert(run.clone()) {
                        continue;
                    }
                    match resolved {
                        Some(r) => runs.push(r),
                        None => failed.push((run, "ENA has no FASTQ for this run".to_string())),
                    }
                }
            }
            Err(reason) => failed.push((accession, reason)),
        }
        if fail_fast && let Some((acc, reason)) = failed.first() {
            anyhow::bail!("{acc}: {reason}");
        }
    }

    Ok((runs, failed))
}

pub(crate) async fn run(args: &cli::GetArgs) -> Result<()> {
    let split_mode =
        cli::resolve_split_mode(args.split, args.stdout).map_err(|e| anyhow::anyhow!(e))?;
    if !matches!(split_mode, SplitMode::Split3 | SplitMode::SplitFiles) {
        anyhow::bail!(
            "--ena-only only supports --split split-3 or split-files: ENA's files are already split"
        );
    }
    let compression = cli::resolve_compression(false, false, None, args.threads, false, None);

    let inputs = crate::collect_accessions(&args.accessions, args.accession_list.as_deref())?;
    let has_projects = inputs.iter().any(|i| {
        matches!(
            sracha_core::accession::parse_input(i),
            Ok(sracha_core::accession::InputAccession::Project(_))
        )
    });
    let http_client = sracha_core::http::default_client();
    let (runs, mut failed) = resolve(&http_client, &inputs, args.fail_fast).await?;
    for (acc, reason) in &failed {
        eprintln!(
            "{} {}: {reason}",
            style::error_label("failed:"),
            style::header(acc),
        );
    }
    let attempted = runs.len() + failed.len();

    let total: u64 = runs.iter().map(|r| r.total_size).sum();
    if !args.yes && (has_projects || total > crate::LARGE_DOWNLOAD_THRESHOLD) {
        anyhow::bail!(
            "{} run(s), {} to download from ENA -- rerun with --yes / -y to proceed",
            runs.len(),
            format_size(total),
        );
    }
    if !args.no_disk_check && !runs.is_empty() {
        crate::check_disk_space(total, &args.output_dir)?;
    }

    let cancelled = Arc::new(AtomicBool::new(false));
    {
        let cancelled = cancelled.clone();
        tokio::spawn(async move {
            tokio::signal::ctrl_c().await.ok();
            eprintln!("\nInterrupted -- partial downloads are kept for the next run.");
            cancelled.store(true, Ordering::SeqCst);
        });
    }

    let mut config = args.pipeline_config(split_mode, compression);
    config.connections = cli::connections_or_default(args.connections);
    config.resume = !args.no_resume;
    config.cancelled = Some(cancelled.clone());
    config.http_client = Some(http_client.clone());

    sracha_core::pipeline::set_accession_order(
        &runs.iter().map(|r| r.accession.clone()).collect::<Vec<_>>(),
    );
    for run in &runs {
        if cancelled.load(Ordering::Relaxed) {
            break;
        }
        match sracha_core::pipeline::download_ena_fastq(run, &config).await {
            Ok(stats) => {
                crate::report_transfer(
                    &stats.accession,
                    stats.bytes_transferred,
                    stats.total_sra_size,
                    "ena",
                );
                for path in &stats.output_files {
                    status!("  wrote {}", style::path(path.display()));
                }
            }
            Err(sracha_core::error::Error::Cancelled { .. }) => break,
            Err(e) if args.fail_fast => return Err(e.into()),
            Err(e) => {
                crate::report_failure(&run.accession, &e);
                failed.push((run.accession.clone(), e.to_string()));
            }
        }
    }

    if cancelled.load(Ordering::Relaxed) {
        std::process::exit(130);
    }
    if !failed.is_empty() {
        anyhow::bail!(
            "{} of {attempted} accession(s) failed: {}",
            failed.len(),
            failed
                .iter()
                .map(|(a, _)| a.as_str())
                .collect::<Vec<_>>()
                .join(", "),
        );
    }
    Ok(())
}
