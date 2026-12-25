mod cli;
mod ena_only;
mod progress;
mod style;
mod vdb_cmd;

// musl's malloc costs 14-20% wall-clock on decode and gzip output.
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::path::Path;

use anyhow::{Context, Result};
use clap::Parser;
use sracha_core::status;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::format::{self, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;

struct SrachaFormatter;

impl<S, N> FormatEvent<S, N> for SrachaFormatter
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &tracing_subscriber::fmt::FmtContext<'_, S, N>,
        mut writer: format::Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> std::fmt::Result {
        let now = chrono::Local::now();
        write!(writer, "{}", now.format("%Y-%m-%d %H:%M:%S"))?;

        write!(writer, " {:>5}", event.metadata().level())?;

        let target = event.metadata().target();
        if let Some(module) = target.strip_prefix("sracha_core::") {
            write!(writer, " [{module}]")?;
        } else if target != "sracha" && target != "sracha_core" {
            write!(writer, " [{target}]")?;
        }

        write!(writer, " ")?;
        ctx.field_format().format_fields(writer.by_ref(), event)?;
        writeln!(writer)
    }
}

use cli::{Cli, Command, InfoFormat};
use sracha_core::accession::{self, InputAccession};
use sracha_core::download::Md5Lookup;
use sracha_core::info::{InfoEntry, InfoRecord};
use sracha_core::sdl::{ResolvedAccession, SdlClient};
use sracha_core::util::{format_bases, format_size, thousands};

#[tokio::main]
async fn main() -> Result<()> {
    // Reset SIGPIPE to default so piping to `head` etc. exits cleanly
    // instead of printing a BrokenPipe error.
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }

    enable_windows_ansi();

    let cli = Cli::parse();

    sracha_core::util::set_quiet(cli.quiet);

    // Set up tracing
    let filter = match (cli.quiet, cli.verbose) {
        (true, _) => "error",
        (_, 0) => "warn",
        (_, 1) => "info",
        (_, 2) => "debug",
        _ => "trace",
    };
    tracing_subscriber::fmt()
        .event_format(SrachaFormatter)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(filter)),
        )
        .with_writer(std::io::stderr)
        .init();

    match cli.command {
        Command::Fetch(args) => {
            let raw = collect_accessions(&args.accessions, args.accession_list.as_deref())?;
            let http_client = sracha_core::http::default_client();
            let client = SdlClient::with_client(http_client.clone());
            let (run_accessions, has_projects) = if args.prefer_ena {
                resolve_to_runs_via_ena(&raw, &client).await?
            } else {
                resolve_to_runs(&raw, &client).await?
            };

            // ENA fast path for fetch: when --prefer-ena is set, download ENA
            // FASTQ.gz files directly instead of the SRA binary. We query ENA
            // before SDL so we can skip the SRA resolve entirely for hits.
            let ena_results: Vec<Option<sracha_core::ena::EnaResolved>> = if args.prefer_ena {
                let sp = progress::Spinner::start(format!(
                    "Querying ENA filereport for {} accession(s)",
                    style::count(run_accessions.len()),
                ));
                let pairs = sracha_core::ena::resolve_ena_many(&http_client, &run_accessions).await;
                let hits = pairs.iter().filter(|(_, v)| v.is_some()).count();
                sp.finish(format!(
                    "ENA serves {} of {} accession(s); rest will use NCBI",
                    style::count(hits),
                    style::count(run_accessions.len()),
                ));
                pairs.into_iter().map(|(_, v)| v).collect()
            } else {
                vec![None; run_accessions.len()]
            };

            tokio::fs::create_dir_all(&args.output_dir).await?;

            // Preflight the ENA set. These runs are downloaded below and then
            // filtered out of `ncbi_accessions`, so without this they would
            // reach the disk check that runs later — a full-ENA fetch would
            // get no preflight at all. The NCBI check further down re-stats
            // the filesystem, by which point these files are on disk, so the
            // two checks compose rather than double-count.
            let ena_bytes: u64 = ena_results.iter().flatten().map(|e| e.total_size).sum();
            if ena_bytes > 0 && !args.no_disk_check {
                check_disk_space(ena_bytes, &args.output_dir)?;
            }

            // Handle ENA hits first (pure HTTP, no SDL involvement).
            for (i, acc) in run_accessions.iter().enumerate() {
                let Some(ena) = &ena_results[i] else {
                    continue;
                };
                let dl_config = sracha_core::download::DownloadConfig {
                    // ENA serves from a single Apache host; cap concurrency and
                    // skip the S3-tuned auto-scale floor to avoid connection
                    // limits. --connections may still lower it further.
                    connections: cli::connections_or_default(args.connections)
                        .min(sracha_core::ena::ENA_MAX_CONNECTIONS),
                    auto_scale_connections: false,
                    force: args.force,
                    validate: !args.no_validate,
                    progress: !args.no_progress,
                    resume: !args.no_resume,
                    client: Some(http_client.clone()),
                    ..Default::default()
                };
                for file in &ena.fastq_files {
                    // ENA always serves numeric-suffixed gzip FASTQ.
                    let name = sracha_core::fastq::output_filename(
                        acc,
                        file.slot,
                        false,
                        &sracha_core::fastq::CompressionMode::Gzip { level: 6 },
                        sracha_core::fastq::PairedSuffix::Numeric,
                    );
                    let out = args.output_dir.join(&name);
                    tracing::info!(
                        "{acc}: downloading ENA FASTQ {} ({}) to {}",
                        file.url,
                        format_size(file.size),
                        out.display(),
                    );
                    // ENA outages outlast the per-chunk retry budget, so
                    // re-enter the transfer (resuming from the sidecar)
                    // rather than losing a near-complete download.
                    let transferred = match sracha_core::download::download_file_with_retries(
                        std::slice::from_ref(&file.url),
                        file.size,
                        Some(&file.md5),
                        &out,
                        &dl_config,
                        &sracha_core::download::TransferRetryPolicy::default(),
                    )
                    .await
                    {
                        Ok(r) => r.bytes_transferred,
                        Err(e) => {
                            // Partial file + sidecar are preserved by download_file;
                            // re-running resumes rather than starting over.
                            eprintln!(
                                "{}: ENA transfer failed after all resume attempts ({e}); \
                             partial download and resume state kept at {} — re-run with \
                             --prefer-ena to pick up where it left off",
                                style::header(acc),
                                style::path(out.display()),
                            );
                            return Err(e.into());
                        }
                    };
                    report_transfer(acc, transferred, file.size, "ena");
                    status!("  wrote {}", style::path(out.display()));
                }
            }

            // Resolve the remaining accessions (non-ENA) via SDL as before.
            let ncbi_accessions: Vec<String> = run_accessions
                .iter()
                .zip(ena_results.iter())
                .filter(|(_, ena)| ena.is_none())
                .map(|(acc, _)| acc.clone())
                .collect();

            if ncbi_accessions.is_empty() {
                return Ok(());
            }

            let sp = progress::Spinner::start(format!(
                "Resolving {} accession(s)",
                style::count(ncbi_accessions.len()),
            ));
            let (resolved_all, unresolved) = resolve_accessions_lenient(
                &ncbi_accessions,
                &client,
                args.prefer_sdl,
                false,
                args.format.into(),
                sracha_core::s3::DEFAULT_PROBE_CONCURRENCY,
            )
            .await?;
            if let Some((_, message)) = unresolved.into_iter().next() {
                anyhow::bail!("{message}");
            }
            let md5_lookup = pending_md5(&resolved_all, &client, args.format.into());
            sp.finish(format!(
                "Resolved {} accession(s)",
                style::count(resolved_all.len()),
            ));
            // Only NCBI-served runs reach here; the ENA set was checked and
            // downloaded above, so `available_space` already reflects it.
            // `fetch` keeps the archive and decodes nothing, so the archive
            // size is the whole requirement.
            let sizes = expected_bytes_each(&resolved_all, &[], SraDisposition::KeepArchive);
            check_download_confirmation(&resolved_all, &sizes, args.yes, has_projects)?;
            if !args.no_disk_check {
                check_disk_space(
                    peak_disk_bytes(&sizes, SraDisposition::KeepArchive),
                    &args.output_dir,
                )?;
            }

            let dl_config = sracha_core::download::DownloadConfig {
                connections: cli::connections_or_default(args.connections),
                auto_scale_connections: cli::auto_scale_connections(args.connections),
                force: args.force,
                validate: !args.no_validate,
                progress: !args.no_progress,
                resume: !args.no_resume,
                client: Some(http_client.clone()),
                ..Default::default()
            };
            for resolved in &resolved_all {
                let acc = &resolved.accession;
                let output_path = args.output_dir.join(format!("{acc}.sra"));
                let outcome = sracha_core::pipeline::download_sra_object_with(
                    resolved,
                    &output_path,
                    &dl_config,
                    md5_lookup.as_ref().map(|l| l.for_accession(acc)).as_ref(),
                )
                .await?;
                report_transfer(
                    acc,
                    outcome.archive.bytes_transferred,
                    outcome.archive.size,
                    &outcome.archive.service,
                );
                status!("  wrote {}", style::path(outcome.archive.path.display()));
                // Split-archive cSRA keeps REFERENCE / alignment columns in a
                // `.sra.vdbcache` that `sracha fastq` finds next to the .sra.
                if let Some(vdb) = &outcome.vdbcache {
                    report_transfer(
                        &format!("{acc} vdbcache"),
                        vdb.bytes_transferred,
                        vdb.size,
                        &vdb.service,
                    );
                    status!("  wrote {}", style::path(vdb.path.display()));
                }
            }
            Ok(())
        }
        Command::Fastq(args) => {
            let format_label = if args.fasta { "FASTA" } else { "FASTQ" };
            tracing::info!(
                "converting {} input(s) to {format_label}",
                args.inputs.len()
            );

            let split_mode =
                cli::resolve_split_mode(args.split, args.stdout).map_err(|e| anyhow::anyhow!(e))?;
            let compression = cli::resolve_compression(
                args.stdout,
                args.zstd,
                args.zstd_level,
                args.threads,
                args.no_gzip,
                args.gzip_level,
            );

            // Inputs skipped because sracha can't reconstruct their cSRA.
            let mut fastq_skipped: Vec<String> = Vec::new();
            let mut fastq_missing: Vec<&str> = Vec::new();
            let cancelled = cancel_on_ctrl_c();
            for input in &args.inputs {
                if cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                    break;
                }
                let sra_path = std::path::Path::new(input);
                if !sra_path.exists() {
                    eprintln!(
                        "{} file not found: {}",
                        style::error_label("error:"),
                        style::path(input)
                    );
                    if accession::parse_input(input).is_ok() {
                        eprintln!(
                            "  {} {} looks like an accession — use `sracha get {}` to download and convert",
                            style::label("hint:"),
                            input,
                            input,
                        );
                    }
                    fastq_missing.push(input);
                    continue;
                }

                // Local files: one connection, no sidecar, no run-info — all
                // the `PipelineConfig` defaults on top of the shared flags.
                let mut pipeline_config = args.pipeline_config(split_mode, compression);
                pipeline_config.cancelled = Some(cancelled.clone());

                // Aligned runs whose REFERENCE holds only the chunk layout
                // need the assembly's bases fetched before decode; a no-op
                // for every other archive shape.
                let prepared = tokio::select! {
                    prepared = sracha_core::pipeline::refseq::prepare_external_refseqs(
                        sra_path,
                        None,
                        &pipeline_config,
                    ) => prepared,
                    // An interrupted download stays in the cache for resume.
                    () = cancel_requested(&cancelled) => break,
                };
                match prepared {
                    Ok(paths) => pipeline_config.refseq_paths = paths,
                    Err(e) => {
                        let acc = sra_path
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .unwrap_or("unknown")
                            .to_string();
                        let client = sracha_core::http::default_client();
                        suggest_ena_fallback(&client, &acc, &e.to_string()).await;
                        fastq_skipped.push(acc);
                        continue;
                    }
                }

                let decoded = tokio::task::block_in_place(|| {
                    sracha_core::pipeline::run_fastq(sra_path, None, &pipeline_config)
                });
                let stats = match decoded {
                    Ok(s) => s,
                    Err(sracha_core::error::Error::Cancelled { output_files }) => {
                        for path in &output_files {
                            if let Err(e) = std::fs::remove_file(path) {
                                tracing::warn!("failed to remove {}: {e}", path.display());
                            }
                        }
                        break;
                    }
                    // Undecodable cSRA — suggest ENA and skip this input
                    // instead of aborting the whole invocation.
                    Err(sracha_core::error::Error::CsraUnsupported { accession, message }) => {
                        let client = sracha_core::http::default_client();
                        suggest_ena_fallback(&client, &accession, &message).await;
                        fastq_skipped.push(accession);
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                };

                status!(
                    "{}: {} spots, {} reads written",
                    style::header(&stats.accession),
                    style::count(stats.spots_read),
                    style::count(stats.reads_written),
                );
                if !args.stdout {
                    for path in &stats.output_files {
                        status!("  wrote {}", style::path(path.display()));
                    }
                }
            }

            if cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                eprintln!("Interrupted -- cleaned up partial output.");
                std::process::exit(130);
            }

            if !fastq_skipped.is_empty() {
                anyhow::bail!(
                    "{} input(s) skipped — sracha can't reconstruct their cSRA: {} \
                     (see the per-input hints above for the ENA fallback)",
                    fastq_skipped.len(),
                    fastq_skipped.join(", "),
                );
            }
            if !fastq_missing.is_empty() {
                anyhow::bail!(
                    "{} of {} input(s) not found: {}",
                    fastq_missing.len(),
                    args.inputs.len(),
                    fastq_missing.join(", "),
                );
            }

            Ok(())
        }
        Command::Get(args) => {
            if args.ena_only {
                return ena_only::run(&args).await;
            }

            let split_mode =
                cli::resolve_split_mode(args.split, args.stdout).map_err(|e| anyhow::anyhow!(e))?;

            let raw = collect_accessions(&args.accessions, args.accession_list.as_deref())?;
            // Size the per-host pool to whichever is larger: the user's
            // chosen `--head-concurrency` or the default pool size, so
            // the resolve-phase semaphore isn't pool-limited.
            let pool_size = args
                .head_concurrency
                .max(sracha_core::http::DEFAULT_POOL_MAX_IDLE_PER_HOST);
            let http_client = sracha_core::http::client_with_pool(pool_size);
            let sdl_client = SdlClient::with_client(http_client.clone());

            let compression = cli::resolve_compression(
                args.stdout,
                args.zstd,
                args.zstd_level,
                args.threads,
                args.no_gzip,
                args.gzip_level,
            );

            // Phase 1 ENA fast path is only valid for gzip output, split-3 or
            // split-files, no fasta, no stdout. Anything else falls back to
            // the NCBI pipeline even if `--prefer-ena` is set.
            let ena_compatible = args.prefer_ena
                && matches!(
                    compression,
                    sracha_core::fastq::CompressionMode::Gzip { .. }
                )
                && matches!(
                    split_mode,
                    sracha_core::fastq::SplitMode::Split3
                        | sracha_core::fastq::SplitMode::SplitFiles
                )
                && !args.fasta
                && !args.stdout
                && args.min_spot_id.is_none()
                && args.max_spot_id.is_none()
                // ENA's FASTQ carries no READ_FILTER values to select on.
                && args.read_filter.is_none();

            if args.prefer_ena && !ena_compatible {
                tracing::info!(
                    "--prefer-ena requested but output config is incompatible \
                     (needs gzip + split-3/split-files + no-fasta + no-stdout + no spot window \
                     or read filter); \
                     falling back to NCBI pipeline"
                );
            }

            let (run_accessions, has_projects) = if ena_compatible {
                resolve_to_runs_via_ena(&raw, &sdl_client).await?
            } else {
                resolve_to_runs(&raw, &sdl_client).await?
            };
            let sp = progress::Spinner::start(format!(
                "Resolving {} accession(s)",
                style::count(run_accessions.len()),
            ));
            // The ENA filereport lookup is independent of the NCBI resolve,
            // so run them together under `--prefer-ena` instead of in series.
            let (resolved, ena_pairs) = tokio::join!(
                resolve_accessions_lenient(
                    &run_accessions,
                    &sdl_client,
                    args.prefer_sdl,
                    !args.no_runinfo,
                    args.format.into(),
                    args.head_concurrency,
                ),
                async {
                    if ena_compatible {
                        Some(
                            sracha_core::ena::resolve_ena_many(&http_client, &run_accessions).await,
                        )
                    } else {
                        None
                    }
                }
            );
            let (mut resolved_all, unresolved) = resolved?;
            if args.fail_fast
                && let Some((_, message)) = unresolved.first()
            {
                anyhow::bail!("{message}");
            }
            sp.finish(format!(
                "Resolved {} accession(s)",
                style::count(resolved_all.len()),
            ));
            sracha_core::pipeline::set_accession_order(
                &resolved_all
                    .iter()
                    .map(|r| r.accession.clone())
                    .collect::<Vec<_>>(),
            );
            for (acc, message) in &unresolved {
                eprintln!(
                    "{} {}: {message} (continuing; use --fail-fast to stop at the first failure)",
                    style::error_label("failed:"),
                    style::header(acc),
                );
            }
            if resolved_all.is_empty() && !unresolved.is_empty() {
                anyhow::bail!(
                    "none of the {} accession(s) could be resolved",
                    unresolved.len()
                );
            }

            // Downloads fetch a missing MD5 alongside the transfer. Listings and
            // metadata sidecars report it, so they wait for it here.
            let md5_lookup = pending_md5(&resolved_all, &sdl_client, args.format.into());
            if (args.dry_run || args.metadata.is_some())
                && let Some(lookup) = &md5_lookup
            {
                fill_md5(&mut resolved_all, lookup).await?;
            }

            if args.dry_run {
                use std::io::Write;
                let stdout = std::io::stdout();
                let mut handle = stdout.lock();
                match args.dry_run_format {
                    cli::DryRunFormat::Tsv => {
                        sracha_core::dry_run::write_tsv(&mut handle, &resolved_all)?
                    }
                    cli::DryRunFormat::Json => {
                        sracha_core::dry_run::write_json(&mut handle, &resolved_all)?;
                        writeln!(handle).ok();
                    }
                }
                return Ok(());
            }

            // If ENA is in play, resolve filereport metadata for every run up
            // front. Accessions ENA can't serve (empty/None) silently fall back
            // to the NCBI pipeline per-accession below.
            //
            // Resolved *before* the preflight below so the disk check can size
            // the transfer by what will actually be written: under
            // `--prefer-ena` the `.sra` object is never downloaded.
            let ena_results: Vec<Option<sracha_core::ena::EnaResolved>> = match ena_pairs {
                Some(pairs) => {
                    // Align to `resolved_all` by accession: runs that failed
                    // NCBI resolution were dropped from it.
                    let mut by_acc: std::collections::HashMap<_, _> = pairs.into_iter().collect();
                    let aligned: Vec<_> = resolved_all
                        .iter()
                        .map(|r| by_acc.remove(&r.accession).flatten())
                        .collect();
                    let ena_hits = aligned.iter().filter(|v| v.is_some()).count();
                    status!(
                        "ENA serves {} of {} accession(s); rest will use NCBI",
                        style::count(ena_hits),
                        style::count(resolved_all.len()),
                    );
                    aligned
                }
                None => vec![None; resolved_all.len()],
            };

            // `get` decodes each NCBI archive to FASTQ written beside it, so
            // peak disk is archive + output. ENA-served runs skip both.
            // `--stdout` skips the output too: nothing is written, and each
            // temp archive is deleted as its decode ends, so only the runs in
            // flight count. (ENA and --stdout are mutually exclusive — see
            // `ena_compatible` above — so the two branches never mix.)
            let disposition = if args.stdout {
                SraDisposition::StreamToStdout {
                    // The accession being decoded, plus the prefetch queue.
                    in_flight: args.prefetch_depth.max(1).saturating_add(1),
                }
            } else {
                SraDisposition::DecodeToFastq {
                    compressed: !matches!(compression, sracha_core::fastq::CompressionMode::None),
                }
            };
            let mut sizes = expected_bytes_each(&resolved_all, &ena_results, disposition);
            // Runs whose spot window is read over range requests cost only
            // their share of the archive and output.
            let window_config = args.pipeline_config(split_mode, compression);
            let window_config = sracha_core::pipeline::PipelineConfig {
                keep_sra: args.keep_sra,
                metadata: args.metadata.map(Into::into),
                ..window_config
            };
            let stream_shares: Vec<Option<f64>> = resolved_all
                .iter()
                .zip(&ena_results)
                .map(|(r, ena)| {
                    if ena.is_some() {
                        return None;
                    }
                    let spots = r.run_info.as_ref().and_then(|ri| ri.spots);
                    sracha_core::pipeline::window_stream_share(&window_config, spots)
                })
                .collect();
            for (size, share) in sizes.iter_mut().zip(&stream_shares) {
                if let Some(share) = share {
                    *size = (*size as f64 * share).ceil() as u64;
                }
            }
            // Neither ENA-served nor streamed runs download an archive.
            let no_download: Vec<bool> = ena_results
                .iter()
                .zip(&stream_shares)
                .map(|(ena, share)| ena.is_some() || share.is_some())
                .collect();
            check_download_confirmation(&resolved_all, &sizes, args.yes, has_projects)?;
            if !args.no_disk_check {
                check_disk_space(peak_disk_bytes(&sizes, disposition), &args.output_dir)?;
            }

            let format_label = if args.fasta { "FASTA" } else { "FASTQ" };
            tracing::info!(
                "get {} run accession(s) -> {format_label}",
                resolved_all.len()
            );

            // Check platform — reject legacy platforms with complex read structures.
            // Only applies to accessions that will go through VDB decode; ENA
            // serves pre-decoded FASTQ so the platform is irrelevant there.
            for (resolved, ena) in resolved_all.iter().zip(ena_results.iter()) {
                if ena.is_some() {
                    continue;
                }
                if let Some(ref ri) = resolved.run_info
                    && let Some(ref platform) = ri.platform
                    && sracha_core::pipeline::is_unsupported_platform(platform)
                {
                    anyhow::bail!(
                        "{}: unsupported platform '{}' — sracha does not support legacy sequencing platforms (use --prefer-ena to bypass VDB decode)",
                        resolved.accession,
                        platform
                    );
                }
            }

            use std::sync::atomic::Ordering;

            let cancelled = cancel_on_ctrl_c();

            // Which phase a Ctrl-C landed in determines what was left on disk,
            // and therefore what we tell the user the next run will do.
            enum InterruptPhase {
                // Partial .sra + sidecar preserved; next run resumes download.
                Download,
                // Full .sra preserved; next run skips download, re-decodes.
                Decode,
                // ENA fast path: partial FASTQ removed, no .sra involved.
                Ena,
            }

            let mut completed_accessions: Vec<String> = Vec::new();
            // Accessions skipped because sracha can't reconstruct their cSRA
            // (external refseq, static READ_LEN). Each gets an ENA suggestion
            // inline; collected here so the batch exits non-zero at the end.
            let mut skipped_accessions: Vec<String> = Vec::new();
            // Accessions that failed outright (404, retries exhausted,
            // integrity check, ...). Unless `--fail-fast`, the batch carries
            // on and reports them together at the end.
            let n_unresolved = unresolved.len();
            let mut failed_accessions: Vec<(String, String)> = unresolved;
            let mut interrupted_accession: Option<String> = None;
            let mut interrupt_phase: Option<InterruptPhase> = None;

            // Process accessions with an N-deep download prefetch queue:
            // while decoding accession i, keep the next `prefetch_depth`
            // downloads in flight so slow networks don't stall decode.
            // Depth 1 matches the old behavior; depth 2+ costs one extra
            // temp file on disk per step but hides network latency.
            let prefetch_depth = args.prefetch_depth.max(1);
            let mut pending_downloads: std::collections::VecDeque<
                tokio::task::JoinHandle<
                    sracha_core::error::Result<sracha_core::pipeline::DownloadedSra>,
                >,
            > = std::collections::VecDeque::new();

            let make_config = {
                let http_client = http_client.clone();
                let cancelled = cancelled.clone();
                // Shared decode flags, built once; each accession layers its
                // own run-info, sidecar row and download settings on top.
                let base = args.pipeline_config(split_mode, compression);
                let connections = cli::connections_or_default(args.connections);
                let auto_scale_connections = cli::auto_scale_connections(args.connections);
                let resume = !args.no_resume;
                let keep_sra = args.keep_sra;
                let metadata = args.metadata;
                move |resolved: &ResolvedAccession| sracha_core::pipeline::PipelineConfig {
                    connections,
                    auto_scale_connections,
                    run_info: resolved.run_info.clone(),
                    md5_lookup: md5_lookup
                        .as_ref()
                        .map(|l| l.for_accession(&resolved.accession)),
                    resume,
                    cancelled: Some(cancelled.clone()),
                    http_client: Some(http_client.clone()),
                    keep_sra,
                    metadata: metadata.map(Into::into),
                    metadata_row: metadata
                        .map(|_| sracha_core::metadata::RunMetadata::from_resolved(resolved)),
                    ..base.clone()
                }
            };

            // Spawn a download task for resolved_all[idx]. Only used for the
            // NCBI path; ENA accessions are handled inline (no decode to
            // overlap with, so prefetching buys nothing).
            let spawn_download = |idx: usize| {
                let resolved = resolved_all[idx].clone();
                let config = make_config(&resolved);
                tokio::spawn(async move {
                    sracha_core::pipeline::download_sra(&resolved, &config).await
                })
            };

            // Seed the prefetch queue with the first `prefetch_depth` indices
            // that will go through the NCBI path. Skip ENA indices — they
            // don't need prefetching.
            let mut seeded = 0usize;
            for (j, &skip) in no_download.iter().enumerate() {
                if seeded >= prefetch_depth {
                    break;
                }
                if !skip {
                    pending_downloads.push_back(spawn_download(j));
                    seeded += 1;
                }
            }

            // Cursor for topping up the prefetch queue: the next index past
            // the already-seeded set that still needs an NCBI download.
            let mut next_prefetch_idx = {
                let mut n = 0usize;
                let mut count = 0usize;
                while count < prefetch_depth && n < resolved_all.len() {
                    if !no_download[n] {
                        count += 1;
                    }
                    n += 1;
                }
                n
            };

            for (i, resolved) in resolved_all.iter().enumerate() {
                if cancelled.load(Ordering::Relaxed) {
                    break;
                }

                let mut pipeline_config = make_config(resolved);

                // ---- ENA fast path ------------------------------------------------
                if let Some(ena) = &ena_results[i] {
                    let ena_future =
                        sracha_core::pipeline::download_ena_fastq(ena, &pipeline_config);
                    let stats = match ena_future.await {
                        Ok(s) => s,
                        Err(sracha_core::error::Error::Cancelled { .. }) => {
                            interrupted_accession = Some(resolved.accession.clone());
                            interrupt_phase = Some(InterruptPhase::Ena);
                            break;
                        }
                        Err(e) if args.fail_fast => return Err(e.into()),
                        Err(e) => {
                            report_failure(&resolved.accession, &e);
                            failed_accessions.push((resolved.accession.clone(), e.to_string()));
                            continue;
                        }
                    };
                    report_transfer(
                        &stats.accession,
                        stats.bytes_transferred,
                        stats.total_sra_size,
                        "ena",
                    );
                    for path in &stats.output_files {
                        status!("  wrote {}", style::path(path.display()));
                    }
                    completed_accessions.push(resolved.accession.clone());
                    continue;
                }

                // ---- Spot window over range requests ------------------------------
                if stream_shares[i].is_some() {
                    let result = sracha_core::pipeline::stream_window_or_download(
                        resolved,
                        &pipeline_config,
                        |e| {
                            status!(
                                "{}: streaming failed ({e}); downloading the archive instead",
                                style::header(&resolved.accession),
                            );
                            check_fallback_download(
                                &resolved_all,
                                &mut sizes,
                                i,
                                disposition,
                                args.yes,
                                (!args.no_disk_check).then_some(args.output_dir.as_path()),
                            )
                            .map_err(|e| sracha_core::error::Error::Pipeline(e.to_string()))
                        },
                    )
                    .await;
                    match result {
                        Ok(stats) => {
                            if stats.spots_read == 0 && stats.bytes_transferred == 0 {
                                status!(
                                    "{}: outputs already exist, skipped (use --force to re-process)",
                                    style::header(&stats.accession),
                                );
                            } else {
                                status!(
                                    "{}: {} spots, {} reads written ({} of {} transferred)",
                                    style::header(&stats.accession),
                                    style::count(stats.spots_read),
                                    style::count(stats.reads_written),
                                    style::value(format_size(stats.bytes_transferred)),
                                    style::value(format_size(stats.total_sra_size)),
                                );
                            }
                            if !args.stdout {
                                for path in &stats.output_files {
                                    status!("  wrote {}", style::path(path.display()));
                                }
                            }
                            completed_accessions.push(resolved.accession.clone());
                        }
                        // Like the ENA path, no `.sra` is left to resume from.
                        Err(sracha_core::error::Error::Cancelled { .. }) => {
                            interrupted_accession = Some(resolved.accession.clone());
                            interrupt_phase = Some(InterruptPhase::Ena);
                            break;
                        }
                        Err(e) if args.fail_fast => return Err(e.into()),
                        Err(e) => {
                            report_failure(&resolved.accession, &e);
                            failed_accessions.push((resolved.accession.clone(), e.to_string()));
                        }
                    }
                    continue;
                }

                // ---- NCBI path ----------------------------------------------------
                let handle = pending_downloads
                    .pop_front()
                    .expect("queue is pre-seeded and topped up per iteration");
                let joined = handle.await;

                // Top up the queue: find the next NCBI-bound index and spawn it.
                // Done before inspecting the result so a failed accession
                // doesn't starve the prefetch queue.
                while next_prefetch_idx < resolved_all.len() && no_download[next_prefetch_idx] {
                    next_prefetch_idx += 1;
                }
                if next_prefetch_idx < resolved_all.len() && !cancelled.load(Ordering::Relaxed) {
                    pending_downloads.push_back(spawn_download(next_prefetch_idx));
                    next_prefetch_idx += 1;
                }
                let downloaded = match joined {
                    Ok(Ok(d)) => d,
                    Ok(Err(sracha_core::error::Error::Cancelled { .. })) => {
                        interrupted_accession = Some(resolved.accession.clone());
                        interrupt_phase = Some(InterruptPhase::Download);
                        break;
                    }
                    Ok(Err(e)) if args.fail_fast => return Err(e.into()),
                    Ok(Err(e)) => {
                        report_failure(&resolved.accession, &e);
                        failed_accessions.push((resolved.accession.clone(), e.to_string()));
                        continue;
                    }
                    Err(join_err) => {
                        if cancelled.load(Ordering::Relaxed) {
                            interrupted_accession = Some(resolved.accession.clone());
                            interrupt_phase = Some(InterruptPhase::Download);
                            break;
                        }
                        return Err(anyhow::anyhow!("download task panicked: {join_err}"));
                    }
                };

                // Aligned runs that keep only the chunk layout in REFERENCE
                // need the assembly's bases on disk before decode starts.
                // Async, and once per accession — rayon workers never fetch.
                //
                // Skipped when the download phase short-circuited on a
                // completion marker (outputs already exist): there is no temp
                // SRA to scan, and `decode_sra` will skip on the marker too.
                if let Some(temp_path) = downloaded.temp_path.as_deref() {
                    match sracha_core::pipeline::refseq::prepare_external_refseqs(
                        temp_path,
                        None,
                        &pipeline_config,
                    )
                    .await
                    {
                        Ok(paths) => pipeline_config.refseq_paths = paths,
                        Err(e) => {
                            suggest_ena_fallback(&http_client, &resolved.accession, &e.to_string())
                                .await;
                            skipped_accessions.push(resolved.accession.clone());
                            continue;
                        }
                    }
                }

                // Decode (CPU-bound) while the next download runs in the background.
                let source = resolved
                    .sra_file
                    .preferred_mirror()
                    .map(|m| m.service.clone())
                    .unwrap_or_else(|| "unknown".into());
                match tokio::task::block_in_place(|| {
                    sracha_core::pipeline::decode_sra(&downloaded, &pipeline_config)
                }) {
                    Ok(stats) => {
                        if stats.spots_read == 0 && stats.bytes_transferred == 0 {
                            status!(
                                "{}: outputs already exist, skipped (use --force to re-process)",
                                style::header(&stats.accession),
                            );
                        } else {
                            status!(
                                "{}: {} spots, {} reads written, {}",
                                style::header(&stats.accession),
                                style::count(stats.spots_read),
                                style::count(stats.reads_written),
                                transfer_phrase(
                                    stats.bytes_transferred,
                                    stats.total_sra_size,
                                    &source,
                                ),
                            );
                        }
                        if !args.stdout {
                            for path in &stats.output_files {
                                status!("  wrote {}", style::path(path.display()));
                            }
                        }
                        completed_accessions.push(resolved.accession.clone());
                    }
                    Err(sracha_core::error::Error::Cancelled { .. }) => {
                        interrupted_accession = Some(resolved.accession.clone());
                        interrupt_phase = Some(InterruptPhase::Decode);
                        break;
                    }
                    // cSRA sracha can't reconstruct — don't abort the whole
                    // batch. Point the user at ENA's FASTQ mirror and move on.
                    Err(sracha_core::error::Error::CsraUnsupported { accession, message }) => {
                        suggest_ena_fallback(&http_client, &accession, &message).await;
                        skipped_accessions.push(accession);
                    }
                    Err(e) if args.fail_fast => return Err(e.into()),
                    Err(e) => {
                        report_failure(&resolved.accession, &e);
                        failed_accessions.push((resolved.accession.clone(), e.to_string()));
                    }
                }
            }

            // Let any in-flight prefetch downloads detect the cancellation
            // flag and clean up their temp files gracefully (~100 ms each).
            while let Some(handle) = pending_downloads.pop_front() {
                let _ = handle.await;
            }

            // Print summary and exit if interrupted.
            if cancelled.load(Ordering::Relaxed) {
                let interrupted = interrupted_accession.as_deref().unwrap_or("unknown");
                let suffix = if completed_accessions.is_empty() {
                    String::new()
                } else {
                    format!(" Completed: {}", completed_accessions.join(", "))
                };
                if args.stdout {
                    eprintln!(
                        "Interrupted -- cleaned up partial files for {}.{suffix}",
                        style::header(interrupted),
                    );
                } else {
                    let detail = match interrupt_phase {
                        Some(InterruptPhase::Download) => {
                            "partial download kept, next run will resume"
                        }
                        Some(InterruptPhase::Decode) => {
                            "temp SRA kept, next run will skip download"
                        }
                        // ENA fast path leaves no .sra; only the partial FASTQ
                        // was removed.
                        Some(InterruptPhase::Ena) | None => "cleaned up partial output",
                    };
                    eprintln!(
                        "Interrupted {} -- {detail}.{suffix}",
                        style::header(interrupted),
                    );
                }
                std::process::exit(130);
            }

            if !failed_accessions.is_empty() {
                eprintln!(
                    "{} {} of {} accession(s) failed: {}",
                    style::error_label("error:"),
                    failed_accessions.len(),
                    resolved_all.len() + n_unresolved,
                    failed_accessions
                        .iter()
                        .map(|(a, _)| a.as_str())
                        .collect::<Vec<_>>()
                        .join(", "),
                );
            }
            if !skipped_accessions.is_empty() {
                eprintln!(
                    "{} {} accession(s) skipped — sracha can't reconstruct their cSRA: {} \
                     (see the per-accession hints above for the ENA fallback)",
                    style::error_label("error:"),
                    skipped_accessions.len(),
                    skipped_accessions.join(", "),
                );
            }
            if !failed_accessions.is_empty() || !skipped_accessions.is_empty() {
                anyhow::bail!(
                    "{} of {} accession(s) did not complete ({} completed)",
                    failed_accessions.len() + skipped_accessions.len(),
                    resolved_all.len() + n_unresolved,
                    completed_accessions.len(),
                );
            }

            Ok(())
        }
        Command::Info(args) => {
            let raw = collect_accessions(&args.accessions, args.accession_list.as_deref())?;

            // Split local file paths from accession strings. A bare file path
            // goes straight to the local-file path; anything else is looked up
            // via SDL/EUtils. `~/` is expanded so users can pass shell paths.
            let (paths, accessions): (Vec<_>, Vec<_>) = raw
                .into_iter()
                .map(|s| expand_tilde(&s))
                .partition(|s| std::path::Path::new(s).is_file());

            // `delim_format` = any machine-readable format. Table output prints
            // each local file as it is read; the others collect them so local
            // and remote rows share one header (or one JSON array).
            let delim_format = !matches!(args.format, InfoFormat::Table);
            // Failures are reported and counted; the other rows still print.
            let mut n_failed = 0usize;
            let mut local_entries: Vec<InfoEntry> = Vec::new();
            for p in &paths {
                let path = std::path::Path::new(p);
                match InfoRecord::from_local_archive(path) {
                    Ok(rec) if !delim_format => print_local_record(&rec),
                    Ok(rec) => local_entries.push(InfoEntry::Record(Box::new(rec))),
                    Err(message) if !delim_format => {
                        let label = path.file_stem().and_then(|s| s.to_str()).unwrap_or(p);
                        println!("{}", style::header(label));
                        eprintln!("  {} {message}", style::error_label("error:"));
                        n_failed += 1;
                    }
                    Err(message) => {
                        let accession = path
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .unwrap_or(p)
                            .to_string();
                        eprintln!("{} {accession}: {message}", style::error_label("error:"));
                        local_entries.push(InfoEntry::Error { accession, message });
                        n_failed += 1;
                    }
                }
            }

            if accessions.is_empty() {
                if delim_format {
                    write_info_entries(args.format, &local_entries);
                }
                return info_status(n_failed, paths.len());
            }

            let http_client = sracha_core::http::default_client();
            let client = SdlClient::with_client(http_client.clone());
            // One input at a time, so a bad one does not drop the others.
            let mut run_accessions = Vec::new();
            let mut failed: Vec<(String, String)> = Vec::new();
            for input in &accessions {
                let input = std::slice::from_ref(input);
                let runs = if args.prefer_ena {
                    resolve_to_runs_via_ena(input, &client).await
                } else {
                    resolve_to_runs(input, &client).await
                };
                match runs {
                    Ok((runs, _)) => run_accessions.extend(runs),
                    Err(e) => {
                        eprintln!("{} {}: {e}", style::error_label("error:"), input[0]);
                        failed.push((input[0].clone(), e.to_string()));
                    }
                }
            }
            dedup_preserving_order(&mut run_accessions);

            let sp = progress::Spinner::start(format!(
                "Resolving {} accession(s)",
                style::count(run_accessions.len()),
            ));
            // Use the same resolver as `get`/`fetch` so info reports the
            // actual download source (s3-direct vs sdl-s3/ncbi/gs)
            // that sracha will pick up when downloading.
            let lookup = async {
                let format = sracha_core::sdl::FormatPreference::Sra;
                let (mut resolved, unresolved) = resolve_accessions_lenient(
                    &run_accessions,
                    &client,
                    false, // prefer_sdl
                    true,  // need_run_info
                    format,
                    sracha_core::s3::DEFAULT_PROBE_CONCURRENCY,
                )
                .await?;
                // `info` reports the MD5, so wait for it here.
                if let Some(md5) = pending_md5(&resolved, &client, format) {
                    fill_md5(&mut resolved, &md5).await?;
                }
                anyhow::Ok((resolved, unresolved))
            };
            let (resolved, unresolved) = match lookup.await {
                Ok(r) => r,
                // A request-level failure takes every run with it.
                Err(e) => {
                    let message = e.to_string();
                    let all = run_accessions.iter().cloned();
                    (Vec::new(), all.map(|a| (a, message.clone())).collect())
                }
            };
            sp.finish(format!(
                "Resolved {} accession(s)",
                style::count(resolved.len()),
            ));
            for (accession, message) in &unresolved {
                // Resolver messages usually lead with the accession already.
                let message = message
                    .strip_prefix(&format!("{accession}: "))
                    .unwrap_or(message);
                eprintln!("{} {accession}: {message}", style::error_label("error:"));
            }
            failed.extend(unresolved);
            n_failed += failed.len();
            let n_total = paths.len() + resolved.len() + failed.len();

            // RunInfo only knows an average length split evenly across
            // LibraryLayout, which misreports runs with technical reads
            // (#167). Read the real per-read structure from each archive's
            // metadata with range requests; a failed fetch keeps the
            // (flagged) estimate.
            let sp = progress::Spinner::start("Reading read structure and titles".to_string());
            let urls: Vec<Option<String>> = resolved
                .iter()
                .map(|r| r.sra_file.preferred_mirror().map(|m| m.url.clone()))
                .collect();
            // Descriptive fields (titles) come from the EFetch XML; fetch
            // them alongside the structures. Both are best-effort.
            let run_ids: Vec<String> = resolved.iter().map(|r| r.accession.clone()).collect();
            let (structures, mut experiments) = tokio::join!(
                sracha_core::info::fetch_read_structures(urls, 8),
                sracha_core::sdl::fetch_experiment_info(&http_client, &run_ids),
            );
            let records: Vec<InfoRecord> = resolved
                .iter()
                .zip(structures)
                .map(|(r, rs)| {
                    let mut rec = InfoRecord::from_resolved(r);
                    if let Some(rs) = rs {
                        rec.apply_read_structure(rs);
                    }
                    rec.experiment = experiments.remove(&r.accession);
                    rec
                })
                .collect();
            sp.finish("Read structure and titles fetched".to_string());

            // `local_entries` is empty in table mode (printed above).
            let mut entries = local_entries;
            entries.extend(
                records
                    .iter()
                    .map(|rec| InfoEntry::Record(Box::new(rec.clone()))),
            );
            // Table mode has already reported failures on stderr.
            if delim_format {
                entries.extend(
                    failed
                        .into_iter()
                        .map(|(accession, message)| InfoEntry::Error { accession, message }),
                );
            }

            match args.format {
                InfoFormat::Table => {
                    if entries.len() > 1 {
                        // Project/multi-accession: summary table.
                        print_info_table(&entries);
                    } else if let Some(rec) = records.first() {
                        print_resolved(rec);
                    }
                }
                InfoFormat::Tsv | InfoFormat::Csv | InfoFormat::Json => {
                    write_info_entries(args.format, &entries);
                }
            }

            if args.prefer_ena {
                if delim_format {
                    status!(
                        "{} --prefer-ena is ignored with --format tsv/csv/json",
                        style::warn_label("warning:"),
                    );
                } else {
                    let accs: Vec<String> = resolved.iter().map(|r| r.accession.clone()).collect();
                    let ena = sracha_core::ena::resolve_ena_many(&http_client, &accs).await;
                    for (acc, r) in &ena {
                        print_ena_section(acc, r.as_ref());
                    }
                }
            }
            info_status(n_failed, n_total)
        }
        Command::Validate(args) => {
            use sracha_core::accession;
            use sracha_core::sdl::FormatPreference;
            use tabled::builder::Builder;
            use tabled::settings::object::{Columns, Rows};
            use tabled::settings::{Alignment, Color, Modify, Style};

            let mut all_valid = true;

            struct ValidateRow {
                label: String,
                valid: bool,
                spots: String,
                blobs: String,
                columns: String,
                md5_status: String,
                errors: Vec<String>,
                any_blob_integrity_error: bool,
            }

            let mut rows: Vec<ValidateRow> = Vec::new();

            let sdl = if args.md5.is_none() && !args.offline {
                Some(SdlClient::with_client(sracha_core::http::default_client()))
            } else {
                None
            };

            for input in &args.inputs {
                let sra_path = std::path::Path::new(input);
                if !sra_path.exists() {
                    eprintln!(
                        "{} file not found: {}",
                        style::error_label("error:"),
                        style::path(input)
                    );
                    all_valid = false;
                    continue;
                }

                let mut result =
                    sracha_core::pipeline::run_validate(sra_path, args.threads, !args.no_progress);

                // Determine expected MD5: --md5 > SDL lookup > none.
                let expected_md5: Option<String> = if let Some(hash) = &args.md5 {
                    Some(hash.to_lowercase())
                } else if let Some(client) = &sdl {
                    let stem = sra_path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
                    if accession::parse(stem).is_ok() {
                        match client.resolve_one(stem, FormatPreference::Sra).await {
                            Ok(r) => r.sra_file.md5.map(|s| s.to_lowercase()),
                            Err(e) => {
                                tracing::warn!("{stem}: SDL lookup failed: {e}");
                                None
                            }
                        }
                    } else {
                        None
                    }
                } else {
                    None
                };

                let md5_status = match (result.md5.as_deref(), expected_md5.as_deref()) {
                    (Some(got), Some(exp)) => {
                        if got.eq_ignore_ascii_case(exp) {
                            format!("{} ok", &got[..12])
                        } else {
                            result
                                .errors
                                .push(format!("MD5 mismatch: expected {exp}, got {got}"));
                            result.valid = false;
                            format!("MISMATCH ({})", &got[..12])
                        }
                    }
                    (Some(got), None) => format!("{} (no ref)", &got[..12]),
                    (None, _) => String::from("-"),
                };

                if !result.valid {
                    all_valid = false;
                }

                rows.push(ValidateRow {
                    label: result.label,
                    valid: result.valid,
                    spots: result.spots_validated.to_string(),
                    blobs: result.blobs_validated.to_string(),
                    columns: result.columns_found.join(", "),
                    md5_status,
                    errors: result.errors,
                    any_blob_integrity_error: result.any_blob_integrity_error,
                });
            }

            if !rows.is_empty() {
                let mut builder = Builder::new();
                builder.push_record(["File", "Status", "Spots", "Blobs", "Columns", "MD5"]);

                for row in &rows {
                    let status = if row.valid {
                        style::value("ok")
                    } else {
                        style::error_label("FAILED")
                    };
                    builder.push_record([
                        row.label.clone(),
                        status,
                        row.spots.clone(),
                        row.blobs.clone(),
                        row.columns.clone(),
                        row.md5_status.clone(),
                    ]);
                }

                let mut table = builder.build();
                table
                    .with(Style::rounded())
                    .with(Modify::new(Rows::first()).with(Color::new("\x1b[1m", "\x1b[22m")))
                    .with(Modify::new(Columns::new(2..=2)).with(Alignment::right()))
                    .with(Modify::new(Columns::new(3..=3)).with(Alignment::right()));

                eprintln!("{table}");

                // Print error details for failed files below the table.
                for row in &rows {
                    if !row.errors.is_empty() {
                        eprintln!(
                            "\n{}: {} error(s)",
                            style::header(&row.label),
                            style::count(row.errors.len()),
                        );
                        for err in &row.errors {
                            eprintln!("  {err}");
                        }
                    }
                }

                if rows.iter().any(|r| r.any_blob_integrity_error) {
                    eprintln!(
                        "\n{} {}",
                        style::header("hint:"),
                        sracha_core::error::BLOB_INTEGRITY_GUIDANCE,
                    );
                }
            }

            if !all_valid {
                std::process::exit(1);
            }

            Ok(())
        }
        Command::Vdb(args) => vdb_cmd::run(args.cmd).await,
    }
}

/// Turn the first Ctrl-C into a flag for the pipeline to poll, so it can
/// remove its partial outputs; the second one force quits.
fn cancel_on_ctrl_c() -> std::sync::Arc<std::sync::atomic::AtomicBool> {
    let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = cancelled.clone();
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
        eprintln!(
            "\nInterrupted -- shutting down gracefully. \
             Press Ctrl-C again to force quit."
        );

        tokio::signal::ctrl_c().await.ok();
        eprintln!("\nForce quit.");
        std::process::exit(1);
    });
    cancelled
}

/// Resolve once `cancelled` is set, for racing against async work that does
/// not poll it.
async fn cancel_requested(cancelled: &std::sync::atomic::AtomicBool) {
    while !cancelled.load(std::sync::atomic::Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Print a one-line per-accession failure; the batch carries on unless
/// `--fail-fast`.
fn report_failure(accession: &str, err: &sracha_core::error::Error) {
    eprintln!(
        "{} {}: {err} (continuing; use --fail-fast to stop at the first failure)",
        style::error_label("failed:"),
        style::header(accession),
    );
}

/// Collect accessions from positional arguments and an optional file.
///
/// Lines in the accession list file are trimmed; blank lines and lines
/// starting with `#` are skipped.
fn expand_tilde(s: &str) -> String {
    if let Some(rest) = s.strip_prefix("~/") {
        // `HOME` is unset on Windows; `USERPROFILE` is the equivalent. A
        // forward slash joins fine there too, so the format is shared.
        if let Some(home) = std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .and_then(|h| h.into_string().ok())
        {
            return format!("{home}/{rest}");
        }
    }
    s.to_string()
}

fn collect_accessions(positional: &[String], list_file: Option<&Path>) -> Result<Vec<String>> {
    let mut accessions: Vec<String> = positional.to_vec();

    if let Some(path) = list_file {
        let contents =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        for line in contents.lines() {
            let trimmed = line.trim();
            if !trimmed.is_empty() && !trimmed.starts_with('#') {
                accessions.push(trimmed.to_string());
            }
        }
    }

    if accessions.is_empty() {
        anyhow::bail!("no accessions provided (use positional arguments or --accession-list)");
    }

    Ok(accessions)
}

/// Parse each input string and resolve project/study accessions to run accessions.
///
/// Run accessions (SRR/ERR/DRR) pass through unchanged.
/// Study (SRP/ERP/DRP) and BioProject (PRJNA/PRJEB/PRJDB) accessions are
/// resolved to their constituent runs via the NCBI EUtils API.
async fn resolve_to_runs(inputs: &[String], client: &SdlClient) -> Result<(Vec<String>, bool)> {
    resolve_to_runs_inner(inputs, client, false).await
}

/// Report an undecodable cSRA and, where possible, point the user at ENA's
/// FASTQ mirror. `message` is the decode diagnosis carried by
/// [`sracha_core::error::Error::CsraUnsupported`]. Best-effort: any ENA lookup
/// or network failure degrades to a generic `--prefer-ena` hint rather than an
/// error, since the decode has already failed and this is only guidance.
async fn suggest_ena_fallback(client: &reqwest::Client, accession: &str, message: &str) {
    eprintln!(
        "{} {}: {}",
        style::warn_label("skipped:"),
        style::header(accession),
        message,
    );
    let hint = |body: String| eprintln!("  {} {}", style::label("hint:"), body);
    match sracha_core::ena::resolve_ena(client, accession).await {
        Ok(Some(_)) => hint(format!(
            "ENA hosts FASTQ for this run — fetch it with: {}",
            style::value(format!("sracha get --prefer-ena {accession}")),
        )),
        Ok(None) => {
            hint("no FASTQ mirror on ENA; decode with NCBI sra-tools (fasterq-dump)".to_string())
        }
        Err(_) => hint(format!(
            "could not reach ENA to check for a FASTQ mirror; try: {}",
            style::value(format!("sracha get --prefer-ena {accession}")),
        )),
    }
}

/// How a transfer ended, phrased for the summary line: "cached" when nothing
/// moved, "resumed" when only part of the file did, "downloaded" otherwise.
fn transfer_phrase(bytes_transferred: u64, total: u64, source: &str) -> String {
    if bytes_transferred == 0 {
        format!(
            "{} cached (no download needed)",
            style::value(format_size(total)),
        )
    } else if bytes_transferred < total {
        format!(
            "{} of {} transferred from [{}] (resumed)",
            style::value(format_size(bytes_transferred)),
            style::value(format_size(total)),
            style::value(source),
        )
    } else {
        format!(
            "{} downloaded from [{}]",
            style::value(format_size(total)),
            style::value(source),
        )
    }
}

/// The one transfer summary line: `ACC: <size> downloaded|cached|resumed ...`.
/// `get`'s decode summary reuses [`transfer_phrase`] for its tail.
fn report_transfer(acc: &str, bytes_transferred: u64, total: u64, source: &str) {
    status!(
        "{}: {}",
        style::header(acc),
        transfer_phrase(bytes_transferred, total, source),
    );
}

/// Like [`resolve_to_runs`] but routes project resolution through ENA's
/// filereport API when possible. Falls back to NCBI EUtils if ENA returns
/// no runs for a project (rare — almost all INSDC projects are mirrored).
///
/// Reuses the HTTP client from the provided [`SdlClient`] so connection
/// pools are shared between SDL and ENA calls.
async fn resolve_to_runs_via_ena(
    inputs: &[String],
    client: &SdlClient,
) -> Result<(Vec<String>, bool)> {
    resolve_to_runs_inner(inputs, client, true).await
}

async fn resolve_to_runs_inner(
    inputs: &[String],
    client: &SdlClient,
    via_ena: bool,
) -> Result<(Vec<String>, bool)> {
    let mut run_accessions = Vec::new();
    let mut has_projects = false;

    for input in inputs {
        let parsed = accession::parse_input(input)?;
        match parsed {
            InputAccession::Run(acc) => {
                run_accessions.push(acc.to_string());
            }
            InputAccession::Project(proj) => {
                has_projects = true;
                let sp = progress::Spinner::start(format!(
                    "{}: resolving project to run accessions",
                    style::header(&proj),
                ));

                let runs = if via_ena {
                    match sracha_core::ena::resolve_ena_project(
                        client.http_client(),
                        &proj.to_string(),
                    )
                    .await
                    {
                        Ok(resolved) if !resolved.is_empty() => {
                            resolved.into_iter().map(|r| r.accession).collect()
                        }
                        Ok(_) => {
                            tracing::info!(
                                "{proj}: ENA returned no runs, falling back to NCBI EUtils",
                            );
                            client.resolve_project(&proj).await?
                        }
                        Err(e) => {
                            tracing::warn!(
                                "{proj}: ENA project resolve failed ({e}), falling back to NCBI EUtils",
                            );
                            client.resolve_project(&proj).await?
                        }
                    }
                } else {
                    client.resolve_project(&proj).await?
                };

                sp.finish(format!(
                    "{}: found {} run(s)",
                    style::header(&proj),
                    style::count(runs.len()),
                ));
                run_accessions.extend(runs);
            }
        }
    }

    // Deduplicate while preserving first-seen order. Duplicates arise from
    // repeated lines in an accession list or from overlapping project
    // expansions; processing the same run twice is always wasteful, and with
    // `--folder-per-accession` it is unsafe — two pipelines race on the same
    // output directory and temp `.sra`, surfacing as a spurious
    // "No such file or directory" when one decode removes the temp file the
    // other is still reading (see issue #69).
    let dropped = dedup_preserving_order(&mut run_accessions);
    if dropped > 0 {
        tracing::info!("dropped {dropped} duplicate accession(s) before processing");
    }

    Ok((run_accessions, has_projects))
}

/// Remove duplicate entries in place, keeping the first occurrence of each.
/// Returns the number of duplicates dropped.
fn dedup_preserving_order(accessions: &mut Vec<String>) -> usize {
    let before = accessions.len();
    let mut seen = std::collections::HashSet::new();
    accessions.retain(|acc| seen.insert(acc.clone()));
    before - accessions.len()
}

/// `info`'s exit status, after every row it could produce has been written.
fn info_status(n_failed: usize, n_total: usize) -> Result<()> {
    if n_failed > 0 {
        anyhow::bail!("{n_failed} of {n_total} accession(s) failed");
    }
    Ok(())
}

/// Write `entries` in a machine-readable `info` format to stdout.
fn write_info_entries(format: InfoFormat, entries: &[InfoEntry<'_>]) {
    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    match format {
        InfoFormat::Tsv => sracha_core::info::write_delim(&mut out, entries, b'\t'),
        InfoFormat::Csv => sracha_core::info::write_delim(&mut out, entries, b','),
        InfoFormat::Json => sracha_core::info::write_json(&mut out, entries),
        InfoFormat::Table => {}
    }
}

/// Detail view for a local archive, rendered from the shared [`InfoRecord`].
fn print_local_record(rec: &InfoRecord) {
    println!("{}", style::header(&rec.accession));
    if let Some(path) = &rec.path {
        println!("  {}    {}", style::label("Path:"), style::path(path));
    }
    if let Some(size) = rec.size_bytes {
        println!(
            "  {}    {}",
            style::label("Size:"),
            style::value(format_size(size))
        );
    }
    if let Some(platform) = &rec.platform {
        println!("  {} {}", style::label("Platform:"), style::value(platform));
    }
    print_read_structure(rec);
    if let Some(spots) = rec.spots {
        println!(
            "  {}   {}",
            style::label("Spots:"),
            style::count(thousands(spots))
        );
    }
    if let Some(blobs) = rec.blobs {
        println!("  {}   {}", style::label("Blobs:"), style::count(blobs));
    }
    if !rec.columns.is_empty() {
        println!(
            "  {} {}",
            style::label("Columns:"),
            style::value(rec.columns.join(", "))
        );
    }
    if rec.archive_type == "cSRA" {
        println!(
            "  {} {}",
            style::label("Note:"),
            style::value("decode via `sracha fastq` (not supported by plain VDB cursor)")
        );
    }
}

/// Shorten a title for a table cell, ending in `…` when cut.
fn truncate_title(title: &str, max: usize) -> String {
    if title.chars().count() <= max {
        return title.to_string();
    }
    let cut: String = title.chars().take(max.saturating_sub(1)).collect();
    format!("{}…", cut.trim_end())
}

/// Title, study and design lines for a remote run's detail view. Shows the
/// experiment title separately only when a sample title took precedence.
fn print_descriptive_fields(rec: &InfoRecord) {
    let Some(exp) = rec.experiment.as_ref() else {
        return;
    };
    if let Some(title) = exp.title() {
        println!("  {}    {}", style::label("Title:"), style::value(title));
    }
    if let (Some(sample), Some(experiment)) = (&exp.sample_title, &exp.experiment_title)
        && sample != experiment
    {
        println!(
            "  {}   {}",
            style::label("Experiment:"),
            style::value(experiment)
        );
    }
    if let Some(study) = &exp.study_title {
        println!("  {}    {}", style::label("Study:"), style::value(study));
    }
    if let Some(design) = &exp.design_description {
        println!("  {}   {}", style::label("Design:"), style::value(design));
    }
}

/// The `Layout:` and `Reads:` lines shared by every detail view.
fn print_read_structure(rec: &InfoRecord) {
    let layout = rec.layout();
    if !layout.is_empty() {
        println!("  {}  {}", style::label("Layout:"), style::value(layout));
    }
    if !rec.read_lengths.is_empty() {
        println!(
            "  {}   {}",
            style::label("Reads:"),
            style::value(rec.reads_label())
        );
    }
}

fn print_resolved(rec: &InfoRecord) {
    println!("{}", style::header(&rec.accession));
    print_descriptive_fields(rec);

    // Size and format flavor on one line.
    let format_tag = if rec.is_lite {
        "SRA-lite"
    } else {
        "SRA normalized"
    };
    println!(
        "  {}     {}  ({})",
        style::label("Size:"),
        style::value(format_size(rec.size_bytes.unwrap_or(0))),
        format_tag,
    );

    // Source: the preferred mirror — the one sracha will actually download
    // from. `s3-direct` means the bucket HEAD probe succeeded; anything else
    // (s3/ncbi/gs) came from the SDL locate API.
    if let (Some(service), Some(url)) = (&rec.source, &rec.source_url) {
        println!(
            "  {}   [{}] {}",
            style::label("Source:"),
            style::value(service),
            style::path(url),
        );
    }

    println!(
        "  {}      {}",
        style::label("MD5:"),
        style::value(rec.md5.as_deref().unwrap_or("not provided")),
    );

    print_read_structure(rec);
    if let Some(spots) = rec.spots {
        println!(
            "  {}   {}",
            style::label("Spots:"),
            style::count(thousands(spots))
        );
    }
    if let Some(bases) = rec.bases {
        let est = if rec.bases_estimated { "~" } else { "" };
        println!(
            "  {}   {}{}",
            style::label("Bases:"),
            est,
            style::value(format_bases(bases))
        );
    }
    if let Some(plat) = &rec.platform {
        println!("  {} {}", style::label("Platform:"), style::value(plat));
    }

    if let Some(size) = rec.vdbcache_size {
        println!(
            "  {} yes  ({})",
            style::label("VDBcache:"),
            style::value(format_size(size)),
        );
    }

    // Alternate mirrors, if any — the preferred one is rendered above.
    if !rec.alt_mirrors.is_empty() {
        println!(
            "  {}  {} alternate(s) [{}]",
            style::label("Mirrors:"),
            style::count(rec.alt_mirrors.len()),
            rec.alt_mirrors.join(", "),
        );
    }
}

/// Print the ENA FASTQ section for a single accession — shown under
/// `sracha info --prefer-ena`. Renders URL, size, and MD5 per file, or
/// a single "no ENA FASTQ available" line when `resolved` is None.
fn print_ena_section(accession: &str, resolved: Option<&sracha_core::ena::EnaResolved>) {
    println!();
    println!("{} — ENA FASTQ", style::header(accession));
    let Some(r) = resolved else {
        println!("  {} no ENA FASTQ available", style::label("status:"));
        return;
    };
    println!(
        "  {}    {} across {} file(s)",
        style::label("Total:"),
        style::value(format_size(r.total_size)),
        style::count(r.fastq_files.len()),
    );
    for f in &r.fastq_files {
        let slot_tag = match f.slot {
            sracha_core::fastq::OutputSlot::Single => "single",
            sracha_core::fastq::OutputSlot::Read1 => "read1",
            sracha_core::fastq::OutputSlot::Read2 => "read2",
            sracha_core::fastq::OutputSlot::Unpaired => "unpaired",
            sracha_core::fastq::OutputSlot::ReadN(_) => "readN",
        };
        println!(
            "  {} [{}] {}",
            style::label("File:"),
            style::value(slot_tag),
            style::path(&f.url),
        );
        println!(
            "    {}  {}   {}  {}",
            style::label("size:"),
            style::value(format_size(f.size)),
            style::label("md5:"),
            style::value(&f.md5),
        );
    }
}

/// Render a compact table for multiple accessions. Errored entries appear
/// as rows with an `error` status (other columns dashed).
/// `size_overrides`, when given, is positionally aligned with `entries` and
/// replaces the `.sra` size in the Size column and the total. Used so the
/// confirmation table reflects ENA FASTQ sizes on the `--prefer-ena` path
/// instead of archives that will never be downloaded.
fn info_table(entries: &[InfoEntry<'_>], size_overrides: Option<&[u64]>) -> String {
    use tabled::builder::Builder;
    use tabled::settings::object::{Columns, Rows};
    use tabled::settings::style::HorizontalLine;
    use tabled::settings::{Alignment, Color, Modify, Panel, Style};

    let mut total_size: u64 = 0;
    let mut total_spots: u64 = 0;
    let mut ok_count = 0usize;
    let mut builder = Builder::new();

    // Only show a Title column when at least one run has a title, so the
    // table does not grow a column of dashes for dry-run / local-only output.
    let show_title = entries
        .iter()
        .any(|e| matches!(e, InfoEntry::Record(r) if r.title().is_some()));

    let mut header: Vec<String> = [
        "Accession",
        "Size",
        "Layout",
        "Reads",
        "Platform",
        "Type",
        "Spots",
        "Source",
    ]
    .map(String::from)
    .to_vec();
    if show_title {
        header.push("Title".into());
    }
    builder.push_record(header);

    for (idx, entry) in entries.iter().enumerate() {
        match entry {
            InfoEntry::Ok(_) | InfoEntry::Record(_) => {
                let rec = match entry {
                    InfoEntry::Ok(r) => InfoRecord::from_resolved(r),
                    InfoEntry::Record(rec) => (**rec).clone(),
                    InfoEntry::Error { .. } => unreachable!(),
                };
                let row_size = size_overrides
                    .and_then(|s| s.get(idx).copied())
                    .or(rec.size_bytes)
                    .unwrap_or(0);
                let layout = Some(rec.layout())
                    .filter(|l| !l.is_empty())
                    .unwrap_or_else(|| "?".into());
                let platform = rec.platform.clone().unwrap_or_else(|| "-".into());
                let spots = rec
                    .spots
                    .map(|s| {
                        total_spots += s;
                        thousands(s)
                    })
                    .unwrap_or_else(|| "-".into());
                let source = rec.source.clone().unwrap_or_else(|| {
                    if rec.path.is_some() {
                        "local".into()
                    } else {
                        "-".into()
                    }
                });
                total_size += row_size;
                ok_count += 1;

                let mut row = vec![
                    rec.accession.clone(),
                    format_size(row_size),
                    layout,
                    rec.reads_label(),
                    platform,
                    rec.archive_type.into(),
                    spots,
                    source,
                ];
                if show_title {
                    row.push(truncate_title(rec.title().unwrap_or("-"), 60));
                }
                builder.push_record(row);
            }
            InfoEntry::Error { accession, .. } => {
                let mut row = vec![
                    accession.clone(),
                    "-".into(),
                    "-".into(),
                    "-".into(),
                    "-".into(),
                    "-".into(),
                    "-".into(),
                    style::error_label("error"),
                ];
                if show_title {
                    row.push("-".into());
                }
                builder.push_record(row);
            }
        }
    }

    let err_count = entries.len() - ok_count;
    let summary = if err_count == 0 {
        format!(
            "Total: {} across {} run(s), {} spots",
            style::value(format_size(total_size)),
            style::count(ok_count),
            style::count(thousands(total_spots)),
        )
    } else {
        format!(
            "Total: {} across {} ok, {} error",
            style::value(format_size(total_size)),
            style::count(ok_count),
            style::count(err_count),
        )
    };

    let footer_line = entries.len() + 1;
    let mut table = builder.build();
    table
        .with(Panel::footer(summary))
        // `intersection_bottom('─')` flattens the outer bottom border —
        // the footer panel has no column separators, so the default `┴`
        // ticks were sticking up at nothing. The body/footer separator
        // keeps its `┴` (set via horizontals below) since the body row
        // above it does have columns.
        .with(Style::rounded().intersection_bottom('─').horizontals([
            (1, HorizontalLine::full('─', '┼', '├', '┤')),
            (footer_line, HorizontalLine::full('─', '┴', '├', '┤')),
        ]))
        .with(Modify::new(Rows::first()).with(Color::new("\x1b[1m", "\x1b[22m")))
        // Right-align numeric columns: Size (1), Spots (6).
        .with(Modify::new(Columns::new(1..=1)).with(Alignment::right()))
        .with(Modify::new(Columns::new(6..=6)).with(Alignment::right()));

    table.to_string()
}

/// Print the `info` summary table to stdout, with error details beneath it.
fn print_info_table(entries: &[InfoEntry<'_>]) {
    println!("{}", info_table(entries, None));

    // Error details below the table so the user can act on each failure.
    for entry in entries {
        if let InfoEntry::Error { accession, message } = entry {
            eprintln!("  {}: {message}", style::header(accession));
        }
    }
}

/// Size threshold (in bytes) above which downloads require `--yes` confirmation.
const LARGE_DOWNLOAD_THRESHOLD: u64 = 100 * 1024 * 1024 * 1024; // 100 GiB

/// The SDL lookup for resolved runs that have no MD5: large SRA files are S3
/// multipart uploads, whose ETags are not MD5s. The direct S3 URL is kept;
/// only the authoritative digest comes from SDL, in one batched request made
/// when first needed.
fn pending_md5(
    resolved: &[ResolvedAccession],
    client: &SdlClient,
    format: sracha_core::sdl::FormatPreference,
) -> Option<Md5Lookup> {
    let needed: Vec<String> = resolved
        .iter()
        .filter(|r| r.sra_file.md5.is_none())
        .map(|r| r.accession.clone())
        .collect();
    if needed.is_empty() {
        return None;
    }
    let http = client.http_client().clone();
    Some(Md5Lookup::new(move || {
        let client = SdlClient::with_client(http.clone());
        let needed = needed.clone();
        async move {
            tracing::info!(
                "fetching MD5 from SDL for {} accession(s) (S3 multipart ETag)",
                needed.len()
            );
            // Only the MD5 is wanted here, so skip the RunInfo EFetch.
            let results = client.resolve_many_with(&needed, format, false).await?;
            Ok(results
                .into_iter()
                .filter_map(|r| r.ok())
                .filter_map(|r| Some((r.accession, r.sra_file.md5?)))
                .collect())
        }
    }))
}

/// Wait for `lookup` and record its digests on `resolved`, for output that
/// reports them.
async fn fill_md5(resolved: &mut [ResolvedAccession], lookup: &Md5Lookup) -> Result<()> {
    for r in resolved {
        if r.sra_file.md5.is_none() {
            r.sra_file.md5 = lookup.for_accession(&r.accession).get().await?;
        }
    }
    Ok(())
}

/// Resolve accessions with direct S3 probing, falling back to SDL per-accession.
///
/// When `prefer_sdl` is `true`, skips S3 and uses SDL directly (current behavior).
/// When `need_run_info` is `true`, fetches read structure metadata via EUtils
/// for FASTQ conversion (needed by the `get` command).
/// When `format` is `Sralite`, skips S3 (SRA-lite files are not on the ODP bucket).
///
/// An accession that cannot be resolved (SDL 404, no SRA file) is returned in
/// the second vector as `(accession, message)` instead of failing the whole
/// batch. Request-level failures (network, SDL unreachable) still return `Err`.
async fn resolve_accessions_lenient(
    run_accessions: &[String],
    client: &SdlClient,
    prefer_sdl: bool,
    need_run_info: bool,
    format: sracha_core::sdl::FormatPreference,
    head_concurrency: usize,
) -> Result<(Vec<ResolvedAccession>, Vec<(String, String)>)> {
    let mut unresolved: Vec<(String, String)> = Vec::new();
    // SRA-lite files are not on the free S3 ODP bucket, so we must use SDL.
    if prefer_sdl || format == sracha_core::sdl::FormatPreference::Sralite {
        if prefer_sdl {
            tracing::info!("using SDL for all accessions (--prefer-sdl)");
        } else {
            tracing::info!("using SDL for all accessions (--format sralite)");
        }
        let mut resolved: Vec<ResolvedAccession> = Vec::new();
        for (acc, r) in run_accessions.iter().zip(
            client
                .resolve_many_with(run_accessions, format, need_run_info)
                .await?,
        ) {
            match r {
                Ok(r) => resolved.push(r),
                Err(e) => unresolved.push((acc.clone(), e.to_string())),
            }
        }
        return Ok((resolved, unresolved));
    }

    // Phase 1 + Phase 3 in parallel: the S3 HEAD storm and the EUtils
    // RunInfo EFetch are independent. Kicking them off together saves one
    // round-trip of startup latency (visible mostly on multi-accession
    // `get` runs).
    tracing::info!(
        "probing direct S3 for {} accession(s)...",
        run_accessions.len()
    );
    let s3_future = sracha_core::s3::resolve_direct_many_with_concurrency(
        client.http_client(),
        run_accessions,
        head_concurrency,
    );
    let run_info_future = async {
        if need_run_info {
            Some(client.fetch_run_info_batch(run_accessions).await)
        } else {
            None
        }
    };
    let (s3_results, run_info_early) = tokio::join!(s3_future, run_info_future);

    let mut resolved: Vec<Option<ResolvedAccession>> = vec![None; run_accessions.len()];
    let mut sdl_needed: Vec<(usize, String)> = Vec::new();

    for (i, acc) in run_accessions.iter().enumerate() {
        match s3_results.get(acc) {
            Some(Ok(r)) => {
                tracing::info!(
                    "{acc}: resolved via direct S3 ({})",
                    format_size(r.sra_file.size)
                );
                resolved[i] = Some(r.clone());
            }
            Some(Err(e)) => {
                tracing::debug!("{acc}: direct S3 probe failed: {e}");
                sdl_needed.push((i, acc.clone()));
            }
            None => {
                sdl_needed.push((i, acc.clone()));
            }
        }
    }

    // Phase 2: Fall back to SDL for accessions that failed direct S3.
    if !sdl_needed.is_empty() {
        let sdl_accs: Vec<String> = sdl_needed.iter().map(|(_, a)| a.clone()).collect();
        tracing::info!("falling back to SDL for {} accession(s)", sdl_accs.len());
        // RunInfo was already fetched (in parallel with the S3 probes) when
        // `need_run_info` is set and is applied in Phase 3; don't EFetch it
        // a second time for the fallback set.
        let sdl_results = client.resolve_many_with(&sdl_accs, format, false).await?;

        for ((i, acc), result) in sdl_needed.into_iter().zip(sdl_results) {
            match result {
                Ok(r) => {
                    tracing::info!("{acc}: resolved via SDL ({})", format_size(r.sra_file.size));
                    resolved[i] = Some(r);
                }
                Err(e) => {
                    unresolved.push((
                        acc.clone(),
                        format!("{acc}: failed to resolve via both S3 and SDL: {e}"),
                    ));
                }
            }
        }
    }

    let mut resolved: Vec<ResolvedAccession> = resolved.into_iter().flatten().collect();

    // Phase 3: apply RunInfo (already fetched in parallel with Phase 1).
    if let Some(run_info_map) = run_info_early {
        for r in &mut resolved {
            if r.run_info.is_none() {
                r.run_info = run_info_map.get(&r.accession).cloned();
            }
        }
    }

    Ok((resolved, unresolved))
}

/// Show what `get`/`fetch` is about to download. It goes to stderr, since
/// stdout may be carrying records (`get -Z`), and `-q` suppresses it.
fn show_download_table(entries: &[InfoEntry<'_>], sizes: &[u64]) {
    status!("\n{}\n", info_table(entries, Some(sizes)));
}

/// Check whether confirmation is needed before downloading.
///
/// Project downloads (SRP/PRJNA/etc.) always require `--yes` confirmation.
/// Non-project downloads require `--yes` only when the total exceeds 500 GiB.
/// `sizes` is what each run will actually put on disk (see
/// [`expected_bytes_each`]), positionally aligned with `resolved`. Passing it
/// rather than re-summing `sra_file.size` keeps the 100 GiB threshold — and
/// the table the user is shown — describing the transfer that will really
/// happen, which under `--prefer-ena` is not the `.sra` objects.
fn check_download_confirmation(
    resolved: &[ResolvedAccession],
    sizes: &[u64],
    yes: bool,
    has_projects: bool,
) -> Result<()> {
    let total_size: u64 = sizes.iter().sum();
    let entries: Vec<InfoEntry> = resolved.iter().map(InfoEntry::Ok).collect();

    if has_projects && !yes {
        show_download_table(&entries, sizes);
        anyhow::bail!(
            "project downloads require confirmation -- rerun with --yes / -y to proceed ({})",
            format_size(total_size),
        );
    }

    if total_size > LARGE_DOWNLOAD_THRESHOLD && !yes {
        show_download_table(&entries, sizes);
        anyhow::bail!(
            "total download size {} exceeds 100 GiB -- rerun with --yes / -y to confirm",
            format_size(total_size),
        );
    }

    // For confirmed project downloads, still show the table for visibility.
    if has_projects {
        show_download_table(&entries, sizes);
    }

    Ok(())
}

/// What a command does with a downloaded `.sra`, which determines how much
/// disk the run needs at peak.
#[derive(Clone, Copy, Debug)]
enum SraDisposition {
    /// `fetch`: the archive is the deliverable, nothing else is written.
    KeepArchive,
    /// `get`: the archive is decoded to FASTQ, which is written *alongside*
    /// it — the temp `.sracha-tmp-<acc>.sra` is not removed until decode
    /// finishes, so both exist at once.
    DecodeToFastq { compressed: bool },
    /// `get --stdout`: the FASTQ is streamed, never written, and each temp
    /// archive is deleted the moment its decode finishes. Only the runs in
    /// flight — the one decoding plus the prefetch queue — occupy disk, so
    /// peak is bounded by `in_flight` archives no matter how long the batch.
    StreamToStdout { in_flight: usize },
}

/// Peak bytes on disk for the whole batch, as distinct from total bytes
/// transferred.
///
/// For dispositions that leave every run's output on disk these are the same
/// number, so the per-run sizes just add up. Under `--stdout` they are not:
/// the archives are transient, so only the largest `in_flight` of them are
/// ever resident at once (see #137 — summing them made a streaming run
/// demand disk proportional to the batch size it never uses).
fn peak_disk_bytes(sizes: &[u64], disposition: SraDisposition) -> u64 {
    match disposition {
        SraDisposition::StreamToStdout { in_flight } => {
            let mut sorted = sizes.to_vec();
            sorted.sort_unstable_by(|a, b| b.cmp(a));
            sorted.into_iter().take(in_flight.max(1)).sum()
        }
        SraDisposition::KeepArchive | SraDisposition::DecodeToFastq { .. } => sizes.iter().sum(),
    }
}

/// Assumed gzip/zstd ratio for FASTQ output.
///
/// Measured 6.0x on NovaSeq X data with binned quality scores (SRR37428186:
/// ~441 GiB of FASTQ text for 72.9 GiB of `.gz`); older full-resolution
/// quality strings compress closer to 3.5x. 5 sits between them and biases
/// toward admitting a borderline transfer rather than refusing it — a false
/// refusal blocks work outright, whereas a mild under-count is no worse than
/// the behaviour this replaces.
const FASTQ_COMPRESSION_RATIO: u64 = 5;

/// Rough size of the FASTQ `get` will write for one run.
///
/// Returns 0 when RunInfo is missing (e.g. `--no-runinfo`): the preflight
/// would rather under-count, as it always has, than refuse a download on a
/// number it has no basis for.
fn estimate_fastq_bytes(run_info: Option<&sracha_core::sdl::RunInfo>, compressed: bool) -> u64 {
    let Some(ri) = run_info else { return 0 };
    let Some(spots) = ri.spots else { return 0 };

    // Per read within a spot: a header line, the bases, a `+` line, and an
    // equal-length run of quality characters, plus the newlines.
    const PER_READ_OVERHEAD: u64 = 40;
    let per_spot: u64 = ri
        .avg_read_len
        .iter()
        .map(|&len| PER_READ_OVERHEAD + 2 * u64::from(len) + 2)
        .sum();

    let uncompressed = spots.saturating_mul(per_spot);
    if compressed {
        uncompressed / FASTQ_COMPRESSION_RATIO
    } else {
        uncompressed
    }
}

/// Bytes each run needs on disk at peak, positionally aligned with `resolved`.
///
/// Sizing by `sra_file.size` alone is wrong twice over. Under `--prefer-ena`
/// the run is served as ENA FASTQ files and the `.sra` is never fetched, so
/// the check would measure a file that will not exist — missing in both
/// directions (for SRR37428186 the `.sra` is 58.2 GiB while the ENA FASTQs
/// total 72.9 GiB). And on the NCBI `get` path the decoder writes FASTQ while
/// the temp archive is still on disk, so peak is archive + output, not
/// archive alone.
///
/// `ena_results` is positionally aligned with `resolved`; `None` (or a short
/// slice) means ENA can't serve that run and the NCBI path will be used.
fn expected_bytes_each(
    resolved: &[ResolvedAccession],
    ena_results: &[Option<sracha_core::ena::EnaResolved>],
    disposition: SraDisposition,
) -> Vec<u64> {
    resolved
        .iter()
        .enumerate()
        .map(|(i, r)| match ena_results.get(i).and_then(|e| e.as_ref()) {
            // ENA files land directly as the deliverable — no archive, no decode.
            Some(ena) => ena.total_size,
            None => match disposition {
                // Streaming writes no FASTQ at all, so the archive is the
                // entire footprint — same as `fetch`, minus the permanence.
                SraDisposition::KeepArchive | SraDisposition::StreamToStdout { .. } => {
                    r.sra_file.size
                }
                SraDisposition::DecodeToFastq { compressed } => r
                    .sra_file
                    .size
                    .saturating_add(estimate_fastq_bytes(r.run_info.as_ref(), compressed)),
            },
        })
        .collect()
}

/// Repeat the preflight for run `i`, whose spot window could not be streamed.
///
/// `sizes` counted only the window's share of it; downloading instead costs the
/// whole archive (plus the windowed output, already in that share). The disk
/// check covers this run and the ones after it: earlier outputs are on disk.
fn check_fallback_download(
    resolved: &[ResolvedAccession],
    sizes: &mut [u64],
    i: usize,
    disposition: SraDisposition,
    yes: bool,
    output_dir: Option<&Path>,
) -> Result<()> {
    sizes[i] = resolved[i].sra_file.size.saturating_add(sizes[i]);
    // Projects already needed `--yes` to get this far.
    check_download_confirmation(resolved, sizes, yes, false)?;
    if let Some(dir) = output_dir {
        check_disk_space(peak_disk_bytes(&sizes[i..], disposition), dir)?;
    }
    Ok(())
}

/// Check that the target directory has enough free disk space for
/// `required_bytes`.
///
/// Uses `statvfs` to query available space. Falls back silently if the check
/// fails (e.g. the directory doesn't exist yet or the filesystem doesn't
/// support `statvfs`).
fn check_disk_space(required_bytes: u64, output_dir: &Path) -> Result<()> {
    let total_size = required_bytes;

    // Find the nearest existing ancestor to stat (output_dir may not exist yet).
    let stat_path = {
        let mut p = output_dir.to_path_buf();
        while !p.exists() {
            if !p.pop() {
                // Can't find any existing ancestor — skip the check.
                return Ok(());
            }
        }
        p
    };

    let available = available_space(&stat_path);
    let Some(available) = available else {
        return Ok(());
    };

    if total_size > available {
        anyhow::bail!(
            "not enough disk space: download requires {} but only {} available in {} \
             (pass --no-disk-check to skip this preflight)",
            format_size(total_size),
            format_size(available),
            output_dir.display(),
        );
    }

    Ok(())
}

/// Turn on VT escape processing for the console attached to stderr.
///
/// `style::*` writes ANSI escapes unconditionally. Modern Windows consoles
/// understand them, but only once a process opts in — without this, a
/// `conhost` session prints the raw `\x1b[1m` sequences instead of rendering
/// them. Best-effort by design: when stderr is redirected to a file or a pipe
/// there is no console mode to set, and the call simply fails and is ignored.
#[cfg(windows)]
fn enable_windows_ansi() {
    use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
    use windows_sys::Win32::System::Console::{
        ENABLE_VIRTUAL_TERMINAL_PROCESSING, GetConsoleMode, GetStdHandle, STD_ERROR_HANDLE,
        SetConsoleMode,
    };

    unsafe {
        let handle = GetStdHandle(STD_ERROR_HANDLE);
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return;
        }
        let mut mode = 0u32;
        if GetConsoleMode(handle, &mut mode) == 0 {
            return;
        }
        SetConsoleMode(handle, mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING);
    }
}

#[cfg(not(windows))]
fn enable_windows_ansi() {}

/// Query available disk space via `statvfs`.
#[cfg(unix)]
fn available_space(path: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let ret = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if ret != 0 {
        return None;
    }
    #[allow(clippy::unnecessary_cast)]
    Some(stat.f_bavail as u64 * stat.f_frsize as u64)
}

/// Query available disk space via `GetDiskFreeSpaceExW`.
///
/// The Win32 call wants a directory path, and returns the quota-aware free
/// space for the calling user rather than the raw volume free space — which
/// is what the preflight actually wants to compare an output size against.
#[cfg(windows)]
fn available_space(path: &Path) -> Option<u64> {
    use std::os::windows::ffi::OsStrExt;

    // Wide, NUL-terminated. Reject interior NULs the same way CString does.
    let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    if wide.contains(&0) {
        return None;
    }
    wide.push(0);

    let mut free_to_caller: u64 = 0;
    let ok = unsafe {
        windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut free_to_caller,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    (ok != 0).then_some(free_to_caller)
}

#[cfg(not(any(unix, windows)))]
fn available_space(_path: &Path) -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use sracha_core::sdl::{ResolvedFile, ResolvedMirror};
    use std::io::Write;

    fn make_resolved_acc(accession: &str, size: u64) -> ResolvedAccession {
        ResolvedAccession {
            accession: accession.into(),
            sra_file: ResolvedFile {
                mirrors: vec![ResolvedMirror {
                    url: "https://example.com/f".into(),
                    service: "s3".into(),
                }],
                size,
                md5: None,
                is_lite: false,
            },
            vdbcache_file: None,
            run_info: None,
        }
    }

    #[test]
    fn fallback_download_is_confirmed_at_full_archive_size() {
        let resolved = vec![make_resolved_acc("SRR1", HUGE)];
        let disposition = SraDisposition::DecodeToFastq { compressed: true };
        // The window's share passed the original preflight.
        let mut sizes = vec![1000];
        assert!(check_download_confirmation(&resolved, &sizes, false, false).is_ok());

        let err = check_fallback_download(&resolved, &mut sizes, 0, disposition, false, None)
            .unwrap_err();
        assert!(err.to_string().contains("--yes"), "{err}");
    }

    #[test]
    fn fallback_download_checks_disk_at_full_archive_size() {
        let resolved = vec![make_resolved_acc("SRR1", u64::MAX / 2)];
        let dir = tempfile::tempdir().unwrap();
        let disposition = SraDisposition::DecodeToFastq { compressed: true };
        let err = check_fallback_download(
            &resolved,
            &mut [1000],
            0,
            disposition,
            true,
            Some(dir.path()),
        )
        .unwrap_err();
        assert!(err.to_string().contains("disk space"), "{err}");
    }

    /// `get -Z` puts records on stdout, so the table shown around the
    /// confirmation must not land there. `println!` cannot be captured
    /// in-process, so this re-runs itself as a child and reads its streams.
    #[test]
    fn confirmation_table_goes_to_stderr_and_honors_quiet() {
        const CHILD: &str = "SRACHA_TEST_TABLE_CHILD";
        if let Ok(mode) = std::env::var(CHILD) {
            sracha_core::util::set_quiet(mode.starts_with("quiet"));
            let resolved = vec![make_resolved_acc("SRRTABLE", 1000)];
            let yes = !mode.ends_with("unconfirmed");
            let result = check_download_confirmation(&resolved, &[1000], yes, true);
            assert_eq!(result.is_ok(), yes);
            return;
        }
        for mode in [
            "confirmed",
            "unconfirmed",
            "quiet-confirmed",
            "quiet-unconfirmed",
        ] {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::confirmation_table_goes_to_stderr_and_honors_quiet",
                    "--nocapture",
                ])
                .env(CHILD, mode)
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&out.stdout);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success(), "{mode}: {stdout}{stderr}");
            assert!(stdout.contains("1 passed"), "{mode}: child did not run");
            assert!(!stdout.contains("SRRTABLE"), "{mode}: {stdout}");
            assert_eq!(
                stderr.contains("SRRTABLE"),
                !mode.starts_with("quiet"),
                "{mode}: {stderr}"
            );
        }
    }

    // -----------------------------------------------------------------------
    // dedup_preserving_order (regression: issue #69)
    // -----------------------------------------------------------------------

    #[test]
    fn dedup_keeps_first_occurrence_in_order() {
        let mut accs = vec![
            "SRR2".to_string(),
            "SRR1".to_string(),
            "SRR2".to_string(),
            "SRR3".to_string(),
            "SRR1".to_string(),
        ];
        let dropped = dedup_preserving_order(&mut accs);
        assert_eq!(dropped, 2);
        assert_eq!(accs, vec!["SRR2", "SRR1", "SRR3"]);
    }

    #[test]
    fn dedup_noop_when_unique() {
        let mut accs = vec!["SRR1".to_string(), "SRR2".to_string()];
        let dropped = dedup_preserving_order(&mut accs);
        assert_eq!(dropped, 0);
        assert_eq!(accs, vec!["SRR1", "SRR2"]);
    }

    // -----------------------------------------------------------------------
    // collect_accessions
    // -----------------------------------------------------------------------

    #[test]
    fn collect_from_positional_only() {
        let args = vec!["SRR000001".to_string(), "SRR000002".to_string()];
        let result = collect_accessions(&args, None).unwrap();
        assert_eq!(result, vec!["SRR000001", "SRR000002"]);
    }

    #[test]
    fn collect_from_file() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("accessions.txt");
        let mut f = std::fs::File::create(&file_path).unwrap();
        writeln!(f, "SRR000001").unwrap();
        writeln!(f, "  SRR000002  ").unwrap();
        writeln!(f, "# comment").unwrap();
        writeln!(f).unwrap();
        writeln!(f, "SRR000003").unwrap();

        let result = collect_accessions(&[], Some(&file_path)).unwrap();
        assert_eq!(result, vec!["SRR000001", "SRR000002", "SRR000003"]);
    }

    #[test]
    fn collect_merges_positional_and_file() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("list.txt");
        std::fs::write(&file_path, "SRR000002\n").unwrap();

        let args = vec!["SRR000001".to_string()];
        let result = collect_accessions(&args, Some(&file_path)).unwrap();
        assert_eq!(result, vec!["SRR000001", "SRR000002"]);
    }

    #[test]
    fn collect_empty_errors() {
        let result = collect_accessions(&[], None);
        assert!(result.is_err());
    }

    #[test]
    fn collect_file_all_comments_errors() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("empty.txt");
        std::fs::write(&file_path, "# comment\n\n").unwrap();

        let result = collect_accessions(&[], Some(&file_path));
        assert!(result.is_err());
    }

    #[test]
    fn collect_nonexistent_file_errors() {
        let result = collect_accessions(&[], Some(Path::new("/nonexistent/list.txt")));
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // check_download_confirmation
    // -----------------------------------------------------------------------

    const HUGE: u64 = 200 * 1024 * 1024 * 1024;

    #[test]
    fn confirmation_ok_with_yes_flag() {
        let resolved = vec![make_resolved_acc("SRR1", HUGE)];
        assert!(check_download_confirmation(&resolved, &[HUGE], true, true).is_ok());
    }

    #[test]
    fn confirmation_required_for_projects() {
        let resolved = vec![make_resolved_acc("SRR1", 1000)];
        assert!(check_download_confirmation(&resolved, &[1000], false, true).is_err());
    }

    #[test]
    fn confirmation_required_for_large_downloads() {
        let resolved = vec![make_resolved_acc("SRR1", HUGE)];
        assert!(check_download_confirmation(&resolved, &[HUGE], false, false).is_err());
    }

    #[test]
    fn confirmation_ok_for_small_non_project() {
        let resolved = vec![make_resolved_acc("SRR1", 1000)];
        assert!(check_download_confirmation(&resolved, &[1000], false, false).is_ok());
    }

    #[test]
    fn confirmation_threshold_follows_ena_size_not_archive_size() {
        // A small .sra served by ENA as >100 GiB of FASTQ must still prompt;
        // previously the threshold saw only the archive and waved it through.
        let resolved = vec![make_resolved_acc("SRR1", 1000)];
        assert!(check_download_confirmation(&resolved, &[HUGE], false, false).is_err());
    }

    #[test]
    fn confirmation_not_triggered_by_archive_the_ena_path_skips() {
        // Inverse: a huge .sra that ENA serves as a small FASTQ set must not
        // demand confirmation for bytes that will never be downloaded.
        let resolved = vec![make_resolved_acc("SRR1", HUGE)];
        assert!(check_download_confirmation(&resolved, &[1000], false, false).is_ok());
    }

    // -----------------------------------------------------------------------
    // check_disk_space
    // -----------------------------------------------------------------------

    #[test]
    fn disk_space_ok_when_sufficient() {
        let dir = tempfile::tempdir().unwrap();
        // Real directory — should have some space available.
        assert!(check_disk_space(1024, dir.path()).is_ok());
    }

    #[test]
    fn disk_space_walks_to_existing_ancestor() {
        let dir = tempfile::tempdir().unwrap();
        let deep_path = dir.path().join("a/b/c/d/e");
        // The directory doesn't exist, but check_disk_space should walk up.
        assert!(check_disk_space(1024, &deep_path).is_ok());
    }

    #[test]
    fn disk_space_rejects_impossible_request() {
        let dir = tempfile::tempdir().unwrap();
        assert!(check_disk_space(u64::MAX, dir.path()).is_err());
    }

    // -----------------------------------------------------------------------
    // expected_bytes_each (regression: issue #91)
    // -----------------------------------------------------------------------

    fn make_ena_resolved(accession: &str, total_size: u64) -> sracha_core::ena::EnaResolved {
        sracha_core::ena::EnaResolved {
            accession: accession.into(),
            fastq_files: vec![],
            total_size,
        }
    }

    /// A ResolvedAccession carrying enough RunInfo to size FASTQ output.
    fn make_resolved_with_runinfo(
        accession: &str,
        size: u64,
        spots: u64,
        read_lens: &[u32],
    ) -> ResolvedAccession {
        let mut r = make_resolved_acc(accession, size);
        r.run_info = Some(sracha_core::sdl::RunInfo {
            nreads: read_lens.len(),
            avg_read_len: read_lens.to_vec(),
            spot_len: read_lens.iter().sum(),
            spots: Some(spots),
            ..Default::default()
        });
        r
    }

    fn total(v: Vec<u64>) -> u64 {
        v.iter().sum()
    }

    #[test]
    fn expected_bytes_uses_sra_size_without_ena() {
        let resolved = vec![
            make_resolved_acc("SRR1", 1024),
            make_resolved_acc("SRR2", 512),
        ];
        let sizes = expected_bytes_each(&resolved, &[None, None], SraDisposition::KeepArchive);
        assert_eq!(total(sizes), 1536);
    }

    #[test]
    fn expected_bytes_uses_ena_size_for_ena_served_runs() {
        // The whole point of #91: an ENA-served run must be sized by the
        // FASTQs that will be written, not the .sra that never will be.
        let resolved = vec![make_resolved_acc("SRR1", 1024)];
        let ena = vec![Some(make_ena_resolved("SRR1", 4096))];
        assert_eq!(
            total(expected_bytes_each(
                &resolved,
                &ena,
                SraDisposition::KeepArchive
            )),
            4096
        );
    }

    #[test]
    fn expected_bytes_mixes_ena_and_ncbi_runs() {
        // A partial ENA hit set: each run sized by whichever path serves it.
        let resolved = vec![
            make_resolved_acc("SRR1", 1024),
            make_resolved_acc("SRR2", 2048),
            make_resolved_acc("SRR3", 4096),
        ];
        let ena = vec![
            Some(make_ena_resolved("SRR1", 10)),
            None,
            Some(make_ena_resolved("SRR3", 20)),
        ];
        assert_eq!(
            total(expected_bytes_each(
                &resolved,
                &ena,
                SraDisposition::KeepArchive
            )),
            10 + 2048 + 20
        );
    }

    #[test]
    fn expected_bytes_falls_back_when_ena_results_are_short() {
        // Defensive: a mis-sized ENA vector must not panic or silently drop
        // runs — anything unpaired falls back to its .sra size.
        let resolved = vec![
            make_resolved_acc("SRR1", 1024),
            make_resolved_acc("SRR2", 512),
        ];
        assert_eq!(
            total(expected_bytes_each(
                &resolved,
                &[],
                SraDisposition::KeepArchive
            )),
            1536
        );
    }

    #[test]
    fn expected_bytes_adds_fastq_output_when_decoding() {
        // `get` writes FASTQ beside the temp archive, so peak is both. One
        // spot of 2x100bp uncompressed: 2 * (40 + 200 + 2) = 484 bytes.
        let resolved = vec![make_resolved_with_runinfo("SRR1", 1000, 1, &[100, 100])];
        let sizes = expected_bytes_each(
            &resolved,
            &[],
            SraDisposition::DecodeToFastq { compressed: false },
        );
        assert_eq!(total(sizes), 1000 + 484);
    }

    #[test]
    fn expected_bytes_discounts_compressed_fastq_output() {
        let resolved = vec![make_resolved_with_runinfo("SRR1", 1000, 1, &[100, 100])];
        let sizes = expected_bytes_each(
            &resolved,
            &[],
            SraDisposition::DecodeToFastq { compressed: true },
        );
        assert_eq!(total(sizes), 1000 + 484 / FASTQ_COMPRESSION_RATIO);
    }

    #[test]
    fn expected_bytes_skips_fastq_estimate_without_runinfo() {
        // No RunInfo (e.g. --no-runinfo) => no basis for an estimate, so the
        // check under-counts as before rather than refusing on a guess.
        let resolved = vec![make_resolved_acc("SRR1", 1000)];
        let sizes = expected_bytes_each(
            &resolved,
            &[],
            SraDisposition::DecodeToFastq { compressed: true },
        );
        assert_eq!(total(sizes), 1000);
    }

    #[test]
    fn expected_bytes_ena_run_skips_archive_and_decode() {
        // An ENA hit is served as FASTQ directly: no archive, no decode, so
        // the decode disposition must not inflate it.
        let resolved = vec![make_resolved_with_runinfo(
            "SRR1",
            999_999,
            1000,
            &[150, 150],
        )];
        let ena = vec![Some(make_ena_resolved("SRR1", 4096))];
        let sizes = expected_bytes_each(
            &resolved,
            &ena,
            SraDisposition::DecodeToFastq { compressed: true },
        );
        assert_eq!(total(sizes), 4096);
    }

    // -----------------------------------------------------------------------
    // peak_disk_bytes / --stdout sizing (#137)
    // -----------------------------------------------------------------------

    #[test]
    fn expected_bytes_stdout_excludes_fastq_output() {
        // Streaming writes no FASTQ to disk, so the estimate that
        // DecodeToFastq adds must not appear.
        let resolved = vec![make_resolved_with_runinfo("SRR1", 1000, 1, &[100, 100])];
        let sizes = expected_bytes_each(
            &resolved,
            &[],
            SraDisposition::StreamToStdout { in_flight: 2 },
        );
        assert_eq!(total(sizes), 1000);
    }

    #[test]
    fn peak_disk_sums_every_run_when_output_is_kept() {
        let sizes = [1000, 500, 2000];
        assert_eq!(peak_disk_bytes(&sizes, SraDisposition::KeepArchive), 3500);
        assert_eq!(
            peak_disk_bytes(&sizes, SraDisposition::DecodeToFastq { compressed: true }),
            3500
        );
    }

    #[test]
    fn peak_disk_stdout_counts_only_the_runs_in_flight() {
        // The largest two archives, not all four: the rest are deleted as
        // their decodes finish.
        let sizes = [1000, 500, 2000, 300];
        assert_eq!(
            peak_disk_bytes(&sizes, SraDisposition::StreamToStdout { in_flight: 2 }),
            3000
        );
    }

    #[test]
    fn peak_disk_stdout_is_flat_in_batch_size() {
        // The point of #137: a 500-run streaming batch must not demand 500x
        // the disk of a 2-run one.
        let small = [1000u64; 2];
        let large = [1000u64; 500];
        let d = SraDisposition::StreamToStdout { in_flight: 2 };
        assert_eq!(peak_disk_bytes(&small, d), peak_disk_bytes(&large, d));
    }

    #[test]
    fn peak_disk_stdout_handles_degenerate_in_flight() {
        // in_flight is clamped to at least one archive, so a zero can never
        // turn the check into a no-op that admits an impossible transfer.
        let sizes = [1000, 4000];
        assert_eq!(
            peak_disk_bytes(&sizes, SraDisposition::StreamToStdout { in_flight: 0 }),
            4000
        );
        // More slots than runs is fine too — it just sums what exists.
        assert_eq!(
            peak_disk_bytes(&sizes, SraDisposition::StreamToStdout { in_flight: 99 }),
            5000
        );
    }

    // -----------------------------------------------------------------------
    // available_space
    // -----------------------------------------------------------------------

    #[test]
    fn available_space_returns_some_for_real_path() {
        let space = available_space(&std::env::temp_dir());
        assert!(space.is_some());
        assert!(space.unwrap() > 0);
    }

    #[test]
    fn available_space_returns_none_for_nonexistent() {
        // An absolute path on a volume that exists, but a directory that does
        // not — so both statvfs and GetDiskFreeSpaceExW fail on the lookup.
        let missing = std::env::temp_dir().join("sracha-nonexistent-abcdef123456");
        let space = available_space(&missing);
        assert!(space.is_none());
    }
}
