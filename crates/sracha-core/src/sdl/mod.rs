mod experiment;
mod response;

pub use experiment::{ExperimentInfo, fetch_experiment_info, parse_experiment_packages};
pub use response::*;

use std::collections::HashMap;

use crate::accession::{ProjectAccession, ProjectKind};
use crate::error::{Error, Result};

const SDL_URL: &str = "https://locate.ncbi.nlm.nih.gov/sdl/2/retrieve";

/// NCBI EUtils ESearch endpoint (returns JSON).
const EUTILS_ESEARCH_URL: &str = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi";

/// NCBI EUtils RunInfo endpoint (returns CSV).
const EUTILS_EFETCH_URL: &str = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi";

/// Maximum UIDs per EFetch request. EFetch uses HTTP POST (`id` in the body),
/// so this is a sanity cap on response size, not a URL-length limit.
const EFETCH_BATCH_SIZE: usize = 500;

/// Maximum accessions per SDL locate `resolve()` call. The SDL API is GET-only
/// (`?acc=…` repeated per accession), so the request URL grows ~16 bytes per
/// accession. 100 keeps each URL well under ~2 KB — far below any server's
/// limit — which prevents HTTP 414 on large `--accession-list` runs (#64).
const SDL_BATCH_SIZE: usize = 100;

/// Maximum retry attempts for HTTP 429 / 5xx responses.
const MAX_API_RETRIES: u32 = 3;

/// Send an HTTP request with automatic retry on 429 (Too Many Requests) and
/// 5xx errors.
///
/// Takes a closure that builds a fresh `RequestBuilder` on each attempt (a
/// builder is consumed by `send()`, so it can't be reused across retries).
/// Uses exponential backoff (1s, 2s, 4s) with random jitter (0-500ms) to
/// avoid thundering-herd effects when NCBI rate-limits concurrent requests.
///
/// Note: 4xx client errors (including 414 URI Too Long) are *not* retried —
/// they are deterministic and would just fail identically.
async fn send_with_retry(
    label: &str,
    make_req: impl Fn() -> reqwest::RequestBuilder,
) -> std::result::Result<reqwest::Response, reqwest::Error> {
    for attempt in 0..=MAX_API_RETRIES {
        let resp = make_req().send().await?;
        let status = resp.status();

        if (status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error())
            && attempt < MAX_API_RETRIES
        {
            let base = std::time::Duration::from_secs(1 << attempt);
            let jitter = std::time::Duration::from_millis(rand_jitter_ms());
            let delay = base + jitter;
            // `info!` not `warn!`: a single 429/5xx that recovers under the
            // 3-attempt backoff isn't an error the user needs to see — the
            // exhausted-retry case will surface as a real Error to the caller.
            tracing::info!(
                "HTTP {status} from {label}, retry {}/{MAX_API_RETRIES} in {delay:?}",
                attempt + 1
            );
            tokio::time::sleep(delay).await;
            continue;
        }

        return Ok(resp);
    }
    unreachable!()
}

/// HTTP GET with automatic retry on 429 / 5xx (see [`send_with_retry`]).
async fn http_get_with_retry(
    client: &reqwest::Client,
    url: &str,
) -> std::result::Result<reqwest::Response, reqwest::Error> {
    send_with_retry(url, || client.get(url)).await
}

/// EUtils EFetch RunInfo via HTTP POST (`id` in the body, not the URL).
///
/// POST is the NCBI-recommended transport for large UID lists and has no
/// URL-length limit, so it never hits HTTP 414 regardless of batch size (#64).
async fn efetch_runinfo_post(
    client: &reqwest::Client,
    ids: &str,
) -> std::result::Result<reqwest::Response, reqwest::Error> {
    let form = [
        ("db", "sra"),
        ("id", ids),
        ("rettype", "runinfo"),
        ("retmode", "text"),
    ];
    send_with_retry("EUtils EFetch (POST)", || {
        client.post(EUTILS_EFETCH_URL).form(&form)
    })
    .await
}

/// Cheap pseudo-random jitter (0-500ms) without pulling in the `rand` crate.
fn rand_jitter_ms() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    (nanos % 500) as u64
}

/// Format preference for SRA downloads.
///
/// Controls the `capability` query parameter sent to the SDL API:
/// - `Sra` (default): no capability parameter, returns SRA Normalized from S3 ODP.
/// - `Sralite`: sends `capability=zqa:z`, returns SRA-lite from NCBI servers.
///
/// SRA-lite files are 2-10x smaller but use simplified quality scores
/// (Q30 pass-filter, Q3 reject).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FormatPreference {
    /// SRA Normalized (full quality scores). Default.
    #[default]
    Sra,
    /// SRA-lite (simplified quality scores, smaller files).
    Sralite,
}

/// A single download mirror for a resolved file.
#[derive(Debug, Clone)]
pub struct ResolvedMirror {
    /// Direct download URL.
    pub url: String,
    /// Service name (e.g. "ncbi", "s3", "gs").
    pub service: String,
}

/// Mirror preference by service label — lower sorts first.
///
/// Cloud mirrors beat NCBI on-premises servers for parallel chunked
/// downloads. This is the single ranking rule: downloads, `info`, `get`'s
/// "from [source]" line and the sidecars all go through
/// [`ResolvedFile::preferred_mirror`], so what is reported is what is used.
pub fn mirror_priority(service: &str) -> u8 {
    match service {
        "s3" | "s3-direct" => 0,
        "gs" => 1,
        s if s.contains("sra-ncbi") => 2,
        "ncbi" => 3,
        _ => 4,
    }
}

/// A resolved SRA file with download URLs and metadata.
#[derive(Debug, Clone)]
pub struct ResolvedFile {
    /// Download mirrors with service labels, filtered to freely accessible locations.
    pub mirrors: Vec<ResolvedMirror>,
    /// File size in bytes.
    pub size: u64,
    /// MD5 hex digest, if provided.
    pub md5: Option<String>,
    /// Whether this is an SRA-lite file (quality scores stripped).
    pub is_lite: bool,
}

impl ResolvedFile {
    /// The mirror a download will use: lowest [`mirror_priority`], ties
    /// broken by SDL order. `None` when there are no free mirrors.
    pub fn preferred_mirror(&self) -> Option<&ResolvedMirror> {
        self.mirrors
            .iter()
            .min_by_key(|m| mirror_priority(&m.service))
    }

    /// Every mirror except the preferred one, best first.
    pub fn alternate_mirrors(&self) -> Vec<&ResolvedMirror> {
        let mut all: Vec<&ResolvedMirror> = self.mirrors.iter().collect();
        all.sort_by_key(|m| mirror_priority(&m.service));
        all.into_iter().skip(1).collect()
    }
}

/// Read structure metadata from NCBI EUtils.
///
/// Queried from the EFetch RunInfo CSV endpoint, this provides authoritative
/// read structure information that is more reliable than parsing VDB metadata.
#[derive(Debug, Clone, Default)]
pub struct RunInfo {
    /// Number of reads per spot (1 for SINGLE, 2 for PAIRED).
    pub nreads: usize,
    /// Per-read average lengths (e.g. `[151, 151]` for paired 151bp).
    pub avg_read_len: Vec<u32>,
    /// Total bases per spot (sum of `avg_read_len`).
    pub spot_len: u32,
    /// Sequencing platform (e.g. "ILLUMINA", "LS454", "OXFORD_NANOPORE").
    pub platform: Option<String>,
    /// Total spot count reported by EUtils RunInfo (None if missing/unparseable).
    pub spots: Option<u64>,
    /// Library strategy (e.g. "WGS", "RNA-Seq", "ChIP-Seq").
    pub library_strategy: Option<String>,
    /// Library source (e.g. "GENOMIC", "TRANSCRIPTOMIC").
    pub library_source: Option<String>,
    /// Library selection (e.g. "RANDOM", "PCR").
    pub library_selection: Option<String>,
    /// Library layout (e.g. "SINGLE", "PAIRED").
    pub library_layout: Option<String>,
    /// Library name.
    pub library_name: Option<String>,
    /// Instrument model (e.g. "Illumina NovaSeq 6000").
    pub instrument_model: Option<String>,
    /// SRA Experiment accession (SRX).
    pub experiment: Option<String>,
    /// SRA Study accession (SRP).
    pub study: Option<String>,
    /// NCBI BioProject accession (PRJNA / PRJEB / PRJDB).
    pub bioproject: Option<String>,
    /// SRA Sample accession (SRS).
    pub sample: Option<String>,
    /// NCBI BioSample accession (SAMN / SAMEA / SAMD).
    pub biosample: Option<String>,
    /// Scientific name of organism.
    pub scientific_name: Option<String>,
    /// NCBI Taxonomy ID.
    pub tax_id: Option<u32>,
    /// Total bases in the run.
    pub bases: Option<u64>,
    /// File size in megabytes (reported by EUtils).
    pub size_mb: Option<u64>,
    /// Release date.
    pub release_date: Option<String>,
    /// Load date.
    pub load_date: Option<String>,
}

/// Resolved download information for a single accession.
#[derive(Debug, Clone)]
pub struct ResolvedAccession {
    /// The accession string.
    pub accession: String,
    /// The primary SRA data file.
    pub sra_file: ResolvedFile,
    /// Optional vdbcache companion file.
    pub vdbcache_file: Option<ResolvedFile>,
    /// Read structure from NCBI EUtils (may be `None` if the API call failed).
    pub run_info: Option<RunInfo>,
}

/// Client for the NCBI SDL (Service Discovery Layer) API.
pub struct SdlClient {
    http: reqwest::Client,
    /// RunInfo rows already seen (project resolution fetches the full
    /// RunInfo CSV just to list runs). `fetch_run_info_batch` serves these
    /// without another EFetch.
    run_info_cache: std::sync::Mutex<HashMap<String, RunInfo>>,
}

impl SdlClient {
    pub fn new() -> Self {
        Self::with_client(crate::http::default_client())
    }

    /// Construct a `SdlClient` that reuses an existing `reqwest::Client`.
    /// Prefer this when orchestrating multi-accession runs so the same
    /// connection pool (and TLS sessions) are reused across SDL, S3, and
    /// SRA downloads.
    pub fn with_client(http: reqwest::Client) -> Self {
        Self {
            http,
            run_info_cache: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Access the inner reqwest client (for pipeline reuse).
    pub fn http_client(&self) -> &reqwest::Client {
        &self.http
    }

    /// Resolve one or more accessions to download locations via the SDL API.
    ///
    /// The SDL API is GET-only (`?acc=SRR000001&acc=SRR000002`), so the request
    /// is split into chunks of [`SDL_BATCH_SIZE`] to keep each URL short enough
    /// to avoid HTTP 414 on large accession lists (#64). The per-chunk results
    /// are merged into a single [`SdlResponse`].
    /// When `format` is `Sralite`, appends `capability=zqa:z` to request
    /// SRA-lite files from the SDL API.
    pub async fn resolve(
        &self,
        accessions: &[String],
        format: FormatPreference,
    ) -> Result<SdlResponse> {
        let mut merged: Option<SdlResponse> = None;

        for chunk in accessions.chunks(SDL_BATCH_SIZE) {
            let resp = self.resolve_chunk(chunk, format).await?;
            match merged.as_mut() {
                Some(acc) => acc.results.extend(resp.results),
                None => merged = Some(resp),
            }
        }

        // Empty input → an empty response, preserving prior behavior.
        Ok(merged.unwrap_or_default())
    }

    /// Resolve a single chunk of accessions in one SDL GET request.
    async fn resolve_chunk(
        &self,
        accessions: &[String],
        format: FormatPreference,
    ) -> Result<SdlResponse> {
        let mut url = reqwest::Url::parse(SDL_URL).expect("invalid SDL URL");
        for acc in accessions {
            url.query_pairs_mut().append_pair("acc", acc);
        }
        if format == FormatPreference::Sralite {
            url.query_pairs_mut().append_pair("capability", "zqa:z");
        }

        tracing::debug!("SDL request: {url}");

        let resp = http_get_with_retry(&self.http, url.as_str())
            .await
            .map_err(|e| Error::Sdl {
                message: e.to_string(),
            })?;

        if !resp.status().is_success() {
            return Err(Error::Sdl {
                message: format!("HTTP {}", resp.status()),
            });
        }

        let body = resp.text().await.map_err(|e| Error::Sdl {
            message: e.to_string(),
        })?;
        tracing::debug!("SDL response: {body}");

        let parsed: SdlResponse = serde_json::from_str(&body)?;
        Ok(parsed)
    }

    /// Resolve a single accession and return a clean summary with URLs, size, MD5, etc.
    ///
    /// Also queries the NCBI EUtils API for read structure metadata (nreads,
    /// per-read lengths). This is used as the authoritative source for
    /// splitting paired-end reads when the SRA file lacks a `READ_LEN` column.
    pub async fn resolve_one(
        &self,
        accession: &str,
        format: FormatPreference,
    ) -> Result<ResolvedAccession> {
        let response = self.resolve(&[accession.to_string()], format).await?;

        let result = response
            .find_result(accession)
            .ok_or_else(|| Error::NotFound(accession.to_string()))?;

        if let Some(status) = result.status
            && status != 200
        {
            let msg = result.message.as_deref().unwrap_or("unknown error");
            return Err(Error::Sdl {
                message: format!("{accession}: SDL status {status} — {msg}"),
            });
        }

        let sra_sdl = result.find_sra_file().ok_or_else(|| Error::Sdl {
            message: format!("no SRA file found for {accession}"),
        })?;

        let sra_file = resolved_file_from_sdl(sra_sdl)?;

        let vdbcache_file = result
            .find_vdbcache_file()
            .and_then(|f| resolved_file_from_sdl(f).ok());

        // Fetch read structure from EUtils (non-fatal on failure).
        let run_info = self.fetch_run_info(accession).await;

        Ok(ResolvedAccession {
            accession: accession.to_string(),
            sra_file,
            vdbcache_file,
            run_info,
        })
    }

    /// Resolve multiple accessions in batch (one SDL call + one EUtils call).
    ///
    /// The outer `Result` fails if the SDL batch request itself fails.
    /// Individual per-accession failures (404, missing SRA file) are returned
    /// as `Err` entries in the inner `Vec`.
    pub async fn resolve_many(
        &self,
        accessions: &[String],
        format: FormatPreference,
    ) -> Result<Vec<Result<ResolvedAccession>>> {
        self.resolve_many_with(accessions, format, true).await
    }

    /// [`resolve_many`](Self::resolve_many), optionally skipping the EUtils
    /// RunInfo call. Callers that already hold RunInfo (or don't want it)
    /// avoid a redundant EFetch round-trip and its retry/backoff sleeps;
    /// `run_info` is `None` on every result when `fetch_run_info` is false.
    pub async fn resolve_many_with(
        &self,
        accessions: &[String],
        format: FormatPreference,
        fetch_run_info: bool,
    ) -> Result<Vec<Result<ResolvedAccession>>> {
        if accessions.is_empty() {
            return Ok(Vec::new());
        }

        // Single batched SDL call.
        let sdl_response = self.resolve(accessions, format).await?;

        // Single batched EUtils RunInfo call (non-fatal).
        let run_info_map = if fetch_run_info {
            self.fetch_run_info_batch(accessions).await
        } else {
            HashMap::new()
        };

        // Assemble per-accession results.
        let results = accessions
            .iter()
            .map(|acc| {
                let result = sdl_response
                    .find_result(acc)
                    .ok_or_else(|| Error::NotFound(acc.clone()))?;

                if let Some(status) = result.status
                    && status != 200
                {
                    let msg = result.message.as_deref().unwrap_or("unknown error");
                    return Err(Error::Sdl {
                        message: format!("{acc}: SDL status {status} — {msg}"),
                    });
                }

                let sra_sdl = result.find_sra_file().ok_or_else(|| Error::Sdl {
                    message: format!("no SRA file found for {acc}"),
                })?;

                let sra_file = resolved_file_from_sdl(sra_sdl)?;

                let vdbcache_file = result
                    .find_vdbcache_file()
                    .and_then(|f| resolved_file_from_sdl(f).ok());

                let run_info = run_info_map.get(acc).cloned();

                Ok(ResolvedAccession {
                    accession: acc.clone(),
                    sra_file,
                    vdbcache_file,
                    run_info,
                })
            })
            .collect();

        Ok(results)
    }

    /// Query NCBI EUtils EFetch RunInfo CSV for read structure metadata.
    ///
    /// Returns `None` on any failure (network, parse, unexpected format) —
    /// this is a best-effort enhancement, not a hard requirement.
    async fn fetch_run_info(&self, accession: &str) -> Option<RunInfo> {
        let map = self.fetch_run_info_batch(&[accession.to_string()]).await;
        map.into_values().next()
    }

    /// Batch-fetch RunInfo for multiple accessions in chunks of [`EFETCH_BATCH_SIZE`].
    ///
    /// Non-fatal: accessions that fail to resolve simply won't appear in the map.
    ///
    /// Completeness-aware retry: NCBI EFetch occasionally returns HTTP 200 with an
    /// *incomplete* runinfo CSV (some requested rows silently dropped under load).
    /// [`send_with_retry`] only retries 429/5xx, so a partial 200 passes through and
    /// the missing accessions surface as `?`/`-` placeholders in the info table. To
    /// heal that, after each round we re-fetch only the accessions still absent from
    /// the result map, with bounded exponential backoff (1s, 2s, 4s + jitter). This
    /// also covers whole-chunk failures, since those accessions simply stay pending.
    /// Genuinely metadata-less runs remain `None` after the bound — no infinite loop.
    pub async fn fetch_run_info_batch(&self, accessions: &[String]) -> HashMap<String, RunInfo> {
        let mut result = HashMap::new();
        let mut pending: Vec<String> = Vec::new();
        {
            let cache = self
                .run_info_cache
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for acc in accessions {
                match cache.get(acc) {
                    Some(ri) => {
                        result.insert(acc.clone(), ri.clone());
                    }
                    None => pending.push(acc.clone()),
                }
            }
        }

        for attempt in 0..=MAX_API_RETRIES {
            for chunk in pending.chunks(EFETCH_BATCH_SIZE) {
                let ids = chunk.join(",");

                tracing::debug!("EUtils RunInfo batch request ({} accessions)", chunk.len());

                let resp = match efetch_runinfo_post(&self.http, &ids).await {
                    Ok(r) => r,
                    Err(e) => {
                        tracing::warn!("EUtils RunInfo batch request failed: {e}");
                        continue;
                    }
                };

                if !resp.status().is_success() {
                    tracing::warn!("EUtils RunInfo batch HTTP {}", resp.status());
                    continue;
                }

                let body = match resp.text().await {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::warn!("EUtils RunInfo batch body read failed: {e}");
                        continue;
                    }
                };

                tracing::debug!("EUtils RunInfo batch response: {body}");

                result.extend(parse_run_info_csv_multi(&body));
            }

            // Re-fetch only the accessions still missing from the result map.
            pending = missing_accessions(accessions, &result);
            if pending.is_empty() {
                break;
            }

            if attempt < MAX_API_RETRIES {
                let base = std::time::Duration::from_secs(1 << attempt);
                let delay = base + std::time::Duration::from_millis(rand_jitter_ms());
                tracing::info!(
                    "EUtils RunInfo incomplete: {} accession(s) missing, retry {}/{MAX_API_RETRIES} in {delay:?}",
                    pending.len(),
                    attempt + 1
                );
                tokio::time::sleep(delay).await;
            }
        }

        if !pending.is_empty() {
            tracing::warn!(
                "EUtils RunInfo unresolved for {} accession(s) after {MAX_API_RETRIES} retries",
                pending.len()
            );
        }

        result
    }

    /// Resolve a project/study accession to a list of run accession strings.
    ///
    /// Uses ESearch to find SRA UIDs for the project, then EFetch RunInfo CSV
    /// to extract the individual run accessions (SRR/ERR/DRR).
    pub async fn resolve_project(&self, project: &ProjectAccession) -> Result<Vec<String>> {
        let accession = project.to_string();

        // Build the ESearch query term based on accession type.
        let term = match project.kind {
            ProjectKind::Study => format!("{accession}[accn]"),
            ProjectKind::BioProject => format!("{accession}[bioproject]"),
            ProjectKind::Experiment | ProjectKind::Sample => format!("{accession}[accn]"),
            ProjectKind::BioSample => format!("{accession}[biosample]"),
        };

        tracing::info!("{accession}: resolving project to run accessions via EUtils");

        // Step 1: ESearch to get SRA UIDs.
        let search_url =
            format!("{EUTILS_ESEARCH_URL}?db=sra&term={term}&retmax=10000&retmode=json");
        tracing::debug!("ESearch request: {search_url}");

        let resp = http_get_with_retry(&self.http, &search_url)
            .await
            .map_err(|e| Error::Sdl {
                message: format!("{accession}: ESearch request failed: {e}"),
            })?;

        if !resp.status().is_success() {
            return Err(Error::Sdl {
                message: format!("{accession}: ESearch HTTP {}", resp.status()),
            });
        }

        let body: serde_json::Value = resp.json().await.map_err(|e| Error::Sdl {
            message: format!("{accession}: ESearch JSON parse failed: {e}"),
        })?;

        tracing::debug!("ESearch response: {body}");

        let id_list = body["esearchresult"]["idlist"]
            .as_array()
            .ok_or_else(|| Error::Sdl {
                message: format!("{accession}: ESearch returned no idlist"),
            })?;

        if id_list.is_empty() {
            return Err(Error::NotFound(format!(
                "{accession} — verify the accession exists at https://www.ncbi.nlm.nih.gov/sra/?term={accession}"
            )));
        }

        let uids: Vec<String> = id_list
            .iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .collect();

        tracing::debug!("{accession}: ESearch found {} SRA UIDs", uids.len());

        // Step 2: EFetch RunInfo CSV in batches to get run accessions.
        let mut run_accessions = Vec::new();

        for chunk in uids.chunks(EFETCH_BATCH_SIZE) {
            let ids = chunk.join(",");

            tracing::debug!("EFetch RunInfo batch request ({} UIDs)", chunk.len());

            let resp = efetch_runinfo_post(&self.http, &ids)
                .await
                .map_err(|e| Error::Sdl {
                    message: format!("{accession}: EFetch request failed: {e}"),
                })?;

            if !resp.status().is_success() {
                return Err(Error::Sdl {
                    message: format!("{accession}: EFetch HTTP {}", resp.status()),
                });
            }

            let csv_body = resp.text().await.map_err(|e| Error::Sdl {
                message: format!("{accession}: EFetch body read failed: {e}"),
            })?;

            let runs = parse_run_accessions_from_csv(&csv_body);
            run_accessions.extend(runs);
            // The CSV already carries the read structure; keep it so the
            // per-run resolve doesn't EFetch the same rows again.
            self.run_info_cache
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .extend(parse_run_info_csv_multi(&csv_body));
        }

        if run_accessions.is_empty() {
            return Err(Error::NotFound(format!(
                "{accession} — project exists but contains no run accessions"
            )));
        }

        run_accessions.sort();
        run_accessions.dedup();

        tracing::info!(
            "{accession}: resolved to {} run accession(s)",
            run_accessions.len()
        );

        Ok(run_accessions)
    }
}

/// Return the requested accessions not yet present as keys in `resolved`,
/// preserving the original request order. Used to drive the completeness-aware
/// retry in [`SdlClient::fetch_run_info_batch`].
fn missing_accessions(requested: &[String], resolved: &HashMap<String, RunInfo>) -> Vec<String> {
    requested
        .iter()
        .filter(|acc| !resolved.contains_key(*acc))
        .cloned()
        .collect()
}

/// Parse an EFetch RunInfo CSV with multiple data rows into a map of accession → RunInfo.
///
/// The CSV has a header row followed by one data row per run. We need the `Run`
/// column as key, and `LibraryLayout` + `avgLength` to build each `RunInfo`.
/// Rows that fail to parse are silently skipped.
fn parse_run_info_csv_multi(body: &str) -> HashMap<String, RunInfo> {
    let mut result = HashMap::new();
    let mut lines = body.lines().filter(|l| !l.trim().is_empty());

    let Some(header) = lines.next() else {
        return result;
    };

    let headers: Vec<&str> = header.split(',').collect();
    let col = |name: &str| headers.iter().position(|h| *h == name);

    let Some(layout_idx) = col("LibraryLayout") else {
        return result;
    };
    let Some(avg_len_idx) = col("avgLength") else {
        return result;
    };
    let run_idx = col("Run");
    let platform_idx = col("Platform");
    let spots_idx = col("spots");
    let library_strategy_idx = col("LibraryStrategy");
    let library_source_idx = col("LibrarySource");
    let library_selection_idx = col("LibrarySelection");
    let library_name_idx = col("LibraryName");
    let model_idx = col("Model");
    let experiment_idx = col("Experiment");
    let study_idx = col("SRAStudy");
    let bioproject_idx = col("BioProject");
    let sample_idx = col("Sample");
    let biosample_idx = col("BioSample");
    let scientific_name_idx = col("ScientificName");
    let tax_id_idx = col("TaxID");
    let bases_idx = col("bases");
    let size_mb_idx = col("size_MB");
    let release_date_idx = col("ReleaseDate");
    let load_date_idx = col("LoadDate");

    for data in lines {
        let values: Vec<&str> = data.split(',').collect();
        if values.len() != headers.len() {
            continue;
        }

        let accession = run_idx
            .and_then(|i| values.get(i).copied())
            .unwrap_or("")
            .to_string();
        if accession.is_empty() {
            continue;
        }

        let Some(layout) = values.get(layout_idx).copied() else {
            continue;
        };
        let Some(avg_length) = values.get(avg_len_idx).and_then(|v| v.parse::<u32>().ok()) else {
            continue;
        };

        let nreads = match layout {
            "PAIRED" => 2usize,
            "SINGLE" => 1,
            other => {
                tracing::warn!("{accession}: unknown LibraryLayout '{other}', defaulting to 1");
                1
            }
        };

        // NCBI often reports avgLength=0 (the stat was never populated, common
        // for ENA-mirrored runs). That only affects the read-length *fallback*,
        // which the VDB's own READ_LEN column overrides — so keep all the other
        // metadata and leave avg_read_len empty rather than dropping the run.
        let per_read = avg_length / nreads as u32;
        let avg_read_len = if per_read == 0 {
            tracing::debug!("{accession}: avgLength=0; read lengths from VDB");
            Vec::new()
        } else {
            let mut v = vec![per_read; nreads];
            let used = per_read * nreads as u32;
            if used < avg_length
                && let Some(last) = v.last_mut()
            {
                *last += avg_length - used;
            }
            v
        };

        let platform = platform_idx
            .and_then(|i| values.get(i).copied())
            .filter(|s| !s.is_empty())
            .map(String::from);

        let spots = spots_idx.and_then(|i| values.get(i).and_then(|v| v.parse::<u64>().ok()));

        // Helper closure: copy column value as Option<String>, treating empty as None.
        let opt_str = |idx: Option<usize>| -> Option<String> {
            idx.and_then(|i| values.get(i).copied())
                .filter(|s| !s.is_empty())
                .map(String::from)
        };
        let opt_u64 = |idx: Option<usize>| -> Option<u64> {
            idx.and_then(|i| values.get(i).and_then(|v| v.parse::<u64>().ok()))
        };
        let opt_u32 = |idx: Option<usize>| -> Option<u32> {
            idx.and_then(|i| values.get(i).and_then(|v| v.parse::<u32>().ok()))
        };

        let library_strategy = opt_str(library_strategy_idx);
        let library_source = opt_str(library_source_idx);
        let library_selection = opt_str(library_selection_idx);
        let library_layout = if layout.is_empty() {
            None
        } else {
            Some(layout.to_string())
        };
        let library_name = opt_str(library_name_idx);
        let instrument_model = opt_str(model_idx);
        let experiment = opt_str(experiment_idx);
        let study = opt_str(study_idx);
        let bioproject = opt_str(bioproject_idx);
        let sample = opt_str(sample_idx);
        let biosample = opt_str(biosample_idx);
        let scientific_name = opt_str(scientific_name_idx);
        let tax_id = opt_u32(tax_id_idx);
        let bases = opt_u64(bases_idx);
        let size_mb = opt_u64(size_mb_idx);
        let release_date = opt_str(release_date_idx);
        let load_date = opt_str(load_date_idx);

        tracing::debug!(
            "{accession}: EUtils RunInfo: layout={layout}, avgLength={avg_length}, \
             nreads={nreads}, per_read_len={avg_read_len:?}, platform={platform:?}, spots={spots:?}",
        );

        result.insert(
            accession,
            RunInfo {
                nreads,
                avg_read_len,
                spot_len: avg_length,
                platform,
                spots,
                library_strategy,
                library_source,
                library_selection,
                library_layout,
                library_name,
                instrument_model,
                experiment,
                study,
                bioproject,
                sample,
                biosample,
                scientific_name,
                tax_id,
                bases,
                size_mb,
                release_date,
                load_date,
            },
        );
    }

    result
}

/// Parse the EFetch RunInfo CSV to extract read structure for a single accession.
///
/// Thin wrapper around [`parse_run_info_csv_multi`] that looks up the given accession.
#[cfg(test)]
fn parse_run_info_csv(body: &str, accession: &str) -> Option<RunInfo> {
    let mut map = parse_run_info_csv_multi(body);
    map.remove(accession)
}

/// Parse run accessions from an EFetch RunInfo CSV body.
///
/// Extracts the `Run` column from each data row. Rows with empty or missing
/// `Run` values are silently skipped.
fn parse_run_accessions_from_csv(body: &str) -> Vec<String> {
    let mut lines = body.lines().filter(|l| !l.trim().is_empty());
    let Some(header) = lines.next() else {
        return Vec::new();
    };

    let headers: Vec<&str> = header.split(',').collect();
    let run_idx = match headers.iter().position(|h| *h == "Run") {
        Some(i) => i,
        None => return Vec::new(),
    };

    lines
        .filter_map(|line| {
            let fields: Vec<&str> = line.split(',').collect();
            let run = fields.get(run_idx).copied().unwrap_or("");
            if run.is_empty() {
                None
            } else {
                Some(run.to_string())
            }
        })
        .collect()
}

/// Extract a [`ResolvedFile`] from an [`SdlFile`] response entry.
pub(crate) fn resolved_file_from_sdl(sdl_file: &SdlFile) -> Result<ResolvedFile> {
    let mut mirrors: Vec<ResolvedMirror> = sdl_file
        .locations
        .iter()
        .filter(|loc| !loc.ce_required && !loc.pay_required)
        .map(|loc| ResolvedMirror {
            url: loc.link.clone(),
            service: loc.service.clone().unwrap_or_else(|| "unknown".into()),
        })
        .collect();
    // Stable sort: best mirror first, SDL order kept among equals, so even
    // code that reads `mirrors[0]` agrees with `preferred_mirror()`.
    mirrors.sort_by_key(|m| mirror_priority(&m.service));

    let size = sdl_file.size_bytes().unwrap_or(0);
    let md5 = sdl_file.md5.clone();
    let is_lite = sdl_file.noqual;

    Ok(ResolvedFile {
        mirrors,
        size,
        md5,
        is_lite,
    })
}

impl Default for SdlClient {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_sdl_file(
        file_type: &str,
        noqual: bool,
        size: Option<u64>,
        locations: Vec<SdlLocation>,
    ) -> SdlFile {
        SdlFile {
            file_type: file_type.to_string(),
            name: None,
            accession: None,
            object: None,
            size,
            md5: None,
            format: None,
            modification_date: None,
            noqual,
            locations,
        }
    }

    fn make_location(service: &str, ce: bool, pay: bool) -> SdlLocation {
        SdlLocation {
            link: format!("https://{service}.example.com/file"),
            service: Some(service.to_string()),
            region: None,
            expiration_date: None,
            ce_required: ce,
            pay_required: pay,
        }
    }

    #[test]
    fn resolved_file_filters_paid_mirrors() {
        let sdl = make_sdl_file(
            "sra",
            false,
            Some(1000),
            vec![
                make_location("s3", false, false),
                make_location("gs", true, false),   // CE required
                make_location("ncbi", false, true), // pay required
            ],
        );
        let resolved = resolved_file_from_sdl(&sdl).unwrap();
        assert_eq!(resolved.mirrors.len(), 1);
        assert_eq!(resolved.mirrors[0].service, "s3");
    }

    #[test]
    fn resolved_file_keeps_free_mirrors() {
        let sdl = make_sdl_file(
            "sra",
            false,
            Some(5000),
            vec![
                make_location("s3", false, false),
                make_location("ncbi", false, false),
            ],
        );
        let resolved = resolved_file_from_sdl(&sdl).unwrap();
        assert_eq!(resolved.mirrors.len(), 2);
        assert_eq!(resolved.size, 5000);
    }

    #[test]
    fn resolved_file_orders_mirrors_by_priority() {
        // SDL lists the on-prem NCBI mirror first; the cloud one must win.
        let sdl = make_sdl_file(
            "sra",
            false,
            Some(1000),
            vec![
                make_location("ncbi", false, false),
                make_location("gs", false, false),
                make_location("s3", false, false),
            ],
        );
        let resolved = resolved_file_from_sdl(&sdl).unwrap();
        let services: Vec<&str> = resolved
            .mirrors
            .iter()
            .map(|m| m.service.as_str())
            .collect();
        assert_eq!(services, ["s3", "gs", "ncbi"]);
    }

    #[test]
    fn preferred_mirror_matches_download_choice() {
        let file = ResolvedFile {
            mirrors: vec![
                ResolvedMirror {
                    url: "https://ncbi.example.com/f".into(),
                    service: "ncbi".into(),
                },
                ResolvedMirror {
                    url: "https://s3.example.com/f".into(),
                    service: "s3".into(),
                },
            ],
            size: 1,
            md5: None,
            is_lite: false,
        };
        // Unsorted input (as tests and other constructors may build it).
        assert_eq!(file.preferred_mirror().unwrap().service, "s3");
        let alts: Vec<&str> = file
            .alternate_mirrors()
            .iter()
            .map(|m| m.service.as_str())
            .collect();
        assert_eq!(alts, ["ncbi"]);
    }

    #[test]
    fn preferred_mirror_none_when_empty() {
        let file = ResolvedFile {
            mirrors: vec![],
            size: 0,
            md5: None,
            is_lite: false,
        };
        assert!(file.preferred_mirror().is_none());
        assert!(file.alternate_mirrors().is_empty());
    }

    #[test]
    fn resolved_file_lite_flag() {
        let sdl = make_sdl_file("sra", true, Some(1000), vec![]);
        let resolved = resolved_file_from_sdl(&sdl).unwrap();
        assert!(resolved.is_lite);
    }

    // -----------------------------------------------------------------------
    // RunInfo CSV parsing
    // -----------------------------------------------------------------------

    #[test]
    fn parse_run_info_paired() {
        let csv = "Run,spots,bases,avgLength,LibraryLayout\n\
                   SRR17778092,506446387,152946808874,302,PAIRED\n";
        let ri = parse_run_info_csv(csv, "SRR17778092").unwrap();
        assert_eq!(ri.nreads, 2);
        assert_eq!(ri.spot_len, 302);
        assert_eq!(ri.avg_read_len, vec![151, 151]);
        assert_eq!(ri.spots, Some(506_446_387));
    }

    #[test]
    fn parse_run_info_missing_spots_column() {
        let csv = "Run,avgLength,LibraryLayout\nTEST,150,SINGLE\n";
        let ri = parse_run_info_csv(csv, "TEST").unwrap();
        assert_eq!(ri.spots, None);
    }

    #[test]
    fn parse_run_info_single() {
        let csv = "Run,avgLength,LibraryLayout\n\
                   SRR000001,150,SINGLE\n";
        let ri = parse_run_info_csv(csv, "SRR000001").unwrap();
        assert_eq!(ri.nreads, 1);
        assert_eq!(ri.spot_len, 150);
        assert_eq!(ri.avg_read_len, vec![150]);
    }

    #[test]
    fn parse_run_info_odd_avg_length() {
        // avgLength=301 for PAIRED → 150 + 151
        let csv = "Run,avgLength,LibraryLayout\nTEST,301,PAIRED\n";
        let ri = parse_run_info_csv(csv, "TEST").unwrap();
        assert_eq!(ri.nreads, 2);
        assert_eq!(ri.avg_read_len, vec![150, 151]);
        assert_eq!(ri.spot_len, 301);
    }

    #[test]
    fn parse_run_info_missing_layout() {
        let csv = "Run,avgLength\nTEST,302\n";
        assert!(parse_run_info_csv(csv, "TEST").is_none());
    }

    #[test]
    fn parse_run_info_empty_body() {
        assert!(parse_run_info_csv("", "test").is_none());
    }

    #[test]
    fn parse_run_info_header_only() {
        let csv = "Run,avgLength,LibraryLayout\n";
        assert!(parse_run_info_csv(csv, "test").is_none());
    }

    #[test]
    fn parse_run_info_multi_rows() {
        let csv = "Run,spots,bases,avgLength,LibraryLayout\n\
                   SRR111,100,200,302,PAIRED\n\
                   SRR222,200,400,150,SINGLE\n";
        let map = parse_run_info_csv_multi(csv);
        assert_eq!(map.len(), 2);
        let r1 = map.get("SRR111").unwrap();
        assert_eq!(r1.nreads, 2);
        assert_eq!(r1.spot_len, 302);
        assert_eq!(r1.avg_read_len, vec![151, 151]);
        let r2 = map.get("SRR222").unwrap();
        assert_eq!(r2.nreads, 1);
        assert_eq!(r2.spot_len, 150);
        assert_eq!(r2.avg_read_len, vec![150]);
    }

    #[tokio::test]
    async fn run_info_batch_served_from_project_cache_without_network() {
        let client = SdlClient::new();
        client.run_info_cache.lock().unwrap().insert(
            "SRR111".into(),
            RunInfo {
                spots: Some(7),
                ..Default::default()
            },
        );
        // Everything requested is cached, so no EFetch (and no retry sleep)
        // can happen; a network attempt would at best return an empty map.
        let got = client.fetch_run_info_batch(&["SRR111".to_string()]).await;
        assert_eq!(got.get("SRR111").and_then(|r| r.spots), Some(7));
    }

    #[test]
    fn missing_accessions_identifies_dropped_rows() {
        // Simulates a partial EFetch 200: SRR222 dropped from the response.
        let requested = vec!["SRR111".into(), "SRR222".into(), "SRR333".into()];
        let csv = "Run,spots,bases,avgLength,LibraryLayout\n\
                   SRR111,100,200,302,PAIRED\n\
                   SRR333,300,600,150,SINGLE\n";
        let resolved = parse_run_info_csv_multi(csv);
        assert_eq!(missing_accessions(&requested, &resolved), vec!["SRR222"]);
    }

    #[test]
    fn missing_accessions_empty_when_complete() {
        // A second round that fills in the gap converges to nothing pending.
        let requested = vec!["SRR111".into(), "SRR222".into()];
        let mut resolved =
            parse_run_info_csv_multi("Run,avgLength,LibraryLayout\nSRR111,302,PAIRED\n");
        assert_eq!(missing_accessions(&requested, &resolved), vec!["SRR222"]);
        resolved.extend(parse_run_info_csv_multi(
            "Run,avgLength,LibraryLayout\nSRR222,150,SINGLE\n",
        ));
        assert!(missing_accessions(&requested, &resolved).is_empty());
    }

    #[test]
    fn parse_run_info_zero_avg_length_keeps_metadata() {
        // NCBI reports avgLength=0 for many runs; the run should still be kept
        // with its other metadata, just with an empty avg_read_len fallback.
        let csv = "Run,spots,avgLength,LibraryLayout,Platform\n\
                   ERR13385430,1000,0,PAIRED,ILLUMINA\n";
        let map = parse_run_info_csv_multi(csv);
        let ri = map
            .get("ERR13385430")
            .expect("run kept despite avgLength=0");
        assert!(ri.avg_read_len.is_empty());
        assert_eq!(ri.spot_len, 0);
        assert_eq!(ri.nreads, 2);
        assert_eq!(ri.spots, Some(1000));
        assert_eq!(ri.platform.as_deref(), Some("ILLUMINA"));
    }

    // -----------------------------------------------------------------------
    // Run accession extraction from RunInfo CSV
    // -----------------------------------------------------------------------

    #[test]
    fn parse_run_accessions_multiple_rows() {
        let csv = "Run,spots,bases,avgLength,LibraryLayout\n\
                   SRR1234567,100,200,150,PAIRED\n\
                   SRR1234568,200,400,150,PAIRED\n\
                   SRR1234569,300,600,150,SINGLE\n";
        let runs = parse_run_accessions_from_csv(csv);
        assert_eq!(runs, vec!["SRR1234567", "SRR1234568", "SRR1234569"]);
    }

    #[test]
    fn parse_run_accessions_empty_csv() {
        assert!(parse_run_accessions_from_csv("").is_empty());
    }

    #[test]
    fn parse_run_accessions_header_only() {
        let csv = "Run,spots\n";
        assert!(parse_run_accessions_from_csv(csv).is_empty());
    }

    #[test]
    fn parse_run_accessions_no_run_column() {
        let csv = "spots,bases\n100,200\n";
        assert!(parse_run_accessions_from_csv(csv).is_empty());
    }

    #[test]
    fn parse_run_info_full_columns() {
        // Header order chosen to mirror NCBI's EUtils RunInfo CSV. All 17 new
        // optional columns are present so we can assert every field round-trips.
        let csv = "Run,ReleaseDate,LoadDate,spots,bases,spots_with_mates,avgLength,\
                   size_MB,AssemblyName,download_path,Experiment,LibraryName,\
                   LibraryStrategy,LibrarySelection,LibrarySource,LibraryLayout,\
                   InsertSize,InsertDev,Platform,Model,SRAStudy,BioProject,Study_Pubmed_Id,\
                   ProjectID,Sample,BioSample,SampleType,TaxID,ScientificName,\
                   SampleName,g1k_pop_code,source,g1k_analysis_group,Subject_ID,\
                   Sex,Disease,Tumor,Affection_Status,Analyte_Type,Histological_Type,\
                   Body_Site,CenterName,Submission,dbgap_study_accession,Consent,\
                   RunHash,ReadHash\n\
                   SRR9999999,2024-01-15,2024-01-20,123456,37000000,123456,300,\
                   42,,https://example.com/SRR9999999.sra,SRX111222,my_library,\
                   RNA-Seq,cDNA,TRANSCRIPTOMIC,PAIRED,0,0,ILLUMINA,Illumina NovaSeq 6000,\
                   SRP000111,PRJNA000222,0,222,SRS000333,SAMN00000444,simple,9606,\
                   Homo sapiens,sample-name,,size,RANDOM,subj1,female,,no,affected,\
                   RNA,normal,blood,GEO,SRA000555,,public,abc,def\n";
        let ri = parse_run_info_csv(csv, "SRR9999999").expect("row parses");

        // Pre-existing fields still work.
        assert_eq!(ri.nreads, 2);
        assert_eq!(ri.spot_len, 300);
        assert_eq!(ri.avg_read_len, vec![150, 150]);
        assert_eq!(ri.spots, Some(123_456));
        assert_eq!(ri.platform.as_deref(), Some("ILLUMINA"));

        // All 17 new fields populated as expected.
        assert_eq!(ri.library_strategy.as_deref(), Some("RNA-Seq"));
        assert_eq!(ri.library_source.as_deref(), Some("TRANSCRIPTOMIC"));
        assert_eq!(ri.library_selection.as_deref(), Some("cDNA"));
        assert_eq!(ri.library_layout.as_deref(), Some("PAIRED"));
        assert_eq!(ri.library_name.as_deref(), Some("my_library"));
        assert_eq!(
            ri.instrument_model.as_deref(),
            Some("Illumina NovaSeq 6000")
        );
        assert_eq!(ri.experiment.as_deref(), Some("SRX111222"));
        assert_eq!(ri.study.as_deref(), Some("SRP000111"));
        assert_eq!(ri.bioproject.as_deref(), Some("PRJNA000222"));
        assert_eq!(ri.sample.as_deref(), Some("SRS000333"));
        assert_eq!(ri.biosample.as_deref(), Some("SAMN00000444"));
        assert_eq!(ri.scientific_name.as_deref(), Some("Homo sapiens"));
        assert_eq!(ri.tax_id, Some(9606));
        assert_eq!(ri.bases, Some(37_000_000));
        assert_eq!(ri.size_mb, Some(42));
        assert_eq!(ri.release_date.as_deref(), Some("2024-01-15"));
        assert_eq!(ri.load_date.as_deref(), Some("2024-01-20"));
    }

    #[test]
    fn run_info_default_is_all_none() {
        let ri = RunInfo::default();
        assert_eq!(ri.nreads, 0);
        assert!(ri.avg_read_len.is_empty());
        assert_eq!(ri.spot_len, 0);
        assert!(ri.platform.is_none());
        assert!(ri.library_strategy.is_none());
        assert!(ri.biosample.is_none());
        assert!(ri.tax_id.is_none());
    }

    // -----------------------------------------------------------------------
    // SDL request chunking (regression guard for #64: HTTP 414 URI Too Long)
    // -----------------------------------------------------------------------

    /// Build the SDL GET URL exactly as `resolve_chunk` does, so the test
    /// guards the real request the server sees.
    fn sdl_chunk_url(accessions: &[String], format: FormatPreference) -> String {
        let mut url = reqwest::Url::parse(SDL_URL).expect("invalid SDL URL");
        for acc in accessions {
            url.query_pairs_mut().append_pair("acc", acc);
        }
        if format == FormatPreference::Sralite {
            url.query_pairs_mut().append_pair("capability", "zqa:z");
        }
        url.to_string()
    }

    #[test]
    fn sdl_full_batch_url_stays_well_under_server_limits() {
        // A full chunk of long-ish accessions must produce a URL comfortably
        // below the ~8 KB limit servers reject with 414. We assert < 2 KB.
        let accessions: Vec<String> = (0..SDL_BATCH_SIZE).map(|i| format!("SRR{i:09}")).collect();
        let url = sdl_chunk_url(&accessions, FormatPreference::Sralite);
        assert!(
            url.len() < 2048,
            "SDL chunk URL is {} bytes, expected < 2048",
            url.len()
        );
    }

    #[test]
    fn sdl_chunking_covers_all_accessions_without_loss() {
        // Mirrors resolve()'s chunk loop: every accession lands in exactly one
        // chunk, no duplicates, order preserved across chunk boundaries.
        let accessions: Vec<String> = (0..1650).map(|i| format!("SRR{i:09}")).collect();
        let chunks: Vec<&[String]> = accessions.chunks(SDL_BATCH_SIZE).collect();

        assert_eq!(chunks.len(), 1650usize.div_ceil(SDL_BATCH_SIZE));
        let flattened: Vec<&String> = chunks.iter().flat_map(|c| c.iter()).collect();
        assert_eq!(flattened.len(), accessions.len());
        assert!(flattened.iter().zip(&accessions).all(|(a, b)| *a == b));
    }

    #[test]
    fn sdl_response_merge_preserves_lookups_across_chunks() {
        // resolve() extends results across chunks; find_result must locate an
        // accession regardless of which chunk it came from.
        let chunk_a: SdlResponse = serde_json::from_str(
            r#"{"version":"2","status":200,"result":[{"query":"SRR000001"}]}"#,
        )
        .unwrap();
        let chunk_b: SdlResponse =
            serde_json::from_str(r#"{"result":[{"query":"SRR000002"}]}"#).unwrap();

        let mut merged = chunk_a;
        merged.results.extend(chunk_b.results);

        assert!(merged.find_result("SRR000001").is_some());
        assert!(merged.find_result("SRR000002").is_some());
        assert!(merged.find_result("SRR999999").is_none());
    }
}
