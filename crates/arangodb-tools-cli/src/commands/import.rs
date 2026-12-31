//! The `arangox import` subcommand.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use arangodb_client::{CollectionKind, ImportOptions, OnDuplicate};
use arangodb_import::{
    decompress, parse_char, read_documents_with_dialect, run_import_with_checkpoint,
    validate_edge_documents, ArangoBatchSender, BatchSender, CheckpointConfig, ColumnTransforms,
    DelimitedOptions, ImportFormat, SkippedEdges,
};
use arangodb_tools_core::config::{BatchConfig, ConcurrencyConfig};
use arangodb_tools_core::progress::ProgressSnapshot;
use arangodb_tools_core::RetryStats;
use arangodb_tools_core::{Error, Result};
use clap::{Args, ValueEnum};
use futures::StreamExt;
use tokio::io::AsyncRead;
use tokio_util::io::StreamReader;

use super::connection::ConnectionArgs;
use super::CompressionArg;
use crate::output::Reporter;

/// Arguments for `arangox import`.
#[derive(Debug, Args)]
pub(crate) struct ImportArgs {
    #[command(flatten)]
    pub connection: ConnectionArgs,

    /// Target collection name.
    #[arg(long)]
    pub collection: String,

    /// Input: a file path, `-` for standard input, or a storage URI
    /// (`file://`, `s3://`, `seaweed+s3://`, `gs://`, `az://`). Storage
    /// credentials come from the provider's environment variables.
    #[arg(long)]
    pub input: String,

    /// Input format. Inferred from the file extension when omitted; required
    /// when reading from standard input.
    #[arg(long, value_name = "FORMAT")]
    pub format: Option<String>,

    /// Input compression. `auto` detects gzip/zstd from the file extension
    /// (and assumes none for stdin).
    #[arg(long, value_enum, default_value_t = CompressionArg::Auto)]
    pub compression: CompressionArg,

    /// Create the collection if it does not exist.
    #[arg(long)]
    pub create_collection: bool,

    /// Treat the collection as an edge collection (implies edge semantics when
    /// creating it).
    #[arg(long)]
    pub edge: bool,

    /// How to handle documents whose `_key` already exists.
    #[arg(long, value_enum, default_value_t = DuplicateMode::Error)]
    pub on_duplicate: DuplicateMode,

    /// Empty the collection once, before the first batch. Not atomic: if the
    /// import then fails, the old documents are gone and the load is partial.
    /// Resuming from a checkpoint does not empty it again.
    #[arg(long)]
    pub overwrite: bool,

    /// Detect `null`, `true`, `false` and numbers in CSV/TSV, rather than
    /// keeping every field as text.
    ///
    /// On by default. Pass `--convert false` to load every column as a string,
    /// which is what you want when identifiers must compare exactly: detection
    /// is per value, so one column can otherwise hold `"0123456789"` in one row
    /// and the number `5551234` in the next. `--datatype` is more specific and
    /// still overrides this per column.
    #[arg(long, value_name = "BOOL", default_value_t = true, action = clap::ArgAction::Set)]
    pub convert: bool,

    /// Text that stands for NULL in CSV/TSV, such as `\N` or `NULL`.
    ///
    /// A field exactly equal to it is stored as null in every column, whatever
    /// its `--datatype`. Pick text that never occurs as real data: a quoted
    /// field with the same text is null too. Quote it for the shell, since an
    /// unquoted `\N` reaches this tool as `N`. An empty string (`''`) makes
    /// every empty field null.
    #[arg(long, value_name = "TEXT")]
    pub null_value: Option<String>,

    /// Field separator for CSV/TSV. Defaults to `,` for CSV and a tab for TSV.
    ///
    /// One character, or an escape: `\t`, `\n`, `\r`, `\\`, `\0`.
    #[arg(long, value_name = "CHAR")]
    pub separator: Option<String>,

    /// Quote character for CSV/TSV (default `"`).
    #[arg(long, value_name = "CHAR")]
    pub quote: Option<String>,

    /// Use `\` to escape quotes, rather than CSV's doubled quote (`""`).
    #[arg(long)]
    pub backslash_escape: bool,

    /// Discard this many lines before the header is read (CSV/TSV).
    #[arg(long, value_name = "N", default_value_t = 0)]
    pub skip_lines: u64,

    /// Read the CSV/TSV header from this file; the data file then has none.
    #[arg(long, value_name = "FILE")]
    pub headers_file: Option<String>,

    /// Load a row whose field count differs from the header's.
    ///
    /// Without this, such a row is an error. With it, a short row gives a
    /// document with attributes missing and a long row loses its extra fields,
    /// and neither shows up in a count.
    #[arg(long)]
    pub ignore_missing: bool,

    /// Force a CSV/TSV column to a type: `COLUMN=string|number|boolean`.
    ///
    /// Repeatable. Overrides the automatic type detection for that column.
    /// `_key`, `_from`, `_to` and `_id` are always strings and need no entry.
    #[arg(long, value_name = "COLUMN=TYPE")]
    pub datatype: Vec<String>,

    /// Rename a CSV/TSV column: `SOURCE=TARGET`.
    ///
    /// Repeatable. Applied after --merge-attributes, so a template may use a
    /// column this also renames.
    #[arg(long, value_name = "SOURCE=TARGET")]
    pub translate: Vec<String>,

    /// Build an attribute from other columns: `TARGET=[col1]_[col2]`.
    ///
    /// Repeatable. Bracketed names are column references; everything else is
    /// literal text. Source columns are kept.
    #[arg(long, value_name = "TARGET=TEMPLATE")]
    pub merge_attributes: Vec<String>,

    /// Drop a CSV/TSV column: the column name.
    ///
    /// Repeatable. Useful for projecting an edge file out of a wide table.
    #[arg(long, value_name = "COLUMN")]
    pub remove_attribute: Vec<String>,

    /// Prefix applied to unqualified `_from` values (edge imports).
    #[arg(long, value_name = "COLLECTION")]
    pub from_collection_prefix: Option<String>,

    /// Prefix applied to unqualified `_to` values (edge imports).
    #[arg(long, value_name = "COLLECTION")]
    pub to_collection_prefix: Option<String>,

    /// Maximum batch size in bytes.
    #[arg(long, default_value_t = BatchConfig::default().max_bytes)]
    pub batch_size_bytes: usize,

    /// Maximum documents per batch.
    #[arg(long, default_value_t = BatchConfig::default().max_docs)]
    pub max_docs: usize,

    /// Number of concurrent sender workers.
    #[arg(long)]
    pub threads: Option<usize>,

    /// Global cap on bytes buffered in flight across all workers.
    #[arg(long, default_value_t = ConcurrencyConfig::default().max_in_flight_bytes)]
    pub max_in_flight_bytes: usize,

    /// Disable the rate-limit-aware concurrency governor. By default the sender
    /// throttles down when the server returns 429/503 or slow responses and
    /// recovers when the pressure eases.
    #[arg(long)]
    pub no_adaptive: bool,

    /// Enable resumable import: read and update a rolling checkpoint at this
    /// location (a local path or a storage URI). Re-running with the same
    /// checkpoint skips batches already committed by the previous run.
    #[arg(long, value_name = "URI")]
    pub checkpoint: Option<String>,
}

/// Duplicate-handling mode, mirrored for clap value parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum DuplicateMode {
    /// Report an error and count the document as failed.
    Error,
    /// Patch the existing document.
    Update,
    /// Replace the existing document.
    Replace,
    /// Silently skip the document.
    Ignore,
}

impl From<DuplicateMode> for OnDuplicate {
    fn from(mode: DuplicateMode) -> Self {
        match mode {
            DuplicateMode::Error => OnDuplicate::Error,
            DuplicateMode::Update => OnDuplicate::Update,
            DuplicateMode::Replace => OnDuplicate::Replace,
            DuplicateMode::Ignore => OnDuplicate::Ignore,
        }
    }
}

/// Runs an import job.
pub(crate) async fn run(args: ImportArgs, reporter: Reporter) -> Result<()> {
    let format = resolve_format(args.format.as_deref(), &args.input)?;
    let kind = if args.edge {
        CollectionKind::Edge
    } else {
        CollectionKind::Document
    };

    let retry_stats = Arc::new(RetryStats::new());
    let client = args.connection.build_client_with_stats(&retry_stats)?;

    if args.create_collection {
        client.ensure_collection(&args.collection, kind).await?;
    }

    let mut options = ImportOptions::new(&args.collection);
    options.on_duplicate = args.on_duplicate.into();
    options.overwrite = args.overwrite;
    options.from_prefix = args.from_collection_prefix.clone();
    options.to_prefix = args.to_collection_prefix.clone();

    let batch = BatchConfig {
        max_bytes: args.batch_size_bytes,
        max_docs: args.max_docs,
    };
    let concurrency = ConcurrencyConfig {
        workers: args
            .threads
            .unwrap_or_else(arangodb_tools_core::config::default_workers),
        max_in_flight_bytes: args.max_in_flight_bytes,
        adaptive: !args.no_adaptive,
    };

    let compression = args.compression.resolve(&args.input);
    let raw = open_input(&args.input).await?;
    let transforms = ColumnTransforms::new(
        &args.datatype,
        &args.translate,
        &args.merge_attributes,
        &args.remove_attribute,
    )?;
    if !transforms.is_empty() && !matches!(format, ImportFormat::Csv | ImportFormat::Tsv) {
        return Err(Error::config(
            "--datatype, --translate, --merge-attributes and --remove-attribute apply to \
             CSV/TSV input only; JSON and JSONL documents already carry their own attribute \
             names and types",
        ));
    }
    let dialect = build_dialect(&args, format).await?;
    let mut documents =
        read_documents_with_dialect(format, decompress(compression, raw), transforms, dialect);
    // Rows whose edge endpoint is empty carry no edge and are skipped; the
    // count is reported so an unexpectedly empty required key is still visible.
    let skipped_edges = SkippedEdges::default();
    if args.edge {
        // Catch malformed edges before sending, rather than relying on
        // per-document server rejection. Bare keys are allowed for an endpoint
        // only when its prefix will qualify them.
        documents = validate_edge_documents(
            documents,
            args.from_collection_prefix.is_some(),
            args.to_collection_prefix.is_some(),
            Arc::clone(&skipped_edges),
        );
    }
    let sender: Arc<dyn BatchSender> = Arc::new(ArangoBatchSender::new(client, options));

    let checkpoint = match args.checkpoint.as_deref() {
        Some(uri) => Some(build_checkpoint(uri)?),
        None => None,
    };
    let progress = reporter.progress_sink();

    reporter.started("import");
    let started = Instant::now();
    let summary =
        run_import_with_checkpoint(documents, batch, concurrency, sender, checkpoint, progress)
            .await?;
    let elapsed = started.elapsed();
    let elapsed_secs = elapsed.as_secs_f64();

    let docs_per_sec = if elapsed_secs > 0.0 {
        summary.documents_sent as f64 / elapsed_secs
    } else {
        0.0
    };

    reporter.finished(ProgressSnapshot {
        bytes_read: 0,
        bytes_written: summary.bytes_sent,
        documents: summary.documents_sent,
        batches: summary.batches,
        // Server-reported errors come from the import summary, which counts
        // per-document rejections the retry loop never sees; retries come from
        // the retry loop, which is the only place that knows it retried.
        server_errors: summary.errors + retry_stats.server_errors(),
        retries: retry_stats.retries(),
        elapsed_secs,
    });

    let collection = args.collection.clone();
    let skipped_no_edge = skipped_edges.load(std::sync::atomic::Ordering::Relaxed);
    reporter.result(
        || {
            // The skip count is appended only when non-zero: it is normal for
            // an optional foreign key and alarming for a required one, and a
            // permanent "skipped=0" would train the reader to ignore it.
            let skipped_note = if skipped_no_edge > 0 {
                format!(
                    "\n  skipped {skipped_no_edge} row(s) with an empty _from/_to \
                     (no edge); expected for an optional foreign key, check the \
                     source if the key is required"
                )
            } else {
                String::new()
            };
            format!(
                "imported {} document(s) into '{}' in {} batch(es) over {:.2}s ({:.0} docs/s)\n  \
                 created={} errors={} updated={} ignored={} empty={} bytes_sent={}{}",
                summary.documents_sent,
                collection,
                summary.batches,
                elapsed_secs,
                docs_per_sec,
                summary.created,
                summary.errors,
                summary.updated,
                summary.ignored,
                summary.empty,
                summary.bytes_sent,
                skipped_note,
            )
        },
        || {
            serde_json::json!({
                "operation": "import",
                "status": if summary.errors > 0 { "completed_with_errors" } else { "ok" },
                "collection": args.collection,
                "skipped_no_edge": skipped_no_edge,
                "documents_sent": summary.documents_sent,
                "batches": summary.batches,
                "created": summary.created,
                "errors": summary.errors,
                "updated": summary.updated,
                "ignored": summary.ignored,
                "empty": summary.empty,
                "bytes_sent": summary.bytes_sent,
                "elapsed_secs": elapsed_secs,
                "docs_per_sec": docs_per_sec,
            })
        },
    );

    if summary.errors > 0 {
        return Err(Error::config(format!(
            "{} document(s) were rejected by the server",
            summary.errors
        )));
    }
    Ok(())
}

/// Builds the CSV/TSV dialect from the CLI options.
///
/// The header file is read here rather than in the reader so it can come from
/// anywhere `--input` can — a local path or an object-storage URI — and so a
/// missing one fails before the import opens a connection.
async fn build_dialect(args: &ImportArgs, format: ImportFormat) -> Result<DelimitedOptions> {
    let delimited = matches!(format, ImportFormat::Csv | ImportFormat::Tsv);
    let given = args.separator.is_some()
        || args.quote.is_some()
        || args.backslash_escape
        || args.skip_lines > 0
        || args.headers_file.is_some()
        || args.ignore_missing
        || args.null_value.is_some()
        || !args.convert;
    if given && !delimited {
        return Err(Error::config(
            "--convert, --null-value, --separator, --quote, --backslash-escape, \
             --skip-lines, --headers-file and --ignore-missing apply to CSV/TSV input \
             only; JSON and JSONL documents carry their own structure",
        ));
    }

    let header_line = match &args.headers_file {
        Some(location) => {
            let mut reader = open_input(location).await.map_err(|err| {
                Error::config(format!("cannot read --headers-file '{location}': {err}"))
            })?;
            // Only the first line is the header; the file may hold more.
            let mut buffered = tokio::io::BufReader::new(&mut reader);
            let mut first = String::new();
            tokio::io::AsyncBufReadExt::read_line(&mut buffered, &mut first)
                .await
                .map_err(|err| {
                    Error::config(format!("cannot read --headers-file '{location}': {err}"))
                })?;
            if first.trim().is_empty() {
                return Err(Error::config(format!(
                    "--headers-file '{location}' is empty"
                )));
            }
            Some(first)
        }
        None => None,
    };

    Ok(DelimitedOptions {
        separator: args
            .separator
            .as_deref()
            .map(|text| parse_char(text, "--separator"))
            .transpose()?,
        quote: match args.quote.as_deref() {
            Some(text) => parse_char(text, "--quote")?,
            None => b'"',
        },
        backslash_escape: args.backslash_escape,
        skip_lines: args.skip_lines,
        header_line,
        ignore_missing: args.ignore_missing,
        convert: args.convert,
        null_value: args.null_value.clone(),
    })
}

/// Resolves the import format from an explicit `--format` or the input path.
fn resolve_format(explicit: Option<&str>, input: &str) -> Result<ImportFormat> {
    if let Some(name) = explicit {
        return ImportFormat::from_extension(&name.to_ascii_lowercase()).ok_or_else(|| {
            Error::config(format!(
                "unknown import format '{name}'; expected one of jsonl, ndjson, json, csv, tsv"
            ))
        });
    }
    if input == "-" {
        return Err(Error::config(
            "reading from stdin requires an explicit --format",
        ));
    }
    ImportFormat::infer_from_path(input)
}

/// Builds a [`CheckpointConfig`] from a checkpoint location.
///
/// Accepts a local filesystem path, a `file://` URI, or an object-storage URI
/// (`s3://`, `gs://`, `az://`, `seaweed+s3://`). The checkpoint is a single
/// object that is overwritten as the import makes progress.
fn build_checkpoint(uri: &str) -> Result<CheckpointConfig> {
    let (store, path) = super::open_object(uri)?;
    Ok(CheckpointConfig::new(Arc::from(store), path))
}

/// Opens the import input as an async byte stream.
///
/// Accepts a filesystem path, `-` for standard input, a `file://` URI, or an
/// object-storage URI (`s3://`, `gs://`, `az://`, `seaweed+s3://`). Object-store
/// credentials come from each backend's standard environment variables.
async fn open_input(input: &str) -> Result<Box<dyn AsyncRead + Unpin + Send>> {
    if input == "-" {
        return Ok(Box::new(tokio::io::stdin()));
    }

    if let Some((scheme, _)) = input.split_once("://") {
        if scheme == "file" {
            return open_file(Path::new(input.trim_start_matches("file://"))).await;
        }
        return open_object_stream(input).await;
    }
    open_file(Path::new(input)).await
}

/// Opens a local file as a byte stream.
async fn open_file(path: &Path) -> Result<Box<dyn AsyncRead + Unpin + Send>> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|err| Error::config(format!("cannot open input '{}': {err}", path.display())))?;
    Ok(Box::new(file))
}

/// Opens an object-storage URI as a byte stream via the storage backend.
async fn open_object_stream(uri: &str) -> Result<Box<dyn AsyncRead + Unpin + Send>> {
    let (store, path) = super::open_object(uri)?;
    let stream = store.get_stream(&path, None).await?;
    // Adapt the byte stream into an AsyncRead for the format readers.
    let reader = StreamReader::new(
        stream.map(|chunk| chunk.map_err(|err| std::io::Error::other(err.to_string()))),
    );
    Ok(Box::new(reader))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_format_overrides_extension() {
        let fmt = resolve_format(Some("csv"), "data.jsonl").unwrap();
        assert_eq!(fmt, ImportFormat::Csv);
    }

    #[test]
    fn infers_format_from_path() {
        assert_eq!(
            resolve_format(None, "users.jsonl").unwrap(),
            ImportFormat::JsonLines
        );
    }

    #[test]
    fn stdin_requires_explicit_format() {
        assert!(resolve_format(None, "-").is_err());
    }

    #[test]
    fn rejects_unknown_format() {
        assert!(resolve_format(Some("parquet"), "x").is_err());
    }

    #[tokio::test]
    async fn rejects_unknown_object_scheme() {
        // s3/gs/az/seaweed+s3 are supported; an unknown scheme is rejected by
        // URI parsing. `Box<dyn AsyncRead>` is not Debug, so match rather than
        // unwrap_err.
        assert!(matches!(
            open_input("ftp://host/users.jsonl").await,
            Err(Error::Config(_))
        ));
    }

    #[tokio::test]
    async fn missing_file_is_a_config_error() {
        assert!(matches!(
            open_input("/no/such/file.jsonl").await,
            Err(Error::Config(_))
        ));
    }

    #[test]
    fn builds_local_checkpoint_with_file_name_object() {
        let cfg = build_checkpoint("/tmp/imports/users.checkpoint.json").unwrap();
        assert_eq!(cfg.path.as_str(), "users.checkpoint.json");
    }

    #[test]
    fn builds_relative_local_checkpoint() {
        let cfg = build_checkpoint("users.checkpoint.json").unwrap();
        assert_eq!(cfg.path.as_str(), "users.checkpoint.json");
    }

    #[test]
    fn rejects_unknown_checkpoint_scheme() {
        assert!(matches!(
            build_checkpoint("ftp://host/cp.json"),
            Err(Error::Config(_))
        ));
    }
}
