//! The `arangox restore` subcommand.

use std::sync::Arc;
use std::time::Instant;

use arangodb_restore::{run_restore_with_progress, RestoreCheckpointConfig, RestoreOptions};
use arangodb_tools_core::progress::ProgressSnapshot;
use arangodb_tools_core::Result;
use arangodb_tools_core::RetryStats;
use clap::Args;

use super::connection::ConnectionArgs;
use super::open_store_root;
use crate::output::Reporter;

/// Arguments for `arangox restore`.
#[derive(Debug, Args)]
pub(crate) struct RestoreArgs {
    #[command(flatten)]
    pub connection: ConnectionArgs,

    /// Source dump root: a directory or a storage URI (`file://`, `s3://`,
    /// `seaweed+s3://`, `gs://`, `az://`).
    #[arg(long)]
    pub input: String,

    /// Create the target database (in `_system`) before restoring. Ignored for
    /// multi-database dumps, which create each database from the manifest.
    #[arg(long)]
    pub create_database: bool,

    /// Replace existing collections of the same name.
    #[arg(long)]
    pub overwrite: bool,

    /// Enable resumable restore: read and update a checkpoint at this location
    /// (a local path or a storage URI). Re-running with the same checkpoint
    /// skips collections already restored by the previous run.
    #[arg(long, value_name = "URI")]
    pub checkpoint: Option<String>,
}

/// Runs a restore job.
pub(crate) async fn run(args: RestoreArgs, reporter: Reporter) -> Result<()> {
    let retry_stats = Arc::new(RetryStats::new());
    let client = args.connection.build_client_with_stats(&retry_stats)?;
    let store = open_store_root(&args.input)?;

    let checkpoint = match args.checkpoint.as_deref() {
        Some(uri) => Some(build_restore_checkpoint(uri)?),
        None => None,
    };

    let options = RestoreOptions {
        overwrite: args.overwrite,
        create_database: args
            .create_database
            .then(|| args.connection.database.clone()),
        checkpoint,
    };

    reporter.started("restore");
    let started = Instant::now();
    let summary =
        run_restore_with_progress(&client, store.as_ref(), &options, reporter.progress_sink())
            .await?;

    reporter.finished(ProgressSnapshot {
        server_errors: retry_stats.server_errors(),
        retries: retry_stats.retries(),
        batches: summary.collections as u64,
        elapsed_secs: started.elapsed().as_secs_f64(),
        ..ProgressSnapshot::default()
    });
    reporter.result(
        || {
            format!(
                "restored {} of {} collection(s) and {} view(s) into '{}' \
                 ({} skipped from checkpoint)",
                summary.restored,
                summary.collections,
                summary.views,
                args.connection.database,
                summary.skipped
            )
        },
        || {
            serde_json::json!({
                "operation": "restore",
                "status": "ok",
                "database": args.connection.database,
                "collections": summary.collections,
                "restored": summary.restored,
                "skipped": summary.skipped,
                "views": summary.views,
            })
        },
    );
    Ok(())
}

/// Builds a [`RestoreCheckpointConfig`] from a checkpoint location (a local
/// path, a `file://` URI, or an object-storage URI: `s3://`, `gs://`, `az://`,
/// `seaweed+s3://`). Mirrors the import command's checkpoint handling.
fn build_restore_checkpoint(uri: &str) -> Result<RestoreCheckpointConfig> {
    let (store, path) = super::open_object(uri)?;
    Ok(RestoreCheckpointConfig::new(Arc::from(store), path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arangodb_tools_core::Error;

    #[test]
    fn builds_local_checkpoint_with_file_name_object() {
        let cfg = build_restore_checkpoint("/tmp/restores/restore.progress.json").unwrap();
        assert_eq!(cfg.path.as_str(), "restore.progress.json");
    }

    #[test]
    fn rejects_unknown_checkpoint_scheme() {
        assert!(matches!(
            build_restore_checkpoint("ftp://host/cp.json"),
            Err(Error::Config(_))
        ));
    }
}
