mod migrate;
mod provider;
mod radosgw;

use std::process::ExitCode;

use bytesize::ByteSize;
use clap::{Arg, ArgAction, ArgMatches, Command, builder::RangedU64ValueParser};
use tracing::{Level, event, instrument};
use tracing_subscriber::EnvFilter;
use url::Url;

use crate::migrate::{BucketMigrationConfiguration, BucketMigrationError, BucketMigrationStats};
use crate::provider::{ProviderConf, Providers, get_provider};

const DEFAULT_DESTINATION_ENDPOINT: &str = "https://cellar-c2.services.clever-cloud.com";
/// S3 limits: parts must be at least 5MB (except the last one)
const MIN_MULTIPART_CHUNK_SIZE_MB: usize = 5;

fn cli() -> Command {
    clap::command!()
        .arg_required_else_help(true)
        .subcommand(
            Command::new("migrate")
            .about("Migrate a bucket to a Cellar cluster. By default, it will dry run unless --execute is passed")
            .after_help("Every option can also be given through the environment variable shown in brackets.")
            .arg(Arg::new("source-bucket").long("source-bucket").env("MIGRATION_SOURCE_BUCKET")
                .help("Source bucket from which files will be copied. If omitted, all buckets of the add-on will be synchronized"))
            .arg(Arg::new("source-access-key").long("source-access-key").env("MIGRATION_SOURCE_ACCESS_KEY")
                .help("Source bucket access key").required(true))
            .arg(Arg::new("source-secret-key").long("source-secret-key").env("MIGRATION_SOURCE_SECRET_KEY").hide_env_values(true)
                .help("Source bucket secret key").required(true))
            .arg(Arg::new("source-endpoint").long("source-endpoint").env("MIGRATION_SOURCE_ENDPOINT")
                .help("Source endpoint of the S3 Bucket").value_parser(parse_endpoint))
            .arg(Arg::new("source-provider").long("source-provider").env("MIGRATION_SOURCE_PROVIDER")
                .help("Provider for source bucket").required(true).value_parser(["aws-s3", "cellar"]))
            .arg(Arg::new("source-region").long("source-region").env("MIGRATION_SOURCE_REGION")
                .help("Region of the source bucket (eu-west-1,..)"))
            .arg(Arg::new("destination-bucket").long("destination-bucket").env("MIGRATION_DESTINATION_BUCKET")
                .help("Destination bucket to which the files will be copied. If omitted, the source bucket name is used. The bucket is created if it doesn't exist"))
            .arg(Arg::new("destination-bucket-prefix").long("destination-bucket-prefix").env("MIGRATION_DESTINATION_BUCKET_PREFIX")
                .help("Prefix to apply to the destination bucket name"))
            .arg(Arg::new("destination-access-key").long("destination-access-key").env("MIGRATION_DESTINATION_ACCESS_KEY")
                .help("Destination bucket Cellar access key").required(true))
            .arg(Arg::new("destination-secret-key").long("destination-secret-key").env("MIGRATION_DESTINATION_SECRET_KEY").hide_env_values(true)
                .help("Destination bucket Cellar secret key").required(true))
            .arg(Arg::new("destination-endpoint").long("destination-endpoint").env("MIGRATION_DESTINATION_ENDPOINT")
                .help("Destination endpoint of the Cellar cluster. Defaults to Paris Cellar cluster")
                .required(false).default_value(DEFAULT_DESTINATION_ENDPOINT).value_parser(parse_endpoint)
            )
            .arg(
                Arg::new("threads").long("threads").short('t').env("MIGRATION_THREADS")
                .help("Number of objects synchronized in parallel. Defaults to the number of CPUs")
                .required(false).value_parser(RangedU64ValueParser::<usize>::new().range(1..))
            )
            .arg(
                Arg::new("multipart-chunk-size-mb").long("multipart-chunk-size-mb").env("MIGRATION_MULTIPART_CHUNK_SIZE_MB")
                .help("Size of each chunk of multipart upload in Megabytes. Files bigger than this size are automatically uploaded using multipart upload")
                .required(false).value_parser(RangedU64ValueParser::<usize>::new().range(MIN_MULTIPART_CHUNK_SIZE_MB as u64..)).default_value("100")
            )
            .arg(
                Arg::new("execute").long("execute").short('e').env("MIGRATION_EXECUTE")
                .help("Execute the synchronization. THIS COMMAND WILL MAKE PRODUCTION CHANGES TO THE DESTINATION BUCKET.")
                .action(ArgAction::SetTrue)
            )
            .arg(
                Arg::new("max-keys").long("max-keys").short('m').env("MIGRATION_MAX_KEYS")
                .help("Define the maximum number of object keys to list per request when listing the bucket (1-1000). Lowering this might help listing huge buckets")
                .required(false).value_parser(RangedU64ValueParser::<usize>::new().range(1..=1000)).default_value("1000")
            )
            /* .arg(
                Arg::new("delete").long("delete").short('d')
                .help("Delete extraneous files from destination bucket")
                .action(ArgAction::SetTrue)
            )*/
        )
}

/// Endpoints are kept as given (without the trailing slash `Url` would add)
fn parse_endpoint(value: &str) -> Result<String, String> {
    let url = Url::parse(value).map_err(|e| format!("invalid URL: {e}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("the endpoint must start with http:// or https://".to_string());
    }
    Ok(value.trim_end_matches('/').to_string())
}

#[tokio::main]
async fn main() -> ExitCode {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        // No color codes when logs are collected (e.g. on Clever Cloud)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .try_init();

    let matches = cli().get_matches();

    let result = match matches.subcommand() {
        Some(("migrate", migrate_matches)) => migrate_command(migrate_matches).await,
        e => unreachable!("Failed to parse subcommand: {:#?}", e),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            event!(Level::ERROR, "{:#}", error);
            ExitCode::FAILURE
        }
    }
}

fn get_string(params: &ArgMatches, name: &str) -> Option<String> {
    params.get_one::<String>(name).cloned()
}

#[instrument(skip_all, level = "debug")]
async fn migrate_command(params: &ArgMatches) -> anyhow::Result<()> {
    let dry_run = !params.get_flag("execute");

    if dry_run {
        event!(
            Level::WARN,
            "Running in dry run mode. No changes will be made. If you want to synchronize for real, use --execute"
        );
    }

    #[cfg(unix)]
    if let Err(error) = increase_limits() {
        event!(Level::WARN, "{:#}", error);
    }

    let sync_threads: usize = params
        .get_one::<usize>("threads")
        .copied()
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1)
        });
    let multipart_upload_chunk_size: usize = params
        .get_one::<usize>("multipart-chunk-size-mb")
        .expect("multipart-chunk-size-mb has a default value")
        * 1024
        * 1024;
    let max_keys: usize = *params
        .get_one("max-keys")
        .expect("max-keys has a default value");

    //let delete_destination_files = params.get_flag("delete");
    let delete_destination_files = false;

    let source_bucket = get_string(params, "source-bucket");
    let source_endpoint = get_string(params, "source-endpoint");
    let source_region = get_string(params, "source-region");
    let source_provider = Providers::try_from(
        params
            .get_one::<String>("source-provider")
            .expect("source-provider is required")
            .as_str(),
    )
    .map_err(anyhow::Error::msg)?;

    let destination_bucket = get_string(params, "destination-bucket");
    let destination_bucket_prefix = params
        .get_one::<String>("destination-bucket-prefix")
        .map(|b| format!("{b}-"))
        .unwrap_or_default();
    let destination_endpoint =
        get_string(params, "destination-endpoint").expect("destination-endpoint has a default");

    if source_bucket.is_none() && destination_bucket.is_some() {
        anyhow::bail!(
            "You can't give a destination bucket without a source bucket. Please specify the --source-bucket option"
        );
    }

    match (&source_provider, &source_endpoint, &source_region) {
        (_, None, None) => {
            anyhow::bail!("You have to define either --source-endpoint or --source-region")
        }
        (Providers::AwsS3, _, None) => {
            anyhow::bail!("For source-provider aws-s3, you need to specify --source-region as well")
        }
        (Providers::Cellar, None, _) => {
            anyhow::bail!("For source-provider cellar, you need to specify --source-endpoint")
        }
        _ => {}
    };

    let sync_start = std::time::Instant::now();

    let source_conf = ProviderConf::new(
        source_endpoint,
        source_region,
        get_string(params, "source-access-key").expect("source-access-key is required"),
        get_string(params, "source-secret-key").expect("source-secret-key is required"),
        None,
    );
    let destination_conf = ProviderConf::new(
        Some(destination_endpoint),
        None,
        get_string(params, "destination-access-key").expect("destination-access-key is required"),
        get_string(params, "destination-secret-key").expect("destination-secret-key is required"),
        None,
    );

    // (source bucket, destination bucket)
    let buckets_to_migrate: Vec<(String, String)> = if let Some(bucket) = source_bucket {
        event!(Level::INFO, "Only bucket {} will be migrated", bucket);
        let destination = destination_bucket.unwrap_or_else(|| bucket.clone());
        vec![(bucket, format!("{destination_bucket_prefix}{destination}"))]
    } else {
        event!(Level::INFO, "All buckets of this add-on will be migrated");

        get_provider(&source_provider, source_conf.clone())
            .get_buckets()
            .await
            .map_err(|e| e.context("Failed to list the buckets of the source add-on"))?
            .into_iter()
            .map(|bucket| {
                let destination = format!("{destination_bucket_prefix}{bucket}");
                (bucket, destination)
            })
            .collect()
    };

    event!(
        Level::INFO,
        "{} bucket(s) to migrate: {}",
        buckets_to_migrate.len(),
        buckets_to_migrate
            .iter()
            .map(|(src, dst)| format!("{src} -> {dst}"))
            .collect::<Vec<_>>()
            .join(", ")
    );

    // First make sure the destination buckets exist / can be created
    // If not, exit now
    let destination_client = get_provider(&Providers::Cellar, destination_conf.clone());
    let destination_buckets: Vec<String> = buckets_to_migrate
        .iter()
        .map(|(_, dst)| dst.clone())
        .collect();
    migrate::create_destination_buckets(&destination_client, &destination_buckets, dry_run)
        .await
        .map_err(|e| e.context("Error while creating destination buckets. Aborting now."))?;

    let mut migration_results = Vec::with_capacity(buckets_to_migrate.len());

    for (bucket, destination_bucket) in &buckets_to_migrate {
        if dry_run {
            event!(
                Level::INFO,
                "DRY-RUN | Bucket {} | Starting listing of files that need to be synchronized",
                bucket
            );
        } else {
            event!(
                Level::INFO,
                "Bucket {} | Starting migration of bucket to destination bucket {}",
                bucket,
                destination_bucket
            );
        }

        let bucket_migration = BucketMigrationConfiguration {
            source_bucket: bucket.clone(),
            source: source_conf.clone(),
            source_provider: source_provider.clone(),
            destination_bucket: destination_bucket.clone(),
            destination: destination_conf.clone(),
            delete_destination_files,
            max_keys,
            chunk_size: multipart_upload_chunk_size,
            sync_threads,
            dry_run,
        };

        event!(
            Level::TRACE,
            "Bucket {} | Bucket Migration Configuration: {:#?}",
            bucket,
            bucket_migration
        );

        let migration_result = migrate::migrate_bucket(bucket_migration).await;

        event!(
            Level::DEBUG,
            "Bucket {} | Migration result: {:#?}",
            bucket,
            migration_result
        );

        if !dry_run && migration_result.is_ok() {
            event!(
                Level::INFO,
                "Bucket {} | Bucket has been synchronized",
                bucket
            );
        }

        migration_results.push(migration_result);
    }

    let elapsed = sync_start.elapsed();

    let all_stats = migration_results
        .iter()
        .filter_map(|result| match result {
            Ok(stats) => Some(stats),
            Err(error) => error
                .downcast_ref::<BucketMigrationError>()
                .map(|err| &err.stats),
        })
        .collect::<Vec<&BucketMigrationStats>>();

    let total_sync_bytes: u64 = all_stats.iter().map(|s| s.synchronization_size).sum();
    let total_objects_sync: usize = all_stats.iter().map(|s| s.total_files_sync).sum();

    if dry_run {
        event!(
            Level::INFO,
            "Total files to sync: {} for a total of {}",
            total_objects_sync,
            ByteSize(total_sync_bytes)
        );

        if delete_destination_files {
            let total_objects_delete: usize = all_stats.iter().map(|s| s.total_files_delete).sum();
            let total_delete_bytes: u64 = all_stats.iter().map(|s| s.delete_size).sum();

            event!(
                Level::INFO,
                "Total files to delete: {} for a total of {}",
                total_objects_delete,
                ByteSize(total_delete_bytes)
            );
        }
    }

    let mut failed_buckets = Vec::new();
    for ((bucket, _), migration_result) in buckets_to_migrate.iter().zip(&migration_results) {
        if let Err(error) = migration_result {
            failed_buckets.push(bucket.as_str());
            if let Some(err) = error.downcast_ref::<BucketMigrationError>() {
                for f in &err.errors {
                    event!(Level::ERROR, "Bucket {} | {}", bucket, f);
                }
            } else {
                event!(
                    Level::ERROR,
                    "Bucket {} | Error during synchronization: {:#}",
                    bucket,
                    error
                );
            }
        }
    }

    if dry_run {
        event!(Level::INFO, "Dry run files diff took {:?}", elapsed);
    } else {
        event!(
            Level::INFO,
            "Sync took {:?} for {} objects, {} ({}/s)",
            elapsed,
            total_objects_sync,
            ByteSize(total_sync_bytes),
            ByteSize((total_sync_bytes as f64 / elapsed.as_secs_f64().max(0.001)) as u64)
        );
    }

    if failed_buckets.is_empty() {
        event!(
            Level::INFO,
            "{}",
            if dry_run {
                "DRY RUN SUCCESSFUL"
            } else {
                "MIGRATION SUCCESSFUL"
            }
        );
        Ok(())
    } else {
        anyhow::bail!(
            "{}: errors occurred on {} bucket(s): {}. Run the migration again to retry the failed objects.",
            if dry_run {
                "DRY RUN FAILED"
            } else {
                "MIGRATION FAILED"
            },
            failed_buckets.len(),
            failed_buckets.join(", ")
        )
    }
}

/// Raise the soft limit of open file descriptors to the hard limit:
/// each parallel transfer keeps several connections open.
#[cfg(unix)]
fn increase_limits() -> anyhow::Result<()> {
    let mut limits = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };

    // SAFETY: getrlimit only writes into the struct we give it
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limits) } < 0 {
        anyhow::bail!(
            "Failed to get file descriptors limit: {}",
            std::io::Error::last_os_error()
        );
    }

    event!(
        Level::DEBUG,
        "Current file descriptors limit: {}, max limit: {}",
        limits.rlim_cur,
        limits.rlim_max
    );

    if limits.rlim_cur < limits.rlim_max {
        event!(
            Level::DEBUG,
            "Increasing file descriptors limit from {} to {}",
            limits.rlim_cur,
            limits.rlim_max
        );
        limits.rlim_cur = limits.rlim_max;

        // SAFETY: setrlimit only reads the struct we give it
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limits) } < 0 {
            anyhow::bail!(
                "Failed to increase file descriptors limit: {}",
                std::io::Error::last_os_error()
            );
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_is_valid() {
        cli().debug_assert();
    }

    #[test]
    fn endpoint_parsing() {
        assert_eq!(
            parse_endpoint("https://cellar-c2.services.clever-cloud.com/").unwrap(),
            "https://cellar-c2.services.clever-cloud.com"
        );
        assert!(parse_endpoint("cellar-c2.services.clever-cloud.com").is_err());
    }
}
