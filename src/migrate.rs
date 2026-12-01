use std::{
    collections::VecDeque,
    error,
    time::{Duration, Instant},
};

use anyhow::Context as _;
use aws_sdk_s3::{
    error::SdkError,
    operation::{create_bucket::CreateBucketError, list_objects_v2::ListObjectsV2Error},
};
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use bytesize::ByteSize;
use futures::StreamExt;
use tokio::sync::mpsc;
use tracing::{Level, event, instrument};

use crate::{
    provider::{ProviderConf, ProviderObject, Providers, get_provider},
    radosgw::{
        ListingStream, RadosGW,
        uploader::{delete_destination_object, sync_object},
    },
};

/// Interval between two progress logs while synchronizing a bucket
const PROGRESS_LOG_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Debug, Default)]
pub struct BucketMigrationStats {
    pub bucket: String,
    pub synchronization_time: Duration,
    pub synchronization_size: u64,
    pub delete_size: u64,
    pub total_files_sync: usize,
    pub total_files_delete: usize,
}

#[derive(Debug)]
pub struct BucketMigrationError {
    pub errors: Vec<String>,
    pub stats: BucketMigrationStats,
}

impl error::Error for BucketMigrationError {}

impl std::fmt::Display for BucketMigrationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} error(s) while migrating bucket {}",
            self.errors.len(),
            self.stats.bucket
        )
    }
}

#[derive(Clone)]
pub struct BucketMigrationConfiguration {
    pub source_bucket: String,
    pub source: ProviderConf,
    pub source_provider: Providers,
    pub destination_bucket: String,
    pub destination: ProviderConf,
    pub delete_destination_files: bool,
    pub max_keys: usize,
    pub chunk_size: usize,
    pub sync_threads: usize,
    pub dry_run: bool,
}

impl std::fmt::Debug for BucketMigrationConfiguration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // ProviderConf's Debug implementation redacts the secret keys
        f.debug_struct("BucketMigrationConfiguration")
            .field("source_bucket", &self.source_bucket)
            .field("source", &self.source)
            .field("source_provider", &self.source_provider)
            .field("destination_bucket", &self.destination_bucket)
            .field("destination", &self.destination)
            .field("delete_destination_files", &self.delete_destination_files)
            .field("max_keys", &self.max_keys)
            .field("chunk_size", &self.chunk_size)
            .field("sync_threads", &self.sync_threads)
            .field("dry_run", &self.dry_run)
            .finish()
    }
}

#[derive(Debug)]
enum Action {
    Sync(ProviderObject),
    Delete(ProviderObject),
}

fn is_no_such_bucket(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<SdkError<ListObjectsV2Error, HttpResponse>>(),
        Some(SdkError::ServiceError(e)) if matches!(e.err(), ListObjectsV2Error::NoSuchBucket(_))
    )
}

/// Walks the destination listing alongside the source listing. Both listings
/// are sorted by key, so we only need to keep the current destination page in memory.
struct DestinationCursor<'a> {
    listing: ListingStream<'a>,
    buffer: VecDeque<ProviderObject>,
    exhausted: bool,
    /// In dry-run mode, the destination bucket may not exist yet: treat it as empty
    missing_bucket_is_empty: bool,
}

impl<'a> DestinationCursor<'a> {
    fn new(listing: ListingStream<'a>, missing_bucket_is_empty: bool) -> Self {
        DestinationCursor {
            listing,
            buffer: VecDeque::new(),
            exhausted: false,
            missing_bucket_is_empty,
        }
    }

    async fn peek(&mut self) -> anyhow::Result<Option<&ProviderObject>> {
        while self.buffer.is_empty() && !self.exhausted {
            match self.listing.next().await {
                Some(Ok(objects)) => self.buffer.extend(objects),
                Some(Err(error)) if self.missing_bucket_is_empty && is_no_such_bucket(&error) => {
                    self.exhausted = true;
                }
                Some(Err(error)) => {
                    return Err(error.context("Failed to list destination objects"));
                }
                None => self.exhausted = true,
            }
        }
        Ok(self.buffer.front())
    }

    /// Pops the next destination object if its key is strictly before `key`
    async fn pop_if_before(&mut self, key: &str) -> anyhow::Result<Option<ProviderObject>> {
        match self.peek().await? {
            Some(object) if object.get_key() < key => Ok(self.buffer.pop_front()),
            _ => Ok(None),
        }
    }

    /// Pops the next destination object if its key is `key`
    async fn pop_if_equal(&mut self, key: &str) -> anyhow::Result<Option<ProviderObject>> {
        match self.peek().await? {
            Some(object) if object.get_key() == key => Ok(self.buffer.pop_front()),
            _ => Ok(None),
        }
    }

    async fn pop(&mut self) -> anyhow::Result<Option<ProviderObject>> {
        self.peek().await?;
        Ok(self.buffer.pop_front())
    }
}

/// Compute the actions needed to synchronize the destination with the source
/// and hand them to `emit`. Both listings are walked in a single pass (merge of two sorted lists).
async fn plan_actions<F>(
    source_listing: ListingStream<'_>,
    destination_listing: ListingStream<'_>,
    delete_destination_files: bool,
    missing_destination_is_empty: bool,
    mut emit: F,
) -> anyhow::Result<()>
where
    F: AsyncFnMut(Action) -> anyhow::Result<()>,
{
    let mut source_listing = source_listing;
    let mut destination = DestinationCursor::new(destination_listing, missing_destination_is_empty);

    while let Some(page) = source_listing.next().await {
        let page = page.context("Failed to list source objects")?;
        event!(Level::DEBUG, "Got a page of {} source objects", page.len());

        for source_object in page {
            let key = source_object.get_key();
            // Destination objects that don't exist on the source
            while let Some(extra) = destination.pop_if_before(key).await? {
                if delete_destination_files {
                    emit(Action::Delete(extra)).await?;
                }
            }

            let up_to_date =
                destination
                    .pop_if_equal(key)
                    .await?
                    .is_some_and(|destination_object| {
                        source_object.is_synchronized_with(&destination_object)
                    });

            if !up_to_date {
                emit(Action::Sync(source_object)).await?;
            }
        }
    }

    if delete_destination_files {
        while let Some(extra) = destination.pop().await? {
            emit(Action::Delete(extra)).await?;
        }
    }

    Ok(())
}

#[derive(Default)]
struct WorkersReport {
    synced_files: usize,
    synced_size: u64,
    deleted_files: usize,
    deleted_size: u64,
    sync_errors: Vec<String>,
    delete_errors: Vec<String>,
}

/// Executes the actions received on `actions` with at most `threads` concurrent transfers.
/// Each transfer runs on its own tokio task so they are spread across all CPU cores.
async fn run_workers(
    bucket: String,
    mut actions: mpsc::Receiver<Action>,
    source: RadosGW,
    destination: RadosGW,
    threads: usize,
    chunk_size: usize,
) -> WorkersReport {
    event!(
        Level::INFO,
        "Bucket {} | Starting {} sync workers",
        bucket,
        threads
    );
    let start = Instant::now();
    let mut last_progress_log = Instant::now();

    let actions = futures::stream::poll_fn(move |cx| actions.poll_recv(cx));

    actions
        .map(|action| {
            let source = source.clone();
            let destination = destination.clone();
            tokio::spawn(async move {
                match action {
                    Action::Sync(object) => {
                        let result = sync_object(&source, &destination, &object, chunk_size).await;
                        (true, result)
                    }
                    Action::Delete(object) => (
                        false,
                        delete_destination_object(&destination, &object).await,
                    ),
                }
            })
        })
        .buffer_unordered(threads.max(1))
        .fold(WorkersReport::default(), |mut report, result| {
            match result {
                Ok((true, Ok(size))) => {
                    report.synced_files += 1;
                    report.synced_size += size;
                }
                Ok((true, Err(error))) => {
                    event!(
                        Level::WARN,
                        "Bucket {} | Failed to sync a file: {:#}",
                        bucket,
                        error
                    );
                    report
                        .sync_errors
                        .push(format!("Error synchronizing file: {error:#}"));
                }
                Ok((false, Ok(size))) => {
                    report.deleted_files += 1;
                    report.deleted_size += size;
                }
                Ok((false, Err(error))) => {
                    event!(
                        Level::WARN,
                        "Bucket {} | Failed to delete a file: {:#}",
                        bucket,
                        error
                    );
                    report.delete_errors.push(format!(
                        "Error deleting file on destination bucket: {error:#}"
                    ));
                }
                Err(join_error) => {
                    event!(
                        Level::ERROR,
                        "Bucket {} | A sync task crashed: {}",
                        bucket,
                        join_error
                    );
                    report
                        .sync_errors
                        .push(format!("Sync task crashed: {join_error}"));
                }
            }

            if last_progress_log.elapsed() >= PROGRESS_LOG_INTERVAL {
                last_progress_log = Instant::now();
                let elapsed = start.elapsed().as_secs_f64().max(1.0);
                event!(
                    Level::INFO,
                    "Bucket {} | Progress: {} objects synchronized ({}, {}/s), {} errors",
                    bucket,
                    report.synced_files,
                    ByteSize(report.synced_size),
                    ByteSize((report.synced_size as f64 / elapsed) as u64),
                    report.sync_errors.len() + report.delete_errors.len()
                );
            }

            futures::future::ready(report)
        })
        .await
}

#[instrument(skip_all, fields(bucket = %conf.source_bucket), level = "debug")]
pub async fn migrate_bucket(
    conf: BucketMigrationConfiguration,
) -> anyhow::Result<BucketMigrationStats> {
    let sync_start = Instant::now();

    let source = get_provider(
        &conf.source_provider,
        conf.source.with_bucket(Some(conf.source_bucket.clone())),
    );
    let destination = get_provider(
        &Providers::Cellar,
        conf.destination
            .with_bucket(Some(conf.destination_bucket.clone())),
    );

    let mut stats = BucketMigrationStats {
        bucket: conf.source_bucket.clone(),
        ..Default::default()
    };
    let mut errors: Vec<String> = Vec::new();

    let source_listing = source.list_objects(conf.max_keys, None, None);
    let destination_listing = destination.list_objects(conf.max_keys, None, None);

    if conf.dry_run {
        let mut last_status_log = Instant::now();
        let plan = plan_actions(
            source_listing,
            destination_listing,
            conf.delete_destination_files,
            true,
            async |action| {
                match action {
                    Action::Sync(object) => {
                        stats.total_files_sync += 1;
                        stats.synchronization_size += object.get_size();
                        event!(
                            Level::INFO,
                            "Object to sync : {}/{} - {}",
                            conf.source_bucket,
                            object.get_key(),
                            ByteSize(object.get_size())
                        );
                    }
                    Action::Delete(object) => {
                        stats.total_files_delete += 1;
                        stats.delete_size += object.get_size();
                        event!(
                            Level::INFO,
                            "To delete on destination bucket: {}/{} - {}",
                            conf.destination_bucket,
                            object.get_key(),
                            ByteSize(object.get_size())
                        );
                    }
                }

                if last_status_log.elapsed() >= PROGRESS_LOG_INTERVAL {
                    last_status_log = Instant::now();
                    event!(
                        Level::INFO,
                        "Current sync status: {} objects to sync for a total size of {}",
                        stats.total_files_sync,
                        ByteSize(stats.synchronization_size)
                    );
                }
                Ok(())
            },
        )
        .await;

        if let Err(error) = plan {
            errors.push(format!("{error:#}"));
        }
    } else {
        let (sender, receiver) = mpsc::channel(conf.sync_threads.max(1) * 4);
        let workers = tokio::spawn(run_workers(
            conf.source_bucket.clone(),
            receiver,
            source.clone(),
            destination.clone(),
            conf.sync_threads,
            conf.chunk_size,
        ));

        let plan = plan_actions(
            source_listing,
            destination_listing,
            conf.delete_destination_files,
            false,
            async |action| {
                sender
                    .send(action)
                    .await
                    .map_err(|_| anyhow::anyhow!("Sync workers stopped unexpectedly"))
            },
        )
        .await;
        drop(sender);

        // Even if the listing failed, let the already queued transfers finish
        match workers.await {
            Ok(report) => {
                stats.total_files_sync = report.synced_files;
                stats.synchronization_size = report.synced_size;
                stats.total_files_delete = report.deleted_files;
                stats.delete_size = report.deleted_size;
                errors.extend(report.sync_errors);
                errors.extend(report.delete_errors);
            }
            Err(error) => errors.push(format!("Sync workers crashed: {error}")),
        }

        if let Err(error) = plan {
            errors.push(format!("{error:#}"));
        }

        if stats.total_files_sync == 0 && errors.is_empty() {
            event!(
                Level::INFO,
                "{} | No files to synchronize",
                conf.source_bucket
            );
        }
    }

    stats.synchronization_time = sync_start.elapsed();
    event!(
        Level::INFO,
        "Bucket {} | {} {} objects ({}) in {:?}",
        conf.source_bucket,
        if conf.dry_run {
            "Would synchronize"
        } else {
            "Synchronized"
        },
        stats.total_files_sync,
        ByteSize(stats.synchronization_size),
        stats.synchronization_time
    );

    if errors.is_empty() {
        Ok(stats)
    } else {
        Err(anyhow::Error::new(BucketMigrationError { errors, stats }))
    }
}

/// Make sure all the destination buckets exist, creating them if needed.
/// In dry-run mode, only check that they could be created.
#[instrument(skip(destination), level = "debug")]
pub async fn create_destination_buckets(
    destination: &RadosGW,
    destination_buckets: &[String],
    dry_run: bool,
) -> anyhow::Result<()> {
    let existing_buckets = destination
        .get_buckets()
        .await
        .context("Failed to list the buckets of the destination add-on")?;

    let missing_buckets = destination_buckets
        .iter()
        .filter(|bucket| !existing_buckets.contains(bucket));

    for bucket in missing_buckets {
        if dry_run {
            // To know if the bucket already exists on another add-on, we can try to list its files.
            // If it's not created, we will receive a NoSuchBucket error. If it is, we will receive another error
            let client = destination.with_bucket(bucket.clone());
            match client.list_objects(1, Some(1), None).next().await {
                Some(Ok(_)) | None => {}
                Some(Err(error)) if is_no_such_bucket(&error) => {
                    event!(
                        Level::INFO,
                        "DRY-RUN | Bucket {} is missing on the destination add-on. In non dry-run mode, I would create it.",
                        bucket
                    );
                }
                Some(Err(error)) => {
                    bucket_already_created(bucket);
                    return Err(error);
                }
            }
        } else {
            event!(
                Level::INFO,
                "Bucket {} | Bucket is missing on the destination add-on. I will try to create it",
                bucket
            );

            match destination.create_bucket(bucket).await {
                Ok(_) => event!(Level::INFO, "Bucket {} | Bucket created", bucket),
                Err(error) => match error.into_service_error() {
                    CreateBucketError::BucketAlreadyOwnedByYou(_) => {
                        event!(Level::INFO, "Bucket {} | Bucket already exists", bucket)
                    }
                    e => {
                        bucket_already_created(bucket);
                        return Err(anyhow::Error::from(e));
                    }
                },
            };
        }
    }

    Ok(())
}

fn bucket_already_created(bucket: &str) {
    event!(
        Level::ERROR,
        "Bucket {} | Bucket can't be created because it probably has been created in another Cellar add-on, maybe by another user.",
        bucket
    );
    event!(
        Level::ERROR,
        "Please refer to https://github.com/CleverCloud/cellar-migration/#my-bucket-already-exists-on-the-destination-cluster to find a workaround"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;

    fn object(key: &str, etag: &str) -> ProviderObject {
        ProviderObject::new(key, DateTime::from_timestamp(1000, 0).unwrap(), etag, 1)
    }

    fn listing(pages: Vec<Vec<ProviderObject>>) -> ListingStream<'static> {
        Box::pin(futures::stream::iter(pages.into_iter().map(Ok)))
    }

    async fn plan(
        source: Vec<Vec<ProviderObject>>,
        destination: Vec<Vec<ProviderObject>>,
        delete: bool,
    ) -> Vec<String> {
        let mut actions = Vec::new();
        plan_actions(
            listing(source),
            listing(destination),
            delete,
            false,
            async |action| {
                actions.push(match action {
                    Action::Sync(o) => format!("sync {}", o.get_key()),
                    Action::Delete(o) => format!("delete {}", o.get_key()),
                });
                Ok(())
            },
        )
        .await
        .unwrap();
        actions
    }

    #[tokio::test]
    async fn plan_with_empty_destination() {
        let actions = plan(
            vec![
                vec![object("a", "1"), object("b", "1")],
                vec![object("c", "1")],
            ],
            vec![],
            true,
        )
        .await;
        assert_eq!(actions, vec!["sync a", "sync b", "sync c"]);
    }

    #[tokio::test]
    async fn plan_merges_pages_of_different_sizes() {
        let actions = plan(
            vec![
                vec![object("a", "1"), object("b", "1")],
                vec![object("d", "1"), object("e", "1"), object("g", "1")],
            ],
            vec![
                vec![object("a", "1")],
                vec![object("b", "2"), object("c", "1"), object("d", "1")],
                vec![object("f", "1"), object("g", "1"), object("h", "1")],
            ],
            false,
        )
        .await;
        assert_eq!(actions, vec!["sync b", "sync e"]);
    }

    #[tokio::test]
    async fn plan_deletes_extra_destination_objects() {
        let actions = plan(
            vec![vec![object("b", "1"), object("d", "1")]],
            vec![vec![
                object("a", "1"),
                object("b", "1"),
                object("c", "1"),
                object("e", "1"),
            ]],
            true,
        )
        .await;
        assert_eq!(actions, vec!["delete a", "delete c", "sync d", "delete e"]);
    }
}
