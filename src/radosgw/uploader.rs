use std::time::{Duration, Instant};

use aws_sdk_s3::{error::SdkError, operation::get_object::GetObjectError, types::CompletedPart};
use bytesize::ByteSize;
use tracing::{Level, event};

use crate::provider::{PartBody, ProviderObject, SharedSource};

use super::{RadosGW, SourceObject};

/// Number of attempts to synchronize a single object. Request bodies are streamed
/// from the source to the destination so the SDK can't retry them on its own:
/// the whole object transfer is retried instead.
const OBJECT_SYNC_ATTEMPTS: u32 = 3;
const OBJECT_SYNC_RETRY_BASE_DELAY: Duration = Duration::from_secs(2);
/// S3 limit on the number of parts of a multipart upload
const MAX_MULTIPART_PARTS: u64 = 10_000;

/// Synchronize a single object from the source to the destination, retrying on failure.
/// Returns the number of bytes transferred.
pub async fn sync_object(
    source: &RadosGW,
    destination: &RadosGW,
    object: &ProviderObject,
    multipart_chunk_size: usize,
) -> anyhow::Result<u64> {
    let mut attempt = 1;
    loop {
        match sync_object_once(source, destination, object, multipart_chunk_size).await {
            Ok(()) => return Ok(object.get_size()),
            Err(error) if attempt < OBJECT_SYNC_ATTEMPTS && is_retryable(&error) => {
                let delay = OBJECT_SYNC_RETRY_BASE_DELAY * 2u32.pow(attempt - 1);
                event!(
                    Level::WARN,
                    "Object {} | Attempt {}/{} failed, retrying in {:?}: {:#}",
                    object.get_key(),
                    attempt,
                    OBJECT_SYNC_ATTEMPTS,
                    delay,
                    error
                );
                tokio::time::sleep(delay).await;
                attempt += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// The object may have been deleted from the source since it was listed:
/// there is no point in retrying.
fn is_retryable(error: &anyhow::Error) -> bool {
    !matches!(
        error.downcast_ref::<SdkError<GetObjectError, aws_smithy_runtime_api::client::orchestrator::HttpResponse>>(),
        Some(SdkError::ServiceError(e)) if matches!(e.err(), GetObjectError::NoSuchKey(_))
    )
}

async fn sync_object_once(
    source: &RadosGW,
    destination: &RadosGW,
    object: &ProviderObject,
    multipart_chunk_size: usize,
) -> anyhow::Result<()> {
    let start = Instant::now();
    let SourceObject { metadata, body } = source.get_object(object).await?;
    let object_size = object.get_size();
    let source_stream = SharedSource::new(body);

    if object_size < multipart_chunk_size as u64 {
        let body = PartBody::new(source_stream, object_size).into_byte_stream();
        destination
            .put_object(object.get_key(), &metadata, object_size as i64, body)
            .await
            .map_err(|error| {
                anyhow::anyhow!("Failed to put object {}: {:?}", object.get_key(), error)
            })?;
    } else {
        sync_object_multipart(
            destination,
            object,
            &metadata,
            source_stream,
            multipart_chunk_size as u64,
        )
        .await?;
    }

    event!(
        Level::INFO,
        "Object {} ({}) has been synchronized in {:?}",
        object.get_key(),
        ByteSize(object_size),
        start.elapsed()
    );
    Ok(())
}

async fn sync_object_multipart(
    destination: &RadosGW,
    object: &ProviderObject,
    metadata: &crate::provider::ProviderObjectMetadata,
    source_stream: std::sync::Arc<std::sync::Mutex<SharedSource>>,
    multipart_chunk_size: u64,
) -> anyhow::Result<()> {
    let key = object.get_key();
    let object_size = object.get_size();
    // Huge objects: grow the parts so we stay under the parts limit
    let multipart_chunk_size = multipart_chunk_size.max(object_size.div_ceil(MAX_MULTIPART_PARTS));
    let total_parts = object_size.div_ceil(multipart_chunk_size).max(1);
    event!(
        Level::DEBUG,
        "Initiating multipart upload for object {}. object_size={}, part_size={}, total_parts={}",
        key,
        object_size,
        multipart_chunk_size,
        total_parts
    );

    let upload_id = destination
        .create_multipart_upload(key, metadata)
        .await?
        .upload_id
        .ok_or_else(|| anyhow::anyhow!("Multipart upload for {key} has no upload id"))?;

    let result: anyhow::Result<()> = async {
        let mut completed_parts = Vec::with_capacity(total_parts as usize);

        for part_index in 0..total_parts {
            let part_number = (part_index + 1) as i32;
            let part_size =
                multipart_chunk_size.min(object_size - part_index * multipart_chunk_size);
            event!(
                Level::DEBUG,
                "Object {} | Uploading part {}/{} ({} bytes)",
                key,
                part_number,
                total_parts,
                part_size
            );

            let body = PartBody::new(source_stream.clone(), part_size).into_byte_stream();
            let part = destination
                .put_object_part(key, part_size as i64, body, &upload_id, part_number)
                .await
                .map_err(|error| {
                    anyhow::anyhow!("Failed to put part {part_number} of object {key}: {error:?}")
                })?;

            completed_parts.push(
                CompletedPart::builder()
                    .set_e_tag(part.e_tag)
                    .part_number(part_number)
                    .build(),
            );
        }

        destination
            .complete_multipart_upload(key, &upload_id, completed_parts)
            .await
            .map_err(|error| {
                anyhow::anyhow!("Failed to complete multipart upload of object {key}: {error:?}")
            })?;
        Ok(())
    }
    .await;

    if result.is_err() {
        event!(Level::DEBUG, "Aborting multipart upload for {}", key);
        if let Err(error) = destination.abort_multipart_upload(key, &upload_id).await {
            event!(
                Level::WARN,
                "Failed to abort multipart upload {} of object {}: {:?}",
                upload_id,
                key,
                error
            );
        }
    }

    result
}

/// Delete an object from the destination bucket. Returns the number of bytes deleted.
pub async fn delete_destination_object(
    destination: &RadosGW,
    object: &ProviderObject,
) -> anyhow::Result<u64> {
    event!(
        Level::INFO,
        "Deleting object {} on destination bucket",
        object.get_key()
    );
    destination
        .delete_object(object.get_key())
        .await
        .map(|_| object.get_size())
        .map_err(|error| {
            anyhow::anyhow!("Failed to delete object {}: {:?}", object.get_key(), error)
        })
}
