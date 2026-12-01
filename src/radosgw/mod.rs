pub mod uploader;

use std::{fmt::Debug, pin::Pin, time::Duration};

use aws_config::{
    BehaviorVersion, Region, SdkConfig,
    retry::{RetryConfigBuilder, RetryMode},
    stalled_stream_protection::StalledStreamProtectionConfig,
    timeout::TimeoutConfig,
};
use aws_credential_types::Credentials;
use aws_sdk_s3::{
    error::SdkError,
    operation::{
        abort_multipart_upload::{AbortMultipartUploadError, AbortMultipartUploadOutput},
        complete_multipart_upload::{CompleteMultipartUploadError, CompleteMultipartUploadOutput},
        create_bucket::CreateBucketError,
        create_multipart_upload::{CreateMultipartUploadError, CreateMultipartUploadOutput},
        delete_object::DeleteObjectError,
        get_object::{GetObjectError, GetObjectOutput},
        get_object_acl::GetObjectAclOutput,
        list_objects_v2::ListObjectsV2Error,
        put_object::{PutObjectError, PutObjectOutput},
        upload_part::{UploadPartError, UploadPartOutput},
    },
    primitives::ByteStream,
    types::{Bucket, CompletedMultipartUpload, CompletedPart, ObjectCannedAcl, Permission},
};
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_types_convert::date_time::DateTimeExt;
use futures::Stream;
use tracing::{Level, event, instrument};

use crate::provider::{ProviderObject, ProviderObjectMetadata};

type S3Client = aws_sdk_s3::Client;

/// Maximum number of keys S3 returns in a single ListObjectsV2 call
pub const MAX_FETCH_KEYS: usize = 1000;
const REQUESTS_MAX_ATTEMPTS: u32 = 5;
const PUBLIC_READ_GROUP_URI: &str = "http://acs.amazonaws.com/groups/global/AllUsers";

/// An object fetched from the source: its metadata and its body stream.
pub struct SourceObject {
    pub metadata: ProviderObjectMetadata,
    pub body: ByteStream,
}

/// Page of a bucket listing
pub type ListingStream<'a> =
    Pin<Box<dyn Stream<Item = anyhow::Result<Vec<ProviderObject>>> + Send + 'a>>;

/// S3 client bound (optionally) to a bucket. The underlying SDK client is
/// reference counted and handles its own connection pool, so cloning is cheap
/// and a single instance can be shared between all the upload tasks.
#[derive(Clone)]
pub struct RadosGW {
    bucket: Option<String>,
    client: S3Client,
}

impl Debug for RadosGW {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RadosGW")
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

impl RadosGW {
    pub fn new(
        endpoint: Option<String>,
        region: Option<String>,
        access_key: String,
        secret_key: String,
        bucket: Option<String>,
    ) -> RadosGW {
        RadosGW {
            bucket,
            client: RadosGW::get_client(access_key, secret_key, endpoint, region),
        }
    }

    /// Same client (and connection pool) but targeting another bucket
    pub fn with_bucket(&self, bucket: impl Into<String>) -> RadosGW {
        RadosGW {
            bucket: Some(bucket.into()),
            client: self.client.clone(),
        }
    }

    #[instrument(skip(access_key, secret_key), level = "trace")]
    fn get_client(
        access_key: String,
        secret_key: String,
        endpoint: Option<String>,
        region: Option<String>,
    ) -> S3Client {
        let creds = Credentials::from_keys(access_key, secret_key, None);
        // There is no global operation timeout: uploading a big part can legitimately take
        // several minutes. Each attempt is bounded instead.
        let timeout_config = TimeoutConfig::builder()
            .operation_attempt_timeout(Duration::from_secs(30 * 60))
            .connect_timeout(Duration::from_secs(10))
            .build();
        let retry_config = RetryConfigBuilder::new()
            .mode(RetryMode::Standard)
            .max_attempts(REQUESTS_MAX_ATTEMPTS)
            .build();

        let (endpoint_url, region) = match (endpoint, region) {
            // Can happen for other S3 like services
            (Some(endpoint), Some(region)) => (Some(endpoint), region),
            // Cellar: the region is not used but has to be set
            (Some(endpoint), None) => (Some(endpoint), "eu-west-1".to_string()),
            (None, Some(region)) => (None, region),
            (None, None) => unreachable!("Either an endpoint or a region has to be given"),
        };

        event!(
            Level::DEBUG,
            "Using client with endpoint: {:?}, region: {}",
            endpoint_url,
            region
        );

        let mut sdk_config = SdkConfig::builder()
            .retry_config(retry_config)
            .timeout_config(timeout_config)
            .region(Region::new(region))
            .behavior_version(BehaviorVersion::latest())
            // Fail transfers that stay completely stalled for too long instead of hanging forever
            .stalled_stream_protection(
                StalledStreamProtectionConfig::enabled()
                    .grace_period(Duration::from_secs(60))
                    .build(),
            );
        sdk_config.set_endpoint_url(endpoint_url);
        let sdk_config = sdk_config.build();

        let config = aws_sdk_s3::config::Builder::from(&sdk_config)
            .credentials_provider(creds)
            // Bodies are streamed from the source, we can't compute checksums upfront
            .request_checksum_calculation(
                aws_sdk_s3::config::RequestChecksumCalculation::WhenRequired,
            )
            .force_path_style(true)
            .build();
        S3Client::from_conf(config)
    }

    fn bucket(&self) -> &str {
        self.bucket
            .as_deref()
            .expect("This operation requires a client bound to a bucket")
    }

    #[instrument(skip(self, object_metadata, body), level = "debug")]
    pub async fn put_object(
        &self,
        key: &str,
        object_metadata: &ProviderObjectMetadata,
        size: i64,
        body: ByteStream,
    ) -> Result<PutObjectOutput, SdkError<PutObjectError, HttpResponse>> {
        self.client
            .put_object()
            .body(body)
            .key(key)
            .bucket(self.bucket())
            .content_length(size)
            .set_acl(canned_acl(object_metadata))
            .set_cache_control(object_metadata.cache_control.clone())
            .set_content_disposition(object_metadata.content_disposition.clone())
            .set_content_encoding(object_metadata.content_encoding.clone())
            .set_content_language(object_metadata.content_language.clone())
            .set_content_md5(object_metadata.content_md5.clone())
            .set_content_type(object_metadata.content_type.clone())
            .set_expires(
                object_metadata
                    .expires
                    .map(aws_smithy_types::date_time::DateTime::from_chrono_utc),
            )
            .set_metadata(user_metadata(object_metadata))
            .send()
            .await
    }

    #[instrument(skip(self, object_metadata), level = "debug")]
    pub async fn create_multipart_upload(
        &self,
        key: &str,
        object_metadata: &ProviderObjectMetadata,
    ) -> Result<CreateMultipartUploadOutput, SdkError<CreateMultipartUploadError, HttpResponse>>
    {
        self.client
            .create_multipart_upload()
            .key(key)
            .bucket(self.bucket())
            .set_acl(canned_acl(object_metadata))
            .set_cache_control(object_metadata.cache_control.clone())
            .set_content_disposition(object_metadata.content_disposition.clone())
            .set_content_encoding(object_metadata.content_encoding.clone())
            .set_content_language(object_metadata.content_language.clone())
            .set_content_type(object_metadata.content_type.clone())
            .set_expires(
                object_metadata
                    .expires
                    .map(aws_smithy_types::date_time::DateTime::from_chrono_utc),
            )
            .set_metadata(user_metadata(object_metadata))
            .send()
            .await
    }

    #[instrument(skip(self, body), level = "debug")]
    pub async fn put_object_part(
        &self,
        key: &str,
        size: i64,
        body: ByteStream,
        upload_id: &str,
        part_number: i32,
    ) -> Result<UploadPartOutput, SdkError<UploadPartError, HttpResponse>> {
        self.client
            .upload_part()
            .key(key)
            .bucket(self.bucket())
            .body(body)
            .upload_id(upload_id)
            .part_number(part_number)
            .content_length(size)
            .send()
            .await
    }

    #[instrument(skip(self, parts), level = "debug")]
    pub async fn complete_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
        parts: Vec<CompletedPart>,
    ) -> Result<CompleteMultipartUploadOutput, SdkError<CompleteMultipartUploadError, HttpResponse>>
    {
        self.client
            .complete_multipart_upload()
            .key(key)
            .bucket(self.bucket())
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            )
            .upload_id(upload_id)
            .send()
            .await
    }

    #[instrument(skip(self), level = "debug")]
    pub async fn abort_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
    ) -> Result<AbortMultipartUploadOutput, SdkError<AbortMultipartUploadError, HttpResponse>> {
        self.client
            .abort_multipart_upload()
            .key(key)
            .bucket(self.bucket())
            .upload_id(upload_id)
            .send()
            .await
    }

    /// Fetch one page of the listing. Returns the objects and whether there are more to fetch.
    #[instrument(skip(self), level = "trace")]
    async fn list_objects_page(
        &self,
        max_keys: i32,
        start_after: Option<String>,
    ) -> Result<(Vec<aws_sdk_s3::types::Object>, bool), SdkError<ListObjectsV2Error, HttpResponse>>
    {
        let output = self
            .client
            .list_objects_v2()
            .bucket(self.bucket())
            .set_start_after(start_after)
            .max_keys(max_keys)
            .send()
            .await?;

        let is_truncated = output.is_truncated.unwrap_or(false);
        Ok((output.contents.unwrap_or_default(), is_truncated))
    }

    /// Stream the objects of the bucket, in lexicographical order, page by page.
    ///
    /// - `page_size`: number of keys requested for each ListObjectsV2 call (max 1000)
    /// - `max_keys`: maximum number of keys returned in total. None for no limit
    ///
    /// Errors returned by the S3 API are kept as `SdkError<ListObjectsV2Error, _>` inside
    /// the `anyhow::Error` so callers can downcast them (e.g. to detect NoSuchBucket).
    pub fn list_objects(
        &self,
        page_size: usize,
        max_keys: Option<usize>,
        start_after: Option<String>,
    ) -> ListingStream<'_> {
        let page_size = page_size.clamp(1, MAX_FETCH_KEYS);

        Box::pin(futures::stream::unfold(
            Some((start_after, 0usize)),
            move |state| async move {
                let (start_after, total_keys) = state?;
                let request_size = match max_keys {
                    Some(max) if total_keys >= max => return None,
                    Some(max) => page_size.min(max - total_keys),
                    None => page_size,
                };

                event!(
                    Level::DEBUG,
                    "Listing objects (bucket={:?}): start_after={:?}, max_keys={}, total_keys={}",
                    self.bucket,
                    start_after,
                    request_size,
                    total_keys
                );

                match self
                    .list_objects_page(request_size as i32, start_after.clone())
                    .await
                {
                    Ok((objects, is_truncated)) => {
                        let objects = match objects
                            .iter()
                            .map(ProviderObject::try_from)
                            .collect::<anyhow::Result<Vec<_>>>()
                        {
                            Ok(objects) => objects,
                            // Stop the listing after this error
                            Err(error) => return Some((Err(error), None)),
                        };

                        event!(
                            Level::DEBUG,
                            "Listing objects (bucket={:?}): got {} objects, truncated={}",
                            self.bucket,
                            objects.len(),
                            is_truncated
                        );

                        let last_key = objects.last().map(|o| o.get_key().to_string())?;
                        let next_state =
                            is_truncated.then(|| (Some(last_key), total_keys + objects.len()));
                        Some((Ok(objects), next_state))
                    }
                    // Stop the listing after this error
                    Err(error) => Some((Err(anyhow::Error::from(error)), None)),
                }
            },
        ))
    }

    #[instrument(skip(self), level = "debug")]
    pub async fn delete_object(
        &self,
        key: &str,
    ) -> Result<(), SdkError<DeleteObjectError, HttpResponse>> {
        self.client
            .delete_object()
            .bucket(self.bucket())
            .key(key)
            .send()
            .await
            .map(|_| ())
    }

    #[instrument(skip(self), level = "debug")]
    pub async fn list_buckets(&self) -> anyhow::Result<Vec<Bucket>> {
        let mut buckets = Vec::new();
        let mut pages = self.client.list_buckets().into_paginator().send();
        while let Some(page) = pages.next().await {
            buckets.extend(page?.buckets.unwrap_or_default());
        }
        Ok(buckets)
    }

    pub async fn get_buckets(&self) -> anyhow::Result<Vec<String>> {
        Ok(self
            .list_buckets()
            .await?
            .into_iter()
            .filter_map(|b| b.name)
            .collect())
    }

    #[instrument(skip(self), level = "debug")]
    pub async fn create_bucket(
        &self,
        bucket: &str,
    ) -> Result<(), SdkError<CreateBucketError, HttpResponse>> {
        // TODO: check if original bucket is public and if it is, apply the same ACL here
        // There might also be some policies, we need to create them.
        self.client
            .create_bucket()
            .bucket(bucket)
            .send()
            .await
            .map(|_| ())
    }

    /// Returns whether the object has a public-read ACL. Errors are logged and
    /// treated as a private object.
    async fn is_object_public(&self, key: &str) -> bool {
        match self
            .client
            .get_object_acl()
            .bucket(self.bucket())
            .key(key)
            .send()
            .await
        {
            Ok(acl) => acl_has_public_read(&acl),
            Err(error) => {
                event!(
                    Level::WARN,
                    "Failed to fetch ACL for object {}: {:?}. Defaulting to private ACL.",
                    key,
                    error
                );
                false
            }
        }
    }

    /// Download an object: its metadata (from the GET response headers and its ACL)
    /// and its body stream. The ACL is fetched concurrently with the object itself.
    #[instrument(skip(self, object), fields(key = object.get_key()), level = "debug")]
    pub async fn get_object(
        &self,
        object: &ProviderObject,
    ) -> Result<SourceObject, SdkError<GetObjectError, HttpResponse>> {
        let key = object.get_key();
        let get = self
            .client
            .get_object()
            .bucket(self.bucket())
            .key(key)
            .send();
        let (output, acl_public) = tokio::join!(get, self.is_object_public(key));
        let output: GetObjectOutput = output?;

        let mut metadata = ProviderObjectMetadata::from(&output);
        metadata.acl_public = acl_public;

        Ok(SourceObject {
            metadata,
            body: output.body,
        })
    }
}

fn canned_acl(metadata: &ProviderObjectMetadata) -> Option<ObjectCannedAcl> {
    metadata.acl_public.then_some(ObjectCannedAcl::PublicRead)
}

fn user_metadata(
    metadata: &ProviderObjectMetadata,
) -> Option<std::collections::HashMap<String, String>> {
    (!metadata.user_metadata.is_empty()).then(|| metadata.user_metadata.clone())
}

fn acl_has_public_read(acl: &GetObjectAclOutput) -> bool {
    acl.grants().iter().any(|grant| {
        let is_public_group = grant
            .grantee()
            .and_then(|grantee| grantee.uri())
            .is_some_and(|uri| uri == PUBLIC_READ_GROUP_URI);

        is_public_group
            && matches!(
                grant.permission(),
                Some(Permission::Read) | Some(Permission::FullControl)
            )
    })
}
