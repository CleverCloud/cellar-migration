use std::{
    collections::HashMap,
    fmt::Debug,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use aws_sdk_s3::{operation::get_object::GetObjectOutput, primitives::ByteStream};
use aws_smithy_types_convert::date_time::DateTimeExt;
use base64::Engine;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use http_body::Frame;
use tracing::{Level, event};

use crate::radosgw::RadosGW;

#[derive(Clone)]
pub struct ProviderConf {
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub access_key: String,
    pub secret_key: String,
    pub bucket: Option<String>,
}

impl Debug for ProviderConf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderConf")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("access_key", &self.access_key)
            .field("secret_key", &"<redacted>")
            .field("bucket", &self.bucket)
            .finish()
    }
}

impl ProviderConf {
    pub fn new(
        endpoint: Option<String>,
        region: Option<String>,
        access_key: String,
        secret_key: String,
        bucket: Option<String>,
    ) -> ProviderConf {
        ProviderConf {
            endpoint,
            region,
            access_key,
            secret_key,
            bucket,
        }
    }

    pub fn with_bucket(&self, bucket: Option<String>) -> ProviderConf {
        ProviderConf {
            bucket,
            ..self.clone()
        }
    }
}

#[derive(Clone, Debug)]
pub struct ProviderObject {
    key: String,
    last_modified: DateTime<Utc>,
    etag: String,
    size: u64,
}

impl ProviderObject {
    #[cfg(test)]
    pub fn new(key: &str, last_modified: DateTime<Utc>, etag: &str, size: u64) -> Self {
        ProviderObject {
            key: key.to_string(),
            last_modified,
            etag: etag.to_string(),
            size,
        }
    }

    pub fn get_key(&self) -> &str {
        &self.key
    }

    pub fn get_size(&self) -> u64 {
        self.size
    }

    /// Returns true if the destination object `other` doesn't need to be synchronized again
    /// from `self` (the source object).
    pub fn is_synchronized_with(&self, other: &ProviderObject) -> bool {
        if other.key != self.key || other.size != self.size {
            return false;
        }

        if other.etag == self.etag {
            true
        } else if self.etag.contains('-') {
            event!(
                Level::DEBUG,
                "Object {} has been uploaded using multipart upload. Falling back to last modification date to compare objects.",
                self.key
            );
            self.last_modified < other.last_modified
        } else if other.etag.contains('-') {
            event!(
                Level::DEBUG,
                "Object {} has been uploaded without multipart on source bucket but with multipart on destination bucket. Falling back to last modification date to compare objects.",
                self.key
            );
            self.last_modified < other.last_modified
        } else {
            false
        }
    }
}

impl TryFrom<&aws_sdk_s3::types::Object> for ProviderObject {
    type Error = anyhow::Error;

    fn try_from(value: &aws_sdk_s3::types::Object) -> Result<Self, Self::Error> {
        let key = value
            .key
            .clone()
            .ok_or_else(|| anyhow::anyhow!("Listed object has no key"))?;
        let last_modified = value
            .last_modified
            .ok_or_else(|| anyhow::anyhow!("Object {key} has no last modification date"))?
            .to_chrono_utc()
            .map_err(|e| anyhow::anyhow!("Object {key} has an invalid modification date: {e}"))?;

        Ok(ProviderObject {
            last_modified,
            etag: value.e_tag.clone().unwrap_or_default(),
            size: value.size.unwrap_or_default().max(0) as u64,
            key,
        })
    }
}

#[derive(Debug, Default)]
pub struct ProviderObjectMetadata {
    pub acl_public: bool,
    pub content_type: Option<String>,
    pub cache_control: Option<String>,
    pub content_disposition: Option<String>,
    pub content_encoding: Option<String>,
    pub content_language: Option<String>,
    pub content_md5: Option<String>,
    pub expires: Option<DateTime<Utc>>,
    pub user_metadata: HashMap<String, String>,
}

/// Convert an hex ETag (MD5 of a single part object) to a base64 Content-MD5 value.
/// Multipart ETags (containing a `-`) are not MD5 of the object and return None.
fn etag_to_content_md5(etag: &str) -> Option<String> {
    let hex_md5 = etag.trim_matches('"');
    if hex_md5.len() != 32 || hex_md5.contains('-') {
        return None;
    }

    hex::decode(hex_md5)
        .ok()
        .map(|bytes| base64::engine::general_purpose::STANDARD.encode(bytes))
}

impl From<&GetObjectOutput> for ProviderObjectMetadata {
    fn from(value: &GetObjectOutput) -> Self {
        let expires = value
            .expires_string()
            .and_then(|s| match DateTime::parse_from_rfc2822(s) {
                Ok(date) => Some(date.with_timezone(&Utc)),
                Err(error) => {
                    event!(
                        Level::WARN,
                        "Ignoring invalid Expires header '{}': {}",
                        s,
                        error
                    );
                    None
                }
            });

        ProviderObjectMetadata {
            acl_public: false,
            content_type: value.content_type.clone(),
            cache_control: value.cache_control.clone(),
            content_disposition: value.content_disposition.clone(),
            content_encoding: value.content_encoding.clone(),
            content_language: value.content_language.clone(),
            content_md5: value.e_tag().and_then(etag_to_content_md5),
            expires,
            user_metadata: value.metadata.clone().unwrap_or_default(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum Providers {
    Cellar,
    AwsS3,
}

impl TryFrom<&str> for Providers {
    type Error = String;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "cellar" => Ok(Providers::Cellar),
            "aws-s3" => Ok(Providers::AwsS3),
            _ => Err(format!(
                "Failed to parse provider name: {value} (expected cellar or aws-s3)"
            )),
        }
    }
}

pub fn get_provider(provider: &Providers, conf: ProviderConf) -> RadosGW {
    match provider {
        Providers::Cellar => RadosGW::new(
            conf.endpoint,
            None,
            conf.access_key,
            conf.secret_key,
            conf.bucket,
        ),
        Providers::AwsS3 => RadosGW::new(
            None,
            conf.region,
            conf.access_key,
            conf.secret_key,
            conf.bucket,
        ),
    }
}

/// The source download stream, shared between all the parts of an upload.
/// Bytes read from the source but belonging to the next part are kept in `leftover`.
pub struct SharedSource {
    stream: ByteStream,
    leftover: Option<Bytes>,
}

impl SharedSource {
    pub fn new(stream: ByteStream) -> Arc<Mutex<SharedSource>> {
        Arc::new(Mutex::new(SharedSource {
            stream,
            leftover: None,
        }))
    }
}

/// A request body that streams exactly `remaining` bytes from a shared source stream.
/// It is used both for single part uploads (the whole object) and for each part
/// of a multipart upload. If the source stream ends before, an error is returned
/// so the upload is aborted instead of silently truncating the object.
pub struct PartBody {
    source: Arc<Mutex<SharedSource>>,
    remaining: u64,
}

impl PartBody {
    pub fn new(source: Arc<Mutex<SharedSource>>, size: u64) -> PartBody {
        PartBody {
            source,
            remaining: size,
        }
    }

    pub fn into_byte_stream(self) -> ByteStream {
        ByteStream::from_body_1_x(self)
    }
}

impl http_body::Body for PartBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.remaining == 0 {
            return Poll::Ready(None);
        }

        let source = self.source.clone();
        let mut source = source.lock().expect("source stream mutex poisoned");

        let mut chunk = match source.leftover.take() {
            Some(chunk) => chunk,
            None => match Pin::new(&mut source.stream).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(chunk))) => chunk,
                Poll::Ready(Some(Err(error))) => {
                    return Poll::Ready(Some(Err(std::io::Error::other(error))));
                }
                Poll::Ready(None) => {
                    return Poll::Ready(Some(Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!(
                            "source stream ended while {} bytes were still expected",
                            self.remaining
                        ),
                    ))));
                }
            },
        };

        if chunk.len() as u64 > self.remaining {
            let rest = chunk.split_off(self.remaining as usize);
            source.leftover = Some(rest);
        }

        self.remaining -= chunk.len() as u64;
        Poll::Ready(Some(Ok(Frame::data(chunk))))
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.remaining)
    }

    fn is_end_stream(&self) -> bool {
        self.remaining == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    fn object(key: &str, etag: &str, size: u64, ts: i64) -> ProviderObject {
        ProviderObject::new(key, DateTime::from_timestamp(ts, 0).unwrap(), etag, size)
    }

    #[test]
    fn same_etag_is_synchronized() {
        let src = object("a", "\"abc\"", 10, 100);
        assert!(src.is_synchronized_with(&object("a", "\"abc\"", 10, 50)));
        assert!(!src.is_synchronized_with(&object("a", "\"abd\"", 10, 200)));
        assert!(!src.is_synchronized_with(&object("a", "\"abc\"", 11, 200)));
    }

    #[test]
    fn multipart_falls_back_to_date() {
        let src = object("a", "\"abc-2\"", 10, 100);
        assert!(src.is_synchronized_with(&object("a", "\"def-3\"", 10, 200)));
        assert!(!src.is_synchronized_with(&object("a", "\"def-3\"", 10, 50)));
    }

    #[test]
    fn content_md5_from_etag() {
        assert_eq!(
            etag_to_content_md5("\"d41d8cd98f00b204e9800998ecf8427e\"").as_deref(),
            Some("1B2M2Y8AsgTpgAmY7PhCfg==")
        );
        assert_eq!(
            etag_to_content_md5("\"d41d8cd98f00b204e9800998ecf8427e-2\""),
            None
        );
        assert_eq!(etag_to_content_md5("\"\""), None);
    }

    fn source_from_chunks(chunks: Vec<&'static [u8]>) -> Arc<Mutex<SharedSource>> {
        let stream = futures::stream::iter(
            chunks
                .into_iter()
                .map(|c| Ok::<_, std::io::Error>(http_body::Frame::data(Bytes::from_static(c)))),
        );
        let body = http_body_util::StreamBody::new(stream);
        SharedSource::new(ByteStream::from_body_1_x(body))
    }

    #[tokio::test]
    async fn parts_split_source_stream() {
        let source = source_from_chunks(vec![b"abcd", b"efghij", b"k"]);
        let mut parts = Vec::new();
        for size in [3u64, 3, 3, 2] {
            let body = PartBody::new(source.clone(), size);
            parts.push(body.collect().await.unwrap().to_bytes());
        }
        assert_eq!(parts, vec!["abc", "def", "ghi", "jk"]);
    }

    #[tokio::test]
    async fn part_body_fails_on_truncated_source() {
        let source = source_from_chunks(vec![b"abc"]);
        let body = PartBody::new(source, 5);
        assert!(body.collect().await.is_err());
    }
}
