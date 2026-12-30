//! S3-compatible backend (rustfs for local dev / CI).
//!
//! Uses `aws-sdk-s3` for all operations. GET responses are streamed via
//! presigned URLs + `reqwest` because the SDK's `GetObjectOutput::body()`
//! returns `&ByteStream` with no owned-body extractor. All other operations
//! (PUT, HEAD, DELETE, LIST) use the SDK directly.
//!
//! ## Version tokens
//!
//! S3 `ETags` are used as opaque `Version` strings. Quotes are stripped
//! consistently on read and never stored. For non-multipart uploads the
//! `ETag` is the MD5 of the content; for multipart uploads it is a compound
//! hash. Callers never parse the token — equality comparison suffices.
//!
//! ## Conditional PUT
//!
//! `PutMode::Create`    → `If-None-Match: *`  (object must not exist).
//! `PutMode::Update(v)` → `If-Match: <etag>`  (CAS on current `ETag`), the `ETag`
//! *unquoted*: Hetzner Object Storage rejects the quoted form with 412 even when it is
//! current (`conditional_headers_carry_unquoted_etags`).
//! On failure the SDK returns a `PreconditionFailed` service error; we fill
//! `current` via a follow-up HEAD when the SDK doesn't include it. A 5xx on a
//! conditional PUT is ambiguous and is settled by re-reading the object
//! (`S3Store::put_settled`): Hetzner answers many losing conditional PUTs with
//! `500 UnknownError` instead of 412.
//!
//! ## Conditional DELETE
//!
//! S3 has no native conditional delete. We emulate via HEAD (read `ETag`) +
//! compare + DELETE, documenting the inherent check-then-act race: a
//! concurrent writer could replace the object between HEAD and DELETE.
//! Acceptable for walgit's lease-guarded semantics.
//!
//! ## Multipart upload
//!
//! Objects above `cfg.multipart_threshold` use `CreateMultipartUpload` +
//! `UploadPart` + `CompleteMultipartUpload`. `CreateMultipartUpload` does NOT
//! support `If-None-Match`/`If-Match` in the S3 API, so multipart is only
//! used for `PutMode::Overwrite`. For walgit's immutable pack objects
//! (`PutMode::Create`) we use single-shot PUT when the object is large,
//! accepting the (tiny) risk of concurrent create races. CAS-rewritten
//! objects (manifests, leases, bundle lists) are always small → single-shot
//! PUT with conditional headers.
//!
//! ## rustfs compatibility (tested with rustfs/rustfs:latest)
//!
//! See the compatibility notes at the bottom of this file.

use std::ops::Range;
use std::time::Duration;

use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::Credentials;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream as S3ByteStream;
use bytes::Bytes;
use futures::StreamExt;

use crate::{
    BoxStream, GetOptions, GetResult, ObjectMeta, ObjectStore, PutBody, PutMode, PutOptions,
    Result, StoreError, Version, util,
};

/// S3-compatible object store.
pub struct S3Store {
    client: S3Client,
    bucket: String,
    /// reqwest client for streaming GETs via presigned URLs.
    http: reqwest::Client,
    multipart_threshold: u64,
    multipart_part_size: u64,
}

/// Deadlines on every request, as the GCS client has: an S3 endpoint that accepts a request and
/// never answers must not hang a push (and every later push to that repository). A timed-out
/// request is `Retryable`, which for a conditional PUT means "settle by re-reading".
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const META_DEADLINE: Duration = Duration::from_secs(30);
const READ_OPEN_DEADLINE: Duration = Duration::from_mins(1);
/// Between two chunks of a streaming body (not the whole stream).
const READ_IDLE_TIMEOUT: Duration = Duration::from_mins(1);
const PUT_MIN_DEADLINE: Duration = Duration::from_secs(30);
/// Uploads get this many bytes per second on top of `PUT_MIN_DEADLINE` (a 1 MiB/s floor).
const PUT_BYTES_PER_SEC: u64 = 1024 * 1024;

fn put_deadline(bytes: u64) -> Duration {
    PUT_MIN_DEADLINE + Duration::from_secs(bytes / PUT_BYTES_PER_SEC)
}

/// `fut`, or a `Retryable` error once `deadline` passes.
async fn within<T>(
    deadline: Duration,
    what: &str,
    key: &str,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(deadline, fut).await {
        Ok(r) => r,
        Err(_) => Err(StoreError::Retryable(anyhow::anyhow!(
            "s3 {what} {key}: no answer within {deadline:?}"
        ))),
    }
}

/// Attempts of a conditional PUT whose errors left the object unchanged.
const CONDITIONAL_PUT_ATTEMPTS: u32 = 4;

/// See [`S3Store::settle`].
enum Settled {
    Ours(ObjectMeta),
    Lost(Option<Version>),
    Unchanged(Option<Version>),
}

impl S3Store {
    /// Build a store from `walgit-config::StoreConfig`.
    ///
    /// Credentials are read from the env vars named in
    /// `cfg.s3.access_key_env` / `cfg.s3.secret_key_env`
    /// (defaults `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`), plus
    /// `AWS_SESSION_TOKEN` when present.
    pub fn new(cfg: &walgit_config::StoreConfig) -> anyhow::Result<Self> {
        let access_key = std::env::var(&cfg.s3.access_key_env).map_err(|_| {
            anyhow::anyhow!("s3: env var {} not set (access key)", cfg.s3.access_key_env)
        })?;
        let secret_key = std::env::var(&cfg.s3.secret_key_env).map_err(|_| {
            anyhow::anyhow!("s3: env var {} not set (secret key)", cfg.s3.secret_key_env)
        })?;

        let creds = static_credentials(
            &access_key,
            &secret_key,
            std::env::var("AWS_SESSION_TOKEN").ok(),
        );
        let client = production_client(cfg, creds);
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_IDLE_TIMEOUT)
            .build()?;

        Ok(S3Store {
            client,
            bucket: cfg.bucket.clone(),
            http,
            multipart_threshold: cfg.multipart_threshold.as_u64(),
            multipart_part_size: cfg.multipart_part_size.as_u64(),
        })
    }

    /// `bytes=start-(end-1)` for a half-open range (S3 Range is inclusive).
    fn range_header(range: &Range<u64>) -> String {
        format!("bytes={}-{}", range.start, range.end.saturating_sub(1))
    }

    // ---- GET via presigned URL + reqwest (true streaming) ---------------

    async fn presigned_get(&self, key: &str, opts: &GetOptions) -> Result<reqwest::Response> {
        let presigning = PresigningConfig::expires_in(Duration::from_mins(1))
            .map_err(|e| StoreError::other(anyhow::anyhow!("presigning config: {e}")))?;

        let mut builder = self.client.get_object().bucket(&self.bucket).key(key);

        if let Some(v) = &opts.if_none_match {
            builder = builder.if_none_match(v.as_str());
        }
        if let Some(v) = &opts.if_match {
            builder = builder.if_match(v.as_str());
        }
        if let Some(r) = &opts.range {
            builder = builder.range(Self::range_header(r));
        }

        let presigned = builder
            .presigned(presigning)
            .await
            .map_err(|e| StoreError::other(anyhow::anyhow!("presigning get: {e}")))?;

        let mut req = self.http.get(presigned.uri());
        for (name, value) in presigned.headers() {
            req = req.header(name, value);
        }

        match tokio::time::timeout(READ_OPEN_DEADLINE, req.send()).await {
            Ok(r) => r.map_err(|e| StoreError::retryable(anyhow::anyhow!("s3 get http: {e}"))),
            Err(_) => Err(StoreError::Retryable(anyhow::anyhow!(
                "s3 get {key}: no answer within {READ_OPEN_DEADLINE:?}"
            ))),
        }
    }

    fn get_result_from_response(key: &str, resp: reqwest::Response) -> Result<GetResult> {
        let status = resp.status();
        let etag = resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim_matches('"').to_owned());
        let content_length = resp
            .headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());

        // `ObjectMeta::size` is the size of the whole object (as on GCS/memory),
        // also for range reads: `Content-Range: bytes a-b/total` carries it.
        let total = resp
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.rsplit_once('/'))
            .and_then(|(_, t)| t.trim().parse::<u64>().ok());

        match status.as_u16() {
            200 | 206 => {
                let version = Version::new(etag.as_deref().unwrap_or(""));
                let meta = ObjectMeta {
                    key: key.into(),
                    size: total.or(content_length).unwrap_or(0),
                    version,
                };
                let body = resp
                    .bytes_stream()
                    .map(|r| r.map_err(|e| StoreError::retryable(anyhow::anyhow!("s3 body: {e}"))))
                    .boxed();
                Ok(GetResult::Object { meta, body })
            }
            304 => Ok(GetResult::NotModified {
                version: Version::new(etag.as_deref().unwrap_or("")),
            }),
            404 => Err(StoreError::NotFound { key: key.into() }),
            412 => Err(StoreError::PreconditionFailed {
                key: key.into(),
                current: etag.map(Version::new),
            }),
            s if s >= 500 || s == 429 => {
                Err(StoreError::Retryable(anyhow::anyhow!("s3 get status {s}")))
            }
            s => Err(StoreError::Other(anyhow::anyhow!("s3 get status {s}"))),
        }
    }
}

// ---- PutBody → SDK ByteStream ------------------------------------------

async fn body_to_s3(body: PutBody) -> Result<(S3ByteStream, u64)> {
    Ok(match body {
        PutBody::Bytes(b) => {
            let len = b.len() as u64;
            (S3ByteStream::from(b), len)
        }
        PutBody::Stream { len, stream } => {
            // Collect into Bytes: walgit's Stream bodies are small objects
            // (manifests, leases). Large packs use PutBody::File which
            // streams via ByteStream::read_from().
            let collected =
                util::collect(stream, usize::try_from(len).map_err(StoreError::other)?).await?;
            (S3ByteStream::from(collected), len)
        }
        PutBody::File(path) => {
            let meta = tokio::fs::metadata(&path)
                .await
                .map_err(|e| StoreError::other(anyhow::anyhow!("stat {}: {e}", path.display())))?;
            let len = meta.len();
            let stream = S3ByteStream::read_from()
                .path(&path)
                .buffer_size(64 * 1024)
                .build()
                .await
                .map_err(|e| StoreError::other(anyhow::anyhow!("file stream: {e}")))?;
            (stream, len)
        }
    })
}

// ---- error classification ----------------------------------------------

/// Extract the error code string from an `SdkError`'s service error metadata.
fn err_code<E>(err: &aws_sdk_s3::error::SdkError<E>) -> Option<&str>
where
    E: aws_sdk_s3::error::ProvideErrorMetadata,
{
    err.as_service_error().and_then(|e| e.meta().code())
}

/// S3 error codes that mean "the service could not serve this request now",
/// as opposed to "this request is wrong". The GCS counterpart is
/// `gcs::is_retryable`'s status set.
fn is_transient_code(code: &str) -> bool {
    matches!(
        code,
        // Throttling: the request rate exceeded what the prefix will take.
        "SlowDown" | "RequestLimitExceeded" | "ThrottlingException" | "TooManyRequests"
        // The service's own faults.
        | "InternalError" | "ServiceUnavailable"
        // The socket went idle mid-PUT; S3 reports this as 400 RequestTimeout.
        | "RequestTimeout"
    )
}

/// HTTP statuses that mean the same, for services whose error codes we do not
/// recognise (rustfs and other S3-compatible stores do not all use AWS codes).
fn is_transient_status(status: u16) -> bool {
    matches!(status, 429 | 500 | 502 | 503 | 504)
}

/// Whether an SDK failure is worth another attempt at walgit's layer.
///
/// The SDK retries transient failures itself (standard mode, three attempts)
/// and surfaces what it could not absorb — but those leftovers are still
/// transient, and walgit has its own, longer-horizon retry above them:
/// `coord::cas_update` backs off and re-reads the manifest on `Retryable`, and
/// `smart::wal_err` turns it into a 503 the git client can retry rather than a
/// 500 it cannot. Everything here used to collapse into `Other`, so a
/// throttled manifest CAS failed the push outright on S3 while the same
/// throttle on GCS was absorbed.
fn is_retryable<E>(err: &aws_sdk_s3::error::SdkError<E>) -> bool
where
    E: aws_sdk_s3::error::ProvideErrorMetadata,
{
    // No response at all: a timeout or a connection that never landed.
    if matches!(
        err,
        aws_sdk_s3::error::SdkError::TimeoutError(_)
            | aws_sdk_s3::error::SdkError::DispatchFailure(_)
    ) {
        return true;
    }
    err_code(err).is_some_and(is_transient_code)
        || err
            .raw_response()
            .is_some_and(|r| is_transient_status(r.status().as_u16()))
}

/// Wrap an SDK failure, keeping the retryable/permanent distinction that
/// `StoreError::is_retryable` is read for.
fn classify_error<E>(context: &str, err: &aws_sdk_s3::error::SdkError<E>) -> StoreError
where
    E: aws_sdk_s3::error::ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    if is_retryable(err) {
        StoreError::Retryable(anyhow::anyhow!("{context}: {err}"))
    } else {
        StoreError::Other(anyhow::anyhow!("{context}: {err}"))
    }
}

fn classify_put_error(
    key: &str,
    err: &aws_sdk_s3::error::SdkError<aws_sdk_s3::operation::put_object::PutObjectError>,
) -> StoreError {
    let code = err_code(err).unwrap_or("");
    match code {
        "PreconditionFailed" | "ConditionalRequestConflict" => StoreError::PreconditionFailed {
            key: key.into(),
            current: None,
        },
        _ => classify_error("s3 put error", err),
    }
}

fn classify_list_error(
    err: &aws_sdk_s3::error::SdkError<aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error>,
) -> StoreError {
    classify_error("s3 list error", err)
}

#[async_trait::async_trait]
impl ObjectStore for S3Store {
    fn backend(&self) -> &'static str {
        "s3"
    }

    async fn get(&self, key: &str, opts: GetOptions) -> Result<GetResult> {
        let resp = self.presigned_get(key, &opts).await?;
        Self::get_result_from_response(key, resp)
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        within(META_DEADLINE, "head", key, async move {
            let resp = self
                .client
                .head_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await;

            match resp {
                Ok(out) => {
                    let etag = out.e_tag().map(|s| s.trim_matches('"').to_owned());
                    let size = u64::try_from(out.content_length().unwrap_or(0))
                        .map_err(StoreError::other)?;
                    Ok(Some(ObjectMeta {
                        key: key.into(),
                        size,
                        version: Version::new(etag.as_deref().unwrap_or("")),
                    }))
                }
                Err(err) => {
                    if let Some(aws_sdk_s3::operation::head_object::HeadObjectError::NotFound(_)) =
                        err.as_service_error()
                    {
                        return Ok(None);
                    }
                    Err(classify_error("s3 head error", &err))
                }
            }
        })
        .await
    }

    async fn put(&self, key: &str, body: PutBody, opts: PutOptions) -> Result<ObjectMeta> {
        Box::pin(self.put_settled(key, body, opts)).await
    }

    async fn delete(&self, key: &str, if_version: Option<Version>) -> Result<()> {
        within(META_DEADLINE, "delete", key, async move {
            if let Some(want) = &if_version {
                // S3 has no conditional delete: emulate via HEAD + compare + DELETE.
                // RACE: a concurrent writer could replace the object between HEAD
                // and DELETE. Acceptable for walgit's lease-guarded semantics.
                let head = self.head(key).await?;
                match head {
                    None => return Err(StoreError::NotFound { key: key.into() }),
                    Some(meta) if &meta.version != want => {
                        return Err(StoreError::PreconditionFailed {
                            key: key.into(),
                            current: Some(meta.version),
                        });
                    }
                    _ => {}
                }
            }

            let resp = self
                .client
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await;

            match resp {
                Ok(_) => Ok(()),
                Err(err) => {
                    // S3 DeleteObject is idempotent: deleting a non-existent key
                    // returns Ok, not an error. If we get here, it's a real error.
                    // For unconditional deletes we treat any error as transient.
                    if if_version.is_none() {
                        // Unconditional delete — be lenient (idempotent on S3/rustfs).
                        let err_str = err.to_string();
                        if err_str.contains("404")
                            || err_str.contains("NoSuchKey")
                            || err_str.contains("not found")
                        {
                            return Ok(());
                        }
                    }
                    Err(classify_error("s3 delete error", &err))
                }
            }
        })
        .await
    }

    fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let prefix = prefix.to_owned();
        let start_after = start_after.map(std::borrow::ToOwned::to_owned);

        Box::pin(futures::stream::unfold(
            ListState {
                client,
                bucket,
                prefix,
                start_after,
                continuation_token: None,
                started: false,
                buffer: Vec::new().into_iter(),
            },
            |mut state| async move {
                // Drain buffered items first.
                if let Some(item) = state.buffer.next() {
                    return Some((item, state));
                }

                if state.started && state.continuation_token.is_none() {
                    return None;
                }
                state.started = true;

                let mut builder = state
                    .client
                    .list_objects_v2()
                    .bucket(&state.bucket)
                    .prefix(&state.prefix)
                    .max_keys(1000);

                if let Some(sa) = &state.start_after {
                    builder = builder.start_after(sa);
                }
                if let Some(ct) = &state.continuation_token {
                    builder = builder.continuation_token(ct);
                }

                let Ok(page) = tokio::time::timeout(META_DEADLINE, builder.send()).await else {
                    let e = StoreError::Retryable(anyhow::anyhow!(
                        "s3 list: no answer within {META_DEADLINE:?}"
                    ));
                    return Some((Err(e), state));
                };
                match page {
                    Ok(resp) => {
                        let items: Vec<Result<ObjectMeta>> = resp
                            .contents()
                            .iter()
                            .map(|obj| {
                                let etag = obj.e_tag().map(|s| s.trim_matches('"').to_owned());
                                Ok(ObjectMeta {
                                    key: obj.key().unwrap_or("").to_owned(),
                                    size: u64::try_from(obj.size().unwrap_or(0))
                                        .map_err(StoreError::other)?,
                                    version: Version::new(etag.as_deref().unwrap_or("")),
                                })
                            })
                            .collect();

                        state.continuation_token = resp
                            .is_truncated()
                            .unwrap_or(false)
                            .then(|| {
                                resp.next_continuation_token()
                                    .map(std::borrow::ToOwned::to_owned)
                            })
                            .flatten();
                        state.buffer = items.into_iter();

                        let item = state.buffer.next();
                        item.map(|i| (i, state))
                    }
                    Err(err) => Some((Err(classify_list_error(&err)), state)),
                }
            },
        ))
    }

    async fn list_prefixes(&self, prefix: &str) -> Result<Vec<String>> {
        within(META_DEADLINE, "list", prefix, async move {
            let mut out = Vec::new();
            let mut continuation_token: Option<String> = None;
            loop {
                let mut builder = self
                    .client
                    .list_objects_v2()
                    .bucket(&self.bucket)
                    .prefix(prefix)
                    .delimiter("/")
                    .max_keys(1000);
                if let Some(ct) = &continuation_token {
                    builder = builder.continuation_token(ct);
                }
                let resp = builder.send().await.map_err(|e| classify_list_error(&e))?;
                out.extend(
                    resp.common_prefixes()
                        .iter()
                        .filter_map(|p| p.prefix().map(str::to_owned)),
                );
                continuation_token = resp
                    .is_truncated()
                    .unwrap_or(false)
                    .then(|| {
                        resp.next_continuation_token()
                            .map(std::borrow::ToOwned::to_owned)
                    })
                    .flatten();
                if continuation_token.is_none() {
                    break;
                }
            }
            out.sort();
            out.dedup();
            Ok(out)
        })
        .await
    }

    /// A presigned GET (1 h): the edge needs no credentials and `Range` stays free (unsigned).
    async fn accel_target(&self, key: &str) -> Option<crate::AccelTarget> {
        let url = self
            .signed_get_url(key, Duration::from_hours(1))
            .await
            .ok()
            .flatten()?;
        Some(crate::AccelTarget {
            url,
            authorization: None,
        })
    }

    fn supports_compose(&self) -> bool {
        true
    }

    /// Concatenate `sources` into `dest` with one multipart upload whose parts are
    /// `UploadPartCopy` byte ranges of the sources — nothing streams through this process
    /// except the parts S3 will not copy: every part but the last must be >= 5 MiB, so a
    /// small source (a bundle header in front of a 30 GB pack) is fetched and uploaded
    /// together with the beginning of the next source as one ordinary part.
    async fn compose(
        &self,
        dest: &str,
        sources: &[String],
        opts: PutOptions,
    ) -> Result<ObjectMeta> {
        const MIN_PART: u64 = 5 * 1024 * 1024;
        const COPY_PART: u64 = 1024 * 1024 * 1024; // <= 5 GiB per UploadPartCopy
        if sources.is_empty() {
            return Err(StoreError::InvalidArgument(
                "compose needs at least one source".into(),
            ));
        }
        if let PutMode::Create = opts.mode
            && self.head(dest).await?.is_some()
        {
            return Err(StoreError::PreconditionFailed {
                key: dest.to_owned(),
                current: None,
            });
        }
        // Sizes first: the layout of parts depends on them.
        let mut sizes = Vec::with_capacity(sources.len());
        for src in sources {
            let m = self
                .head(src)
                .await?
                .ok_or_else(|| StoreError::NotFound { key: src.clone() })?;
            sizes.push(m.size);
        }
        let mut total = 0u64;
        let mut layout = Vec::with_capacity(sources.len());
        for (source, size) in sources.iter().zip(&sizes) {
            let end = total
                .checked_add(*size)
                .ok_or_else(|| StoreError::other(anyhow::anyhow!("compose size overflow")))?;
            layout.push((total, end, source));
            total = end;
        }
        // The virtual concatenation, cut into parts: a part is [start, end) of the whole.
        // Runs that lie inside one source and are >= MIN_PART become copies; everything else
        // (a small source, the tail that pads it to MIN_PART) is read and uploaded.
        let mut create = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(dest);
        if let Some(ct) = opts.content_type {
            create = create.content_type(ct);
        }
        if opts.immutable {
            create = create.cache_control("public, max-age=31536000, immutable");
        }
        let upload = create
            .send()
            .await
            .map_err(|e| classify_error("s3 create multipart", &e))?;
        let upload_id = upload
            .upload_id()
            .ok_or_else(|| {
                StoreError::other(anyhow::anyhow!("no upload_id from CreateMultipartUpload"))
            })?
            .to_owned();
        let mut parts: Vec<aws_sdk_s3::types::CompletedPart> = Vec::new();
        let mut part_number = 1i32;
        let mut pos: u64 = 0; // absolute offset into the concatenation
        let source_at = |position| {
            layout
                .iter()
                .find(|(_, end, _)| position < *end)
                .ok_or_else(|| {
                    StoreError::other(anyhow::anyhow!("compose source offset out of bounds"))
                })
        };
        let result: Result<()> = async {
            while pos < total {
                // Which source does `pos` fall in, and how far does it run?
                let &(src_start, src_end, source) = source_at(pos)?;
                let run = src_end - pos;
                let last_part = src_end == total;
                if run >= MIN_PART || last_part {
                    // Copy a range of this one source.
                    let len = run.min(COPY_PART);
                    let from = pos - src_start;
                    let part = self
                        .client
                        .upload_part_copy()
                        .bucket(&self.bucket)
                        .key(dest)
                        .upload_id(&upload_id)
                        .part_number(part_number)
                        .copy_source(format!(
                            "{}/{}",
                            self.bucket,
                            crate::util::encode_path(source)
                        ))
                        .copy_source_range(format!("bytes={from}-{}", from + len - 1))
                        .send()
                        .await
                        .map_err(|e| classify_error("s3 upload part copy", &e))?;
                    let etag = part
                        .copy_part_result()
                        .and_then(|r| r.e_tag())
                        .unwrap_or("")
                        .to_owned();
                    parts.push(
                        aws_sdk_s3::types::CompletedPart::builder()
                            .e_tag(etag)
                            .part_number(part_number)
                            .build(),
                    );
                    pos += len;
                } else {
                    // Too small to copy on its own: read MIN_PART bytes across source boundaries.
                    let want = MIN_PART.min(total - pos);
                    let mut buf =
                        Vec::with_capacity(usize::try_from(want).map_err(StoreError::other)?);
                    let mut p = pos;
                    while (buf.len() as u64) < want {
                        let &(source_start, source_end, source) = source_at(p)?;
                        let from = p - source_start;
                        let take = (source_end - p).min(want - buf.len() as u64);
                        let (_, bytes) = self
                            .get(
                                source,
                                GetOptions {
                                    range: Some(from..from + take),
                                    ..GetOptions::default()
                                },
                            )
                            .await?
                            .bytes()
                            .await?
                            .ok_or_else(|| StoreError::NotFound {
                                key: source.clone(),
                            })?;
                        buf.extend_from_slice(&bytes);
                        p += take;
                    }
                    let len = buf.len() as u64;
                    let part = self
                        .client
                        .upload_part()
                        .bucket(&self.bucket)
                        .key(dest)
                        .upload_id(&upload_id)
                        .part_number(part_number)
                        .body(S3ByteStream::from(Bytes::from(buf)))
                        .content_length(i64::try_from(len).map_err(StoreError::other)?)
                        .send()
                        .await
                        .map_err(|e| classify_error("s3 upload part", &e))?;
                    parts.push(
                        aws_sdk_s3::types::CompletedPart::builder()
                            .e_tag(part.e_tag().unwrap_or("").to_owned())
                            .part_number(part_number)
                            .build(),
                    );
                    pos += len;
                }
                part_number += 1;
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            let _ = self.abort_multipart(dest, &upload_id).await;
            return Err(e);
        }
        let completed = aws_sdk_s3::types::CompletedMultipartUpload::builder()
            .set_parts(Some(parts))
            .build();
        let resp = match self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(dest)
            .upload_id(&upload_id)
            .multipart_upload(completed)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let _ = self.abort_multipart(dest, &upload_id).await;
                return Err(classify_error("s3 complete multipart", &e));
            }
        };
        let etag = resp.e_tag().map(|s| s.trim_matches('"').to_owned());
        Ok(ObjectMeta {
            key: dest.into(),
            size: total,
            version: Version::new(etag.as_deref().unwrap_or("")),
        })
    }

    async fn signed_get_url(&self, key: &str, ttl: Duration) -> Result<Option<String>> {
        let presigning = PresigningConfig::expires_in(ttl)
            .map_err(|e| StoreError::other(anyhow::anyhow!("presigning config: {e}")))?;
        let presigned = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .presigned(presigning)
            .await
            .map_err(|e| StoreError::other(anyhow::anyhow!("presigning: {e}")))?;
        Ok(Some(presigned.uri().to_owned()))
    }
}

/// State for the lazy list stream.
struct ListState {
    client: S3Client,
    bucket: String,
    prefix: String,
    start_after: Option<String>,
    continuation_token: Option<String>,
    started: bool,
    buffer: std::vec::IntoIter<Result<ObjectMeta>>,
}

// ---- multipart upload (Overwrite only) ---------------------------------

impl S3Store {
    /// A conditional PUT whose failure says nothing about its outcome is settled by looking.
    ///
    /// A 5xx (or no response at all) on a conditional PUT is ambiguous: the write may have been
    /// applied with the response lost, or not applied. Hetzner Object Storage answers many
    /// losing `If-Match`/`If-None-Match` PUTs under contention with `500 UnknownError` instead
    /// of 412 (97 of 190 in a test, none of which had written). Callers treat anything but 412
    /// as "unknown" and give up, so for in-memory bodies (manifests, log segments, leases,
    /// snapshots: every CAS object) the object is re-read and compared byte for byte:
    ///
    /// - it holds exactly our bytes: our write landed → `Ok`;
    /// - our condition can no longer hold (another value under `If-Match`, anything under
    ///   `If-None-Match: *`, or the object is gone under `If-Match`) → `PreconditionFailed`,
    ///   which callers already handle (re-read, retry);
    /// - nothing changed (same version, or still absent): the write did not happen → try again,
    ///   a bounded number of times, then return the error.
    ///
    /// A 412 after an ambiguous attempt is checked the same way: the earlier attempt may be the
    /// one that won. File bodies (immutable packs) are not re-read here; their caller checks.
    async fn put_settled(&self, key: &str, body: PutBody, opts: PutOptions) -> Result<ObjectMeta> {
        let ours = match (&body, &opts.mode) {
            (PutBody::Bytes(b), PutMode::Create | PutMode::Update(_)) => b.clone(),
            _ => return self.put_once(key, body, opts).await,
        };
        let mut ambiguous = false;
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let err = match self
                .put_once(key, PutBody::Bytes(ours.clone()), opts.clone())
                .await
            {
                Ok(meta) => return Ok(meta),
                Err(StoreError::PreconditionFailed { .. }) if ambiguous => {
                    return match self.settle(key, &ours, &opts.mode).await? {
                        Settled::Ours(meta) => Ok(meta),
                        Settled::Lost(current) | Settled::Unchanged(current) => {
                            Err(StoreError::PreconditionFailed {
                                key: key.into(),
                                current,
                            })
                        }
                    };
                }
                Err(e) if e.is_retryable() => e,
                Err(e) => return Err(e),
            };
            ambiguous = true;
            match self.settle(key, &ours, &opts.mode).await {
                Ok(Settled::Ours(meta)) => {
                    tracing::warn!(key, error = %err, "conditional put errored but landed");
                    return Ok(meta);
                }
                Ok(Settled::Lost(current)) => {
                    tracing::debug!(key, error = %err, "conditional put errored and lost");
                    return Err(StoreError::PreconditionFailed {
                        key: key.into(),
                        current,
                    });
                }
                Ok(Settled::Unchanged(_)) | Err(_) if attempt < CONDITIONAL_PUT_ATTEMPTS => {
                    tokio::time::sleep(Duration::from_millis(50 * u64::from(attempt))).await;
                }
                Ok(Settled::Unchanged(_)) | Err(_) => return Err(err),
            }
        }
    }

    /// Where a conditional write of `ours` stands, from the object as it is now.
    async fn settle(&self, key: &str, ours: &Bytes, mode: &PutMode) -> Result<Settled> {
        use crate::ObjectStoreExt;
        let current = self.get_bytes(key).await?;
        Ok(match (current, mode) {
            (Some((meta, bytes)), _) if bytes == *ours => Settled::Ours(meta),
            (Some((meta, _)), PutMode::Update(v)) if meta.version == *v => {
                Settled::Unchanged(Some(meta.version))
            }
            (Some((meta, _)), _) => Settled::Lost(Some(meta.version)),
            (None, PutMode::Create) => Settled::Unchanged(None),
            (None, _) => Settled::Lost(None),
        })
    }

    /// One PUT, conditions as headers. See [`Self::put_settled`] for what an error means.
    async fn put_once(&self, key: &str, body: PutBody, opts: PutOptions) -> Result<ObjectMeta> {
        let size_hint = match &body {
            PutBody::Bytes(b) => b.len() as u64,
            PutBody::File(p) => tokio::fs::metadata(p).await.map_or(0, |m| m.len()),
            PutBody::Stream { len, .. } => *len,
        };
        within(
            put_deadline(size_hint),
            "put",
            key,
            Box::pin(async move {
                let (s3_body, len) = body_to_s3(body).await?;

                // Multipart only for Overwrite (CreateMultipartUpload has no
                // conditional header support in the S3 API). Create/Update always
                // use single-shot PUT.
                let use_multipart =
                    len > self.multipart_threshold && matches!(opts.mode, PutMode::Overwrite);

                if use_multipart {
                    return self.multipart_put(key, s3_body, len, &opts).await;
                }

                let mut builder = self
                    .client
                    .put_object()
                    .bucket(&self.bucket)
                    .key(key)
                    .body(s3_body)
                    .content_length(i64::try_from(len).map_err(StoreError::other)?);

                match &opts.mode {
                    PutMode::Overwrite => {}
                    PutMode::Create => {
                        builder = builder.if_none_match("*");
                    }
                    PutMode::Update(v) => {
                        builder = builder.if_match(v.as_str());
                    }
                }

                if let Some(ct) = opts.content_type {
                    builder = builder.content_type(ct);
                }

                let result = if matches!(opts.mode, PutMode::Overwrite) {
                    builder.send().await
                } else {
                    // Never let the SDK retry a conditional PUT: a retry after a lost response sees our
                    // own write as a failed precondition (`If-Match` no longer current, the object now
                    // exists), and the caller would take a landed write for a lost one. Ambiguous
                    // failures surface here and are settled by re-reading (`put_settled`).
                    builder
                        .customize()
                        .config_override(
                            aws_sdk_s3::config::Builder::default()
                                .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled()),
                        )
                        .send()
                        .await
                };
                match result {
                    Ok(resp) => {
                        let etag = resp.e_tag().map(|s| s.trim_matches('"').to_owned());
                        Ok(ObjectMeta {
                            key: key.into(),
                            size: len,
                            version: Version::new(etag.as_deref().unwrap_or("")),
                        })
                    }
                    Err(e) => {
                        let mut err = classify_put_error(key, &e);
                        // Fill `current` via HEAD if we got a PreconditionFailed.
                        if let StoreError::PreconditionFailed { current: c, .. } = &mut err
                            && c.is_none()
                        {
                            *c = self.head(key).await.ok().flatten().map(|m| m.version);
                        }
                        Err(err)
                    }
                }
            }),
        )
        .await
    }

    async fn multipart_put(
        &self,
        key: &str,
        body: S3ByteStream,
        len: u64,
        opts: &PutOptions,
    ) -> Result<ObjectMeta> {
        use tokio::io::AsyncReadExt;

        let mut create = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(key);

        if let Some(ct) = opts.content_type {
            create = create.content_type(ct);
        }

        let upload = create
            .send()
            .await
            .map_err(|e| classify_error("s3 create multipart", &e))?;

        let upload_id = upload
            .upload_id()
            .ok_or_else(|| {
                StoreError::other(anyhow::anyhow!("no upload_id from CreateMultipartUpload"))
            })?
            .to_owned();

        let part_size = self.multipart_part_size;
        let mut part_number = 1i32;
        let mut uploaded_parts: Vec<aws_sdk_s3::types::CompletedPart> = Vec::new();
        let mut remaining = len;

        let mut reader = body.into_async_read();

        while remaining > 0 {
            let this_part = part_size.min(remaining);
            let to_read = usize::try_from(this_part).map_err(StoreError::other)?;
            let mut buf = vec![0u8; to_read];
            let mut read_total = 0;

            while read_total < to_read {
                let n = match reader
                    .read(buf.get_mut(read_total..).ok_or_else(|| {
                        StoreError::other(anyhow::anyhow!("multipart read exceeded buffer"))
                    })?)
                    .await
                {
                    Ok(n) => n,
                    Err(e) => {
                        let _ = self.abort_multipart(key, &upload_id).await;
                        return Err(StoreError::other(anyhow::anyhow!("multipart read: {e}")));
                    }
                };
                if n == 0 {
                    break;
                }
                read_total += n;
            }

            if read_total == 0 {
                break;
            }
            buf.truncate(read_total);
            let actual = read_total as u64;

            let part = match self
                .client
                .upload_part()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(&upload_id)
                .part_number(part_number)
                .body(S3ByteStream::from(Bytes::from(buf)))
                .content_length(i64::try_from(actual).map_err(StoreError::other)?)
                .send()
                .await
            {
                Ok(p) => p,
                Err(e) => {
                    let _ = self.abort_multipart(key, &upload_id).await;
                    return Err(classify_error("s3 upload part", &e));
                }
            };

            let etag = part.e_tag().unwrap_or("").to_owned();
            uploaded_parts.push(
                aws_sdk_s3::types::CompletedPart::builder()
                    .e_tag(etag)
                    .part_number(part_number)
                    .build(),
            );

            remaining -= actual;
            part_number += 1;
        }

        let completed = aws_sdk_s3::types::CompletedMultipartUpload::builder()
            .set_parts(Some(uploaded_parts))
            .build();

        let resp = match self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(completed)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let _ = self.abort_multipart(key, &upload_id).await;
                return Err(classify_error("s3 complete multipart", &e));
            }
        };

        let etag = resp.e_tag().map(|s| s.trim_matches('"').to_owned());
        Ok(ObjectMeta {
            key: key.into(),
            size: len,
            version: Version::new(etag.as_deref().unwrap_or("")),
        })
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        self.client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .send()
            .await
            .map_err(|e| classify_error("abort multipart", &e))?;
        Ok(())
    }
}

/// The SDK client as production builds it (SDK default retries for everything except
/// conditional PUTs, which `put_once` sends with retries off).
fn production_client(cfg: &walgit_config::StoreConfig, creds: Credentials) -> S3Client {
    let region = aws_sdk_s3::config::Region::new(cfg.s3.region.clone());
    let mut s3_config = aws_sdk_s3::Config::builder()
        .region(region)
        .credentials_provider(creds)
        .force_path_style(cfg.s3.force_path_style)
        .timeout_config(
            aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                .build(),
        )
        .behavior_version_latest();
    if !cfg.s3.endpoint.is_empty() {
        s3_config = s3_config.endpoint_url(&cfg.s3.endpoint);
    }
    S3Client::from_conf(s3_config.build())
}

fn static_credentials(
    access_key: &str,
    secret_key: &str,
    session_token: Option<String>,
) -> Credentials {
    Credentials::new(access_key, secret_key, session_token, None, "walgit-static")
}

// ---- rustfs compatibility notes (integration testing) -------------------
//
// 1. Presigned URLs: rustfs honors SigV4 presigned GET URLs with conditional
//    headers (If-None-Match, If-Match, Range) in SignedHeaders.
// 2. If-None-Match: * on PUT: 412 "PreconditionFailed" when object exists.
// 3. If-Match: <etag> on PUT: 412 when ETag mismatch.
// 4. 304 Not Modified: HTTP 304 with ETag header, empty body.
// 5. ListObjectsV2: StartAfter, ContinuationToken, IsTruncated/NextToken OK.
// 6. DeleteObject: idempotent for absent keys (204).
// 7. Multipart: CreateMultipartUpload + UploadPart + CompleteMultipartUpload
//    supported. No conditional headers on Create/Complete (same as real S3).
// 8. ETags: quoted, MD5 for single-PUT, compound for multipart. Quotes
//    stripped consistently in our Version.
// 9. force_path_style: required for rustfs local dev.

#[cfg(test)]
mod tests {
    use super::*;

    use aws_sdk_s3::error::SdkError;
    use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error;
    use aws_sdk_s3::operation::put_object::PutObjectError;

    /// A fake S3 that answers every request with one status and error code.
    /// Bound on an ephemeral port; the accept loop dies with the test runtime.
    async fn fake_s3(status: u16, code: &'static str) -> S3Client {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = [0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let body = format!(
                        "<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>fake</Message></Error>"
                    );
                    let resp = format!(
                        "HTTP/1.1 {status} Fake\r\nContent-Type: application/xml\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        client_for(&format!("http://127.0.0.1:{port}"))
    }

    /// SDK retries are disabled so each test observes exactly the error the
    /// service produced; walgit's own retry layer is what these tests cover.
    fn client_for(endpoint: &str) -> S3Client {
        let conf = aws_sdk_s3::config::Config::builder()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .credentials_provider(static_credentials("test", "test", None))
            .endpoint_url(endpoint)
            .force_path_style(true)
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .behavior_version_latest()
            .build();
        S3Client::from_conf(conf)
    }

    async fn put_error(client: &S3Client) -> SdkError<PutObjectError> {
        client
            .put_object()
            .bucket("b")
            .key("k")
            .body(S3ByteStream::from_static(b"x"))
            .send()
            .await
            .expect_err("the fake service fails every request")
    }

    async fn list_error(client: &S3Client) -> SdkError<ListObjectsV2Error> {
        client
            .list_objects_v2()
            .bucket("b")
            .send()
            .await
            .expect_err("the fake service fails every request")
    }

    #[tokio::test]
    async fn throttling_is_retryable() {
        let client = fake_s3(503, "SlowDown").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn server_fault_is_retryable() {
        let client = fake_s3(500, "InternalError").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn a_transient_status_without_a_known_code_is_retryable() {
        let client = fake_s3(504, "SomethingUnrecognised").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn an_unreachable_endpoint_is_retryable() {
        // Nothing listens on port 1: a dispatch failure, no response at all.
        let client = client_for("http://127.0.0.1:1");
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn denied_is_permanent() {
        let client = fake_s3(403, "AccessDenied").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Other(_)
        ));
    }

    #[tokio::test]
    async fn a_failed_precondition_stays_a_failed_precondition() {
        let client = fake_s3(412, "PreconditionFailed").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::PreconditionFailed { .. }
        ));
    }

    #[tokio::test]
    async fn a_throttled_list_is_retryable() {
        let client = fake_s3(503, "SlowDown").await;
        assert!(matches!(
            classify_list_error(&list_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn a_denied_list_is_permanent() {
        let client = fake_s3(403, "AccessDenied").await;
        assert!(matches!(
            classify_list_error(&list_error(&client).await),
            StoreError::Other(_)
        ));
    }

    /// A request the scripted fake received.
    #[derive(Debug, Clone)]
    struct Seen {
        method: String,
        headers: Vec<(String, String)>,
    }

    impl Seen {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        }
    }

    /// One scripted answer: status, extra headers, body.
    type Reply = (u16, Vec<(&'static str, String)>, Vec<u8>);

    fn s3_error(status: u16, code: &str) -> Reply {
        let body = format!(
            "<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>fake</Message></Error>"
        );
        (
            status,
            vec![("Content-Type", "application/xml".into())],
            body.into_bytes(),
        )
    }

    fn ok_put(etag: &str) -> Reply {
        (200, vec![("ETag", format!("\"{etag}\""))], Vec::new())
    }

    fn ok_get(etag: &str, body: &[u8]) -> Reply {
        (200, vec![("ETag", format!("\"{etag}\""))], body.to_vec())
    }

    /// A fake S3 answering requests in order from `script`, recording each one.
    async fn scripted_s3(
        script: Vec<Reply>,
    ) -> (S3Store, std::sync::Arc<std::sync::Mutex<Vec<Seen>>>) {
        scripted_s3_with(script, false).await
    }

    /// [`scripted_s3`] with the production client (SDK default retries) when `production`.
    async fn scripted_s3_with(
        script: Vec<Reply>,
        production: bool,
    ) -> (S3Store, std::sync::Arc<std::sync::Mutex<Vec<Seen>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let script = std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from(
            script,
        )));
        let log = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let (log, script) = (log.clone(), script.clone());
                tokio::spawn(async move {
                    // Read the head (and whatever body arrived with it).
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 8192];
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let head = String::from_utf8_lossy(&buf).into_owned();
                    let mut lines = head.split("\r\n");
                    let method = lines
                        .next()
                        .unwrap_or("")
                        .split(' ')
                        .next()
                        .unwrap_or("")
                        .to_owned();
                    let headers = lines
                        .take_while(|l| !l.is_empty())
                        .filter_map(|l| l.split_once(':'))
                        .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
                        .collect();
                    log.lock().unwrap().push(Seen { method, headers });
                    let (status, extra, body) = script
                        .lock()
                        .unwrap()
                        .pop_front()
                        .unwrap_or_else(|| s3_error(599, "ScriptExhausted"));
                    let mut resp = format!(
                        "HTTP/1.1 {status} Fake\r\nContent-Length: {}\r\nConnection: close\r\n",
                        body.len()
                    );
                    for (k, v) in extra {
                        let _ = std::fmt::Write::write_fmt(&mut resp, format_args!("{k}: {v}\r\n"));
                    }
                    resp.push_str("\r\n");
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        let client = if production {
            let mut cfg = walgit_config::StoreConfig::default();
            cfg.s3.endpoint = format!("http://127.0.0.1:{port}");
            cfg.s3.region = "us-east-1".into();
            cfg.s3.force_path_style = true;
            production_client(&cfg, static_credentials("test", "test", None))
        } else {
            client_for(&format!("http://127.0.0.1:{port}"))
        };
        let store = S3Store {
            client,
            bucket: "b".into(),
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
            multipart_threshold: u64::MAX,
            multipart_part_size: 8 * 1024 * 1024,
        };
        (store, seen)
    }

    fn methods(seen: &std::sync::Mutex<Vec<Seen>>) -> Vec<String> {
        seen.lock()
            .unwrap()
            .iter()
            .map(|s| s.method.clone())
            .collect()
    }

    /// The production client must not retry a conditional PUT behind our back: a lost
    /// response followed by an SDK retry turns our own landed write into a 412, and the
    /// manifest CAS would then delete a log segment the manifest references.
    #[tokio::test]
    async fn production_client_does_not_retry_conditional_puts() {
        for mode in [PutMode::Update(Version::new("v1")), PutMode::Create] {
            let (store, seen) = scripted_s3_with(
                vec![s3_error(500, "UnknownError"), ok_get("v2", b"ours")],
                true,
            )
            .await;
            let meta = store
                .put(
                    "k",
                    PutBody::Bytes(Bytes::from_static(b"ours")),
                    mode.clone().into(),
                )
                .await
                .unwrap();
            assert_eq!(meta.version, Version::new("v2"));
            assert_eq!(methods(&seen), ["PUT", "GET"], "{mode:?}");
        }
    }

    /// Unconditional PUTs keep the SDK's retries (they are idempotent).
    #[tokio::test]
    async fn production_client_retries_unconditional_puts() {
        let (store, seen) =
            scripted_s3_with(vec![s3_error(500, "InternalError"), ok_put("v1")], true).await;
        store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"x")),
                PutMode::Overwrite.into(),
            )
            .await
            .unwrap();
        assert_eq!(methods(&seen), ["PUT", "PUT"]);
    }

    /// An endpoint that accepts requests and never answers: every call ends with a retryable
    /// error at its deadline instead of hanging (a push waited over 200 s on one). A conditional
    /// PUT that times out is ambiguous and goes through the re-read, which times out too.
    #[tokio::test(start_paused = true)]
    async fn requests_to_a_silent_endpoint_time_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock); // read nothing, answer nothing
            }
        });
        let mut cfg = walgit_config::StoreConfig::default();
        cfg.s3.endpoint = format!("http://127.0.0.1:{port}");
        cfg.s3.region = "us-east-1".into();
        cfg.s3.force_path_style = true;
        let store = S3Store {
            client: production_client(&cfg, static_credentials("test", "test", None)),
            bucket: "b".into(),
            http: reqwest::Client::builder()
                .no_proxy()
                .connect_timeout(CONNECT_TIMEOUT)
                .read_timeout(READ_IDLE_TIMEOUT)
                .build()
                .unwrap(),
            multipart_threshold: u64::MAX,
            multipart_part_size: 8 * 1024 * 1024,
        };
        let put = store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"x")),
                PutMode::Update(Version::new("v1")).into(),
            )
            .await;
        assert!(matches!(&put, Err(e) if e.is_retryable()), "{put:?}");
        let head = store.head("k").await;
        assert!(matches!(&head, Err(e) if e.is_retryable()), "{head:?}");
        let get = store.get("k", GetOptions::default()).await;
        assert!(
            matches!(&get, Err(e) if e.is_retryable()),
            "{:?}",
            get.err()
        );
    }

    /// Hetzner Object Storage returns `ETag`s quoted, but honours `If-Match` on PUT only with the
    /// bare value: the quoted form always fails with 412, even when it is current. Versions are
    /// stored unquoted and must go out unquoted. Don't "fix" this by quoting.
    #[tokio::test]
    async fn conditional_headers_carry_unquoted_etags() {
        let (store, seen) = scripted_s3(vec![ok_put("v2"), ok_put("v1")]).await;
        let meta = store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"x")),
                PutMode::Update(Version::new("v1")).into(),
            )
            .await
            .unwrap();
        assert_eq!(
            meta.version,
            Version::new("v2"),
            "returned ETag is unquoted"
        );
        store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"x")),
                PutMode::Create.into(),
            )
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0].header("if-match"), Some("v1"));
        assert_eq!(seen[1].header("if-none-match"), Some("*"));
    }

    #[tokio::test]
    async fn a_500_on_update_that_landed_is_success() {
        let (store, seen) =
            scripted_s3(vec![s3_error(500, "UnknownError"), ok_get("v2", b"ours")]).await;
        let meta = store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"ours")),
                PutMode::Update(Version::new("v1")).into(),
            )
            .await
            .unwrap();
        assert_eq!(meta.version, Version::new("v2"));
        assert_eq!(methods(&seen), ["PUT", "GET"]);
    }

    /// The Hetzner contention case: a loser gets 500, someone else's value is there.
    #[tokio::test]
    async fn a_500_on_update_that_lost_is_a_failed_precondition() {
        let (store, seen) =
            scripted_s3(vec![s3_error(500, "UnknownError"), ok_get("v9", b"theirs")]).await;
        let err = store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"ours")),
                PutMode::Update(Version::new("v1")).into(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, StoreError::PreconditionFailed { current: Some(v), .. } if *v == Version::new("v9")),
            "{err:?}"
        );
        assert_eq!(methods(&seen), ["PUT", "GET"]);
    }

    #[tokio::test]
    async fn a_500_on_update_that_changed_nothing_is_retried() {
        let (store, seen) = scripted_s3(vec![
            s3_error(500, "UnknownError"),
            ok_get("v1", b"old"),
            ok_put("v2"),
        ])
        .await;
        store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"ours")),
                PutMode::Update(Version::new("v1")).into(),
            )
            .await
            .unwrap();
        assert_eq!(methods(&seen), ["PUT", "GET", "PUT"]);
    }

    /// The retry gets 412 because the first attempt landed after all.
    #[tokio::test]
    async fn a_412_after_an_ambiguous_attempt_is_checked() {
        let (store, _) = scripted_s3(vec![
            s3_error(500, "UnknownError"),
            ok_get("v1", b"old"),
            s3_error(412, "PreconditionFailed"),
            ok_get("v2", b""), // the HEAD that fills in `current`
            ok_get("v2", b"ours"),
        ])
        .await;
        let meta = store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"ours")),
                PutMode::Update(Version::new("v1")).into(),
            )
            .await
            .unwrap();
        assert_eq!(meta.version, Version::new("v2"));
    }

    #[tokio::test]
    async fn a_500_on_create_is_settled_by_looking() {
        // Someone else created it: lost.
        let (store, _) =
            scripted_s3(vec![s3_error(500, "UnknownError"), ok_get("t", b"theirs")]).await;
        let err = store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"ours")),
                PutMode::Create.into(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::PreconditionFailed { .. }),
            "{err:?}"
        );
        // Still absent: nothing happened, try again.
        let (store, seen) = scripted_s3(vec![
            s3_error(500, "UnknownError"),
            s3_error(404, "NoSuchKey"),
            ok_put("o"),
        ])
        .await;
        store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"ours")),
                PutMode::Create.into(),
            )
            .await
            .unwrap();
        assert_eq!(methods(&seen), ["PUT", "GET", "PUT"]);
    }

    #[tokio::test]
    async fn persistent_500s_with_nothing_changed_give_up() {
        let mut script = Vec::new();
        for _ in 0..CONDITIONAL_PUT_ATTEMPTS {
            script.push(s3_error(500, "UnknownError"));
            script.push(ok_get("v1", b"old"));
        }
        let (store, seen) = scripted_s3(script).await;
        let err = store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"ours")),
                PutMode::Update(Version::new("v1")).into(),
            )
            .await
            .unwrap_err();
        assert!(err.is_retryable(), "{err:?}");
        assert_eq!(
            methods(&seen).iter().filter(|m| *m == "PUT").count(),
            CONDITIONAL_PUT_ATTEMPTS as usize
        );
    }

    /// Unconditional writes are not re-read: a 500 is just an error.
    #[tokio::test]
    async fn unconditional_puts_are_not_settled() {
        let (store, seen) = scripted_s3(vec![s3_error(500, "UnknownError")]).await;
        let err = store
            .put(
                "k",
                PutBody::Bytes(Bytes::from_static(b"x")),
                PutMode::Overwrite.into(),
            )
            .await
            .unwrap_err();
        assert!(err.is_retryable());
        assert_eq!(methods(&seen), ["PUT"]);
    }

    #[test]
    fn transient_codes_are_recognised() {
        for code in [
            "SlowDown",
            "InternalError",
            "ServiceUnavailable",
            "RequestTimeout",
            "RequestLimitExceeded",
            "ThrottlingException",
            "TooManyRequests",
        ] {
            assert!(is_transient_code(code), "{code} should be transient");
        }
    }

    #[test]
    fn permanent_codes_are_not_transient() {
        for code in [
            "AccessDenied",
            "NoSuchBucket",
            "NoSuchKey",
            "PreconditionFailed",
            "InvalidAccessKeyId",
            "EntityTooLarge",
        ] {
            assert!(!is_transient_code(code), "{code} should be permanent");
        }
    }

    #[test]
    fn transient_statuses_are_recognised() {
        for status in [429, 500, 502, 503, 504] {
            assert!(is_transient_status(status), "{status} should be transient");
        }
        for status in [400, 403, 404, 409, 412] {
            assert!(!is_transient_status(status), "{status} should be permanent");
        }
    }

    #[test]
    fn static_credentials_include_session_token_when_present() {
        let creds = static_credentials("access", "secret", Some("session".into()));

        assert_eq!(creds.access_key_id(), "access");
        assert_eq!(creds.secret_access_key(), "secret");
        assert_eq!(creds.session_token(), Some("session"));
    }

    #[test]
    fn static_credentials_work_without_session_token() {
        let creds = static_credentials("access", "secret", None);

        assert_eq!(creds.access_key_id(), "access");
        assert_eq!(creds.secret_access_key(), "secret");
        assert_eq!(creds.session_token(), None);
    }
}
