use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ClientOptions, ObjectStore, RetryConfig};
use url::Url;

/// Tunables applied to every S3 `ObjectStore` brr constructs.
///
/// `pool_idle_timeout` must be shorter than S3's server-side keep-alive
/// idle close (~20s); otherwise the HTTP pool happily reuses connections
/// the server has already torn down, surfacing as response-body errors
/// during fanout downloads.
///
/// `virtual_hosted_style` defaults to `true` (AWS has discouraged
/// path-style since 2020), but is automatically downgraded to `false`
/// when a custom endpoint is in use (`AWS_ENDPOINT`,
/// `AWS_ENDPOINT_URL`, or `AWS_ENDPOINT_URL_S3` set) — MinIO,
/// LocalStack, and similar backends only serve path-style.
#[derive(Clone, Debug)]
pub(crate) struct S3ClientOptions {
    pub max_retries: usize,
    pub retry_timeout: Duration,
    pub pool_idle_timeout: Duration,
    pub request_timeout: Duration,
    pub virtual_hosted_style: bool,
}

impl Default for S3ClientOptions {
    fn default() -> Self {
        Self {
            max_retries: 3,
            retry_timeout: Duration::from_secs(180),
            pool_idle_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(60),
            virtual_hosted_style: true,
        }
    }
}

/// Effective virtual-hosted-style decision, after accounting for whether a
/// custom S3 endpoint is in use.
///
/// MinIO, LocalStack, and most non-AWS S3 implementations only serve
/// path-style requests because they don't terminate TLS for arbitrary
/// `<bucket>.<host>` subdomains. Whenever a custom endpoint is in use the
/// runtime is implicitly opting into one of those backends, so force
/// path-style regardless of the configured value. Real AWS S3 (no
/// endpoint override) honors `configured`.
///
/// Pure helper so it can be exercised without mutating the process env.
fn effective_virtual_hosted_style(configured: bool, has_custom_endpoint: bool) -> bool {
    if has_custom_endpoint {
        false
    } else {
        configured
    }
}

/// The process environment variables that [`apply_s3_options`] depends on.
#[derive(Clone, Copy)]
struct S3Environment {
    allow_http: bool,
    custom_endpoint: bool,
}

impl S3Environment {
    fn from_process() -> Self {
        Self::from_vars(|name| std::env::var_os(name))
    }

    fn from_vars(var: impl Fn(&str) -> Option<std::ffi::OsString>) -> Self {
        Self {
            allow_http: var("AWS_ALLOW_HTTP")
                .is_some_and(|value| value.to_str().is_some_and(is_true_flag)),
            // `object_store` 0.13's `AmazonS3Builder::from_env()` recognises all
            // three of these as the endpoint override — `AWS_ENDPOINT` and
            // `AWS_ENDPOINT_URL` both map to the `Endpoint` key, and
            // `AWS_ENDPOINT_URL_S3` is the S3-scoped override that takes
            // precedence over both. Detecting any one of them is enough to
            // conclude that path-style is the safe choice.
            custom_endpoint: ["AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"]
                .iter()
                .any(|name| var(name).is_some()),
        }
    }
}

fn apply_s3_options(
    builder: AmazonS3Builder,
    opts: &S3ClientOptions,
    env: S3Environment,
) -> AmazonS3Builder {
    // `AmazonS3Builder::with_client_options` replaces the entire
    // `ClientOptions` struct, which would erase anything `from_env()`
    // routed into client config keys — notably `AWS_ALLOW_HTTP=true`,
    // required when pointing at MinIO/LocalStack over plain HTTP.
    // Mirror the env-driven client keys we care about so the
    // replacement still respects them.
    let mut client_opts = ClientOptions::new()
        .with_pool_idle_timeout(opts.pool_idle_timeout)
        .with_timeout(opts.request_timeout);
    if env.allow_http {
        client_opts = client_opts.with_allow_http(true);
    }
    let retry = RetryConfig {
        max_retries: opts.max_retries,
        retry_timeout: opts.retry_timeout,
        ..Default::default()
    };
    let virtual_hosted =
        effective_virtual_hosted_style(opts.virtual_hosted_style, env.custom_endpoint);
    builder
        .with_virtual_hosted_style_request(virtual_hosted)
        .with_client_options(client_opts)
        .with_retry(retry)
}

fn is_true_flag(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "true" | "1" | "yes"
    )
}

/// Build an S3 `ObjectStore` from a URL, reading credentials from environment variables.
///
/// `object_store::parse_url` uses `AmazonS3Builder::new()` which does NOT read
/// env vars, causing the S3 client to fall through to EC2 instance metadata
/// (which doesn't exist in kind clusters or other non-AWS environments).
///
/// This function uses `AmazonS3Builder::from_env()` instead, which picks up
/// `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT`, `AWS_REGION`,
/// `AWS_ALLOW_HTTP`, etc. automatically. Client options are taken from
/// [`S3ClientOptions::default`]; production paths construct a single shared
/// client via [`build_shared_s3_client`] instead.
pub(crate) fn parse_s3_url(url: &Url) -> Result<(Arc<dyn ObjectStore>, Path), object_store::Error> {
    let opts = S3ClientOptions::default();
    let builder = AmazonS3Builder::from_env().with_url(url.to_string());
    let store = apply_s3_options(builder, &opts, S3Environment::from_process()).build()?;

    // Extract the object path (everything after the bucket in the URL)
    let path = Path::parse(url.path())?;

    Ok((Arc::new(store), path))
}

/// Build a shared S3 client from a manifest path URL.
///
/// The returned client uses `AmazonS3Builder::from_env()` for credential
/// resolution and applies `opts` for retry, connection-pool, and addressing
/// behavior.
///
/// The client is intended to be shared across all downloads so that a single
/// connection pool and credential resolution is reused rather than creating
/// per-file clients.
pub(crate) fn build_shared_s3_client(
    manifest_url: &str,
    opts: &S3ClientOptions,
) -> Result<Arc<dyn ObjectStore>, object_store::Error> {
    let url: Url = manifest_url
        .parse()
        .map_err(|e| object_store::Error::Generic {
            store: "s3",
            source: Box::new(e),
        })?;

    let builder = AmazonS3Builder::from_env().with_url(url.to_string());
    let store = apply_s3_options(builder, opts, S3Environment::from_process()).build()?;

    Ok(Arc::new(store))
}

/// Format an error together with its full `source()` chain.
///
/// `Display` on `object_store::Error` (and many wrapped types) renders only
/// the top-level variant and its immediate cause, so a `Generic { source:
/// reqwest::Error }` wrapping a deeper `hyper::Error -> io::Error` chain
/// drops everything below `reqwest`. Walking `Error::source()` surfaces the
/// root cause, which is usually what makes S3 failures actionable.
///
/// Skips appending a source fragment when the accumulator already ends with
/// it — most `thiserror` enums (including every variant of
/// `object_store::Error`) interpolate `{source}` at the end of their
/// `#[error("...: {source}")]` template, so re-appending would duplicate the
/// text.
pub(crate) fn format_error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut out = error.to_string();
    let mut current = error.source();
    while let Some(source) = current {
        let fragment = source.to_string();
        if !out.ends_with(&fragment) {
            let _ = write!(&mut out, ": {fragment}");
        }
        current = source.source();
    }
    out
}

/// Flatten a `spawn_blocking` result, turning a panicked or cancelled task into
/// an `io::Error` that names the task.
pub(crate) fn blocking_result<T>(
    task: &str,
    joined: Result<T, tokio::task::JoinError>,
) -> std::io::Result<T> {
    joined.map_err(|e| std::io::Error::other(format!("blocking {task} task failed: {e}")))
}

/// The complete listing of `dir`.
///
/// `ReadDir` ends after a read error, so skipping the error would pass off the
/// entries before it as the whole directory. Any error fails the listing.
pub(crate) fn list_dir(dir: &std::path::Path) -> std::io::Result<Vec<std::fs::DirEntry>> {
    all_or_error(std::fs::read_dir(dir)?)
}

/// Every item, or the first error in place of the items around it.
fn all_or_error<T>(items: impl Iterator<Item = std::io::Result<T>>) -> std::io::Result<Vec<T>> {
    items.collect()
}

#[cfg(test)]
mod tests;
