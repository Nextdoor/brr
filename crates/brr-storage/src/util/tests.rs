use super::*;

// ── parse_s3_url ────────────────────────────────────────────────

#[test]
#[cfg_attr(
    miri,
    ignore = "builds an AmazonS3 client: ~10 min to interpret, and safe code"
)]
fn parse_s3_url_extracts_path_from_valid_url() {
    let url = Url::parse("s3://my-bucket/some/prefix/file.parquet").unwrap();
    let (_store, path) = parse_s3_url(&url).unwrap();
    assert_eq!(path.as_ref(), "some/prefix/file.parquet");
}

#[test]
#[cfg_attr(
    miri,
    ignore = "builds an AmazonS3 client: ~10 min to interpret, and safe code"
)]
fn parse_s3_url_root_path() {
    let url = Url::parse("s3://my-bucket/").unwrap();
    let (_store, path) = parse_s3_url(&url).unwrap();
    assert_eq!(path.as_ref(), "");
}

#[test]
#[cfg_attr(
    miri,
    ignore = "builds an AmazonS3 client: ~10 min to interpret, and safe code"
)]
fn parse_s3_url_no_trailing_slash() {
    let url = Url::parse("s3://my-bucket").unwrap();
    let (_store, path) = parse_s3_url(&url).unwrap();
    // No path component beyond the bucket → empty object path.
    assert_eq!(path.as_ref(), "");
}

#[test]
fn parse_s3_url_rejects_non_s3_scheme() {
    // `AmazonS3Builder` rejects URLs that aren't s3:// or https://.
    let url = Url::parse("file:///tmp/local").unwrap();
    let err = parse_s3_url(&url).expect_err("should reject file:// URL");
    let msg = err.to_string();
    assert!(
        msg.to_lowercase().contains("url")
            || msg.to_lowercase().contains("scheme")
            || msg.to_lowercase().contains("generic"),
        "unexpected error message: {msg}",
    );
}

// ── build_shared_s3_client ──────────────────────────────────────

fn test_opts() -> S3ClientOptions {
    S3ClientOptions {
        max_retries: 3,
        retry_timeout: Duration::from_secs(30),
        ..S3ClientOptions::default()
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "builds an AmazonS3 client: ~10 min to interpret, and safe code"
)]
fn build_shared_s3_client_with_valid_url() {
    let store = build_shared_s3_client("s3://my-bucket/manifests/", &test_opts());
    assert!(store.is_ok());
}

#[test]
fn build_shared_s3_client_rejects_garbage_string() {
    let err = build_shared_s3_client("not-a-url", &test_opts())
        .expect_err("should reject non-URL string");
    let msg = err.to_string();
    assert!(
        msg.to_lowercase().contains("url") || msg.to_lowercase().contains("parse"),
        "unexpected error message: {msg}",
    );
}

#[test]
fn build_shared_s3_client_rejects_empty_string() {
    let err = build_shared_s3_client("", &test_opts()).expect_err("should reject empty string");
    let msg = err.to_string();
    assert!(
        msg.to_lowercase().contains("url")
            || msg.to_lowercase().contains("parse")
            || msg.to_lowercase().contains("empty"),
        "unexpected error message: {msg}",
    );
}

#[test]
fn build_shared_s3_client_rejects_non_s3_scheme() {
    let err = build_shared_s3_client("file:///tmp/data", &test_opts())
        .expect_err("should reject file:// URL");
    let msg = err.to_string();
    assert!(
        msg.to_lowercase().contains("url")
            || msg.to_lowercase().contains("scheme")
            || msg.to_lowercase().contains("generic"),
        "unexpected error message: {msg}",
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "builds an AmazonS3 client: ~10 min to interpret, and safe code"
)]
fn build_shared_s3_client_zero_retries() {
    // Zero retries is a valid configuration — should not panic.
    let opts = S3ClientOptions {
        max_retries: 0,
        retry_timeout: Duration::from_secs(0),
        ..S3ClientOptions::default()
    };
    let store = build_shared_s3_client("s3://bucket/path", &opts);
    assert!(store.is_ok());
}

// ── apply_s3_options ────────────────────────────────────────────

#[test]
fn apply_s3_options_reaches_the_builder() {
    use object_store::aws::AmazonS3ConfigKey;
    use object_store::ClientConfigKey;

    let base = S3ClientOptions {
        max_retries: 7,
        retry_timeout: Duration::from_secs(41),
        pool_idle_timeout: Duration::from_secs(42),
        request_timeout: Duration::from_secs(43),
        virtual_hosted_style: true,
    };
    for (allow_http, custom_endpoint, virtual_hosted_style, expected_style) in [
        (false, false, true, "true"),
        (true, false, false, "false"),
        (false, true, true, "false"),
    ] {
        let opts = S3ClientOptions {
            virtual_hosted_style,
            ..base.clone()
        };
        let env = S3Environment {
            allow_http,
            custom_endpoint,
        };
        let builder = apply_s3_options(AmazonS3Builder::new(), &opts, env);
        let client = |key| builder.get_config_value(&AmazonS3ConfigKey::Client(key));

        assert_eq!(
            client(ClientConfigKey::PoolIdleTimeout).as_deref(),
            Some("42s")
        );
        assert_eq!(client(ClientConfigKey::Timeout).as_deref(), Some("43s"));
        assert_eq!(
            client(ClientConfigKey::AllowHttp),
            Some(allow_http.to_string())
        );
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::VirtualHostedStyleRequest)
                .as_deref(),
            Some(expected_style)
        );
        // The retry settings have no getter.
        let debug = format!("{builder:?}");
        assert!(debug.contains("max_retries: 7,"), "{debug}");
        assert!(debug.contains("retry_timeout: 41s"), "{debug}");
    }
}

// ── effective_virtual_hosted_style ──────────────────────────────

#[test]
fn virtual_hosted_style_honored_without_custom_endpoint() {
    // Real AWS path (no endpoint override): configured value passes through.
    assert!(effective_virtual_hosted_style(true, false));
    assert!(!effective_virtual_hosted_style(false, false));
}

#[test]
fn virtual_hosted_style_forced_off_with_custom_endpoint() {
    // MinIO/LocalStack path: forced off regardless of configured value.
    assert!(!effective_virtual_hosted_style(true, true));
    assert!(!effective_virtual_hosted_style(false, true));
}

// ── format_error_chain ──────────────────────────────────────────

#[test]
fn format_error_chain_does_not_duplicate_thiserror_source() {
    // `object_store::Error::Generic`'s Display already interpolates `{source}`
    // at the end of its `#[error("Generic {store} error: {source}")]` template,
    // so naively appending the first-level source would render the inner
    // message twice. Lock down that we emit it exactly once.
    let inner = std::io::Error::new(std::io::ErrorKind::TimedOut, "request timed out");
    let err = object_store::Error::Generic {
        store: "s3",
        source: Box::new(inner),
    };

    assert_eq!(
        format_error_chain(&err),
        "Generic s3 error: request timed out",
    );
}

#[test]
fn format_error_chain_surfaces_deeper_causes_below_an_embedded_source() {
    // When a thiserror parent embeds its immediate source via `{source}`,
    // deeper links in the chain are still hidden by the parent's Display.
    // The chain walk must append those without redundantly re-emitting the
    // level that's already embedded.
    #[derive(Debug)]
    struct Wrap {
        msg: String,
        source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
    }
    impl std::fmt::Display for Wrap {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.msg)
        }
    }
    impl std::error::Error for Wrap {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.source
                .as_deref()
                .map(|s| s as &(dyn std::error::Error + 'static))
        }
    }

    let leaf = Wrap {
        msg: "connection refused".into(),
        source: None,
    };
    let mid = Wrap {
        msg: "connection failed".into(),
        source: Some(Box::new(leaf)),
    };
    // Top mimics a thiserror enum that already interpolates `mid`'s Display
    // at the tail of its own Display ("Generic …: {source}").
    let top = Wrap {
        msg: format!("Generic s3 error: {mid}"),
        source: Some(Box::new(mid)),
    };

    assert_eq!(
        format_error_chain(&top),
        "Generic s3 error: connection failed: connection refused",
    );
}

#[test]
fn format_error_chain_walks_multiple_levels() {
    // Build a 3-level chain: top -> mid -> leaf. Display on `top` renders
    // only "top: mid"; the chain walker must also append the leaf.
    #[derive(Debug)]
    struct Wrap {
        msg: &'static str,
        source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
    }
    impl std::fmt::Display for Wrap {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.msg)
        }
    }
    impl std::error::Error for Wrap {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.source
                .as_deref()
                .map(|s| s as &(dyn std::error::Error + 'static))
        }
    }

    let leaf = Wrap {
        msg: "leaf",
        source: None,
    };
    let mid = Wrap {
        msg: "mid",
        source: Some(Box::new(leaf)),
    };
    let top = Wrap {
        msg: "top",
        source: Some(Box::new(mid)),
    };

    assert_eq!(format_error_chain(&top), "top: mid: leaf");
}

#[tokio::test]
async fn blocking_result_names_the_task_that_panicked() {
    let ok = tokio::task::spawn_blocking(|| 7).await;
    assert_eq!(blocking_result("fetch", ok).unwrap(), 7);

    let panicked = tokio::task::spawn_blocking(|| panic!("boom")).await;
    let error = blocking_result::<()>("fetch", panicked)
        .unwrap_err()
        .to_string();
    assert!(error.starts_with("blocking fetch task failed: "), "{error}");
    assert!(error.contains("boom"), "{error}");
}

#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "spawns a process")]
fn a_listing_that_cannot_be_read_to_the_end_is_an_error() {
    let broken = crate::tests::broken_dir::BrokenDir::new();
    let listed = list_dir(broken.path());
    assert!(listed.is_err(), "{listed:?}");
}

#[test]
fn an_error_after_some_entries_fails_the_whole_listing() {
    let broken_off = [Ok(1), Ok(2), Err(std::io::Error::other("broken off"))];
    let err = all_or_error(broken_off.into_iter()).unwrap_err();
    assert_eq!(err.to_string(), "broken off");

    assert_eq!(all_or_error([Ok(1), Ok(2)].into_iter()).unwrap(), [1, 2]);
}

#[test]
fn true_flags_are_true_1_or_yes_in_any_case() {
    for value in ["true", "TRUE", " True\n", "1", "yes", "Yes"] {
        assert!(is_true_flag(value), "{value:?}");
    }
    for value in ["", "false", "0", "no", "truee", "11", "on"] {
        assert!(!is_true_flag(value), "{value:?}");
    }
}

#[test]
fn s3_environment_reads_the_variables_object_store_honours() {
    let env = |vars: &[(&str, &str)]| {
        let env = S3Environment::from_vars(|name| {
            let (_, value) = vars.iter().find(|(set, _)| *set == name)?;
            Some(value.into())
        });
        (env.allow_http, env.custom_endpoint)
    };
    assert_eq!(env(&[]), (false, false));
    assert_eq!(env(&[("AWS_ALLOW_HTTP", "true")]), (true, false));
    assert_eq!(env(&[("AWS_ALLOW_HTTP", "false")]), (false, false));
    for name in ["AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"] {
        assert_eq!(env(&[(name, "http://minio")]), (false, true), "{name}");
    }
}
