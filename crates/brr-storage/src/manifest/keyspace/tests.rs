use super::*;

fn make_valid_checksum() -> &'static str {
    "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
}

#[test]
fn test_parse_valid_keyspace_manifest() {
    // The legacy `"delta": []` key is tolerated as long as it is empty —
    // producers emitted it before delta support was removed.
    let json = r#"{
        "keyspace": "users",
        "version": "2024-01-15T10:00:00Z",
        "num_slot_groups": 2,
        "slot_groups": [
            {
                "start_slot": 0,
                "end_slot": 8191,
                "base": [
                    {
                        "path": "s3://bucket/users/00000_08191/base.sst",
                        "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
                        "size_bytes": 1048576
                    }
                ],
                "delta": []
            },
            {
                "start_slot": 8192,
                "end_slot": 16383,
                "base": [
                    {
                        "path": "s3://bucket/users/08192_16383/base.sst",
                        "checksum": "sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef",
                        "size_bytes": 524288
                    }
                ]
            }
        ]
    }"#;

    let manifest = KeyspaceManifest::from_json(json).unwrap();
    assert_eq!(manifest.keyspace, "users");
    assert_eq!(manifest.version, "2024-01-15T10:00:00Z");
    assert_eq!(manifest.num_slot_groups, 2);
    assert_eq!(manifest.slot_groups.len(), 2);
    assert_eq!(manifest.slot_groups[0].slot_range(), (0, 8191));
    assert_eq!(manifest.slot_groups[1].slot_range(), (8192, 16383));
}

/// A manifest that still carries delta files must fail loudly. Silently
/// ignoring the field would publish the base files without the delta
/// content the producer intended.
#[test]
fn test_parse_rejects_non_empty_delta() {
    let json = r#"{
        "keyspace": "users",
        "version": "v1",
        "num_slot_groups": 1,
        "slot_groups": [
            {
                "start_slot": 0,
                "end_slot": 16383,
                "base": [],
                "delta": [
                    {
                        "path": "s3://bucket/users/00000_16383/delta.sst",
                        "checksum": "sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef",
                        "size_bytes": 524288
                    }
                ]
            }
        ]
    }"#;

    let err = KeyspaceManifest::from_json(json).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("delta updates are no longer supported"),
        "unexpected error: {msg}"
    );
}

#[test]
fn test_manifest_file_iteration_preserves_slot_group_order() {
    let manifest = KeyspaceManifest {
        keyspace: "users".to_string(),
        version: "v1".to_string(),
        remove: false,
        num_slot_groups: 2,
        slot_groups: vec![
            SlotGroupSpec {
                start_slot: 0,
                end_slot: 8191,
                base: vec![FileInfo::new(
                    "file:///tmp/00000_08191/base.sst",
                    make_valid_checksum(),
                    100,
                )
                .unwrap()],
            },
            SlotGroupSpec {
                start_slot: 8192,
                end_slot: 16383,
                base: vec![FileInfo::new(
                    "file:///tmp/08192_16383/base.sst",
                    "sha256:fedcba0987654321fedcba0987654321fedcba0987654321fedcba0987654321",
                    120,
                )
                .unwrap()],
            },
        ],
        stale_after_secs: None,
    };

    let paths: Vec<_> = manifest
        .all_files()
        .into_iter()
        .map(|file| file.url().as_str())
        .collect();
    assert_eq!(
        paths,
        vec![
            "file:///tmp/00000_08191/base.sst",
            "file:///tmp/08192_16383/base.sst",
        ]
    );
}

#[test]
fn test_parse_removal_manifest() {
    let json = r#"{
        "keyspace": "deprecated_keyspace",
        "remove": true
    }"#;

    let manifest = KeyspaceManifest::from_json(json).unwrap();
    assert!(manifest.is_removal());
    assert!(manifest.slot_groups.is_empty());
    assert_eq!(
        manifest.to_json().unwrap(),
        "{\n  \"keyspace\": \"deprecated_keyspace\",\n  \"remove\": true\n}"
    );
}

#[test]
fn test_slot_group_contains_slot() {
    let group = SlotGroupSpec {
        start_slot: 0,
        end_slot: 255,
        base: vec![FileInfo::new("file:///path/test.sst", make_valid_checksum(), 100).unwrap()],
    };

    assert!(group.contains_slot(0));
    assert!(group.contains_slot(255));
    assert!(!group.contains_slot(256));
}

#[test]
fn test_all_files() {
    let manifest = KeyspaceManifest {
        keyspace: "test".to_string(),
        version: "v1".to_string(),
        remove: false,
        num_slot_groups: 2,
        slot_groups: vec![
            SlotGroupSpec {
                start_slot: 0,
                end_slot: 8191,
                base: vec![FileInfo::new(
                    "file:///path/group0_base.sst",
                    make_valid_checksum(),
                    100,
                )
                .unwrap()],
            },
            SlotGroupSpec {
                start_slot: 8192,
                end_slot: 16383,
                base: vec![
                    FileInfo::new("file:///path/group1.sst", make_valid_checksum(), 200).unwrap(),
                ],
            },
        ],
        stale_after_secs: None,
    };

    let all_files = manifest.all_files();
    assert_eq!(all_files.len(), 2);
    assert_eq!(all_files[0].url().as_str(), "file:///path/group0_base.sst");
    assert_eq!(all_files[1].url().as_str(), "file:///path/group1.sst");
}

#[test]
fn test_parse_rejects_missing_version() {
    let json = r#"{
        "keyspace": "test",
        "num_slot_groups": 1,
        "slot_groups": [
            {
                "start_slot": 0,
                "end_slot": 16383,
                "base": [
                    {
                        "path": "file:///path/test.sst",
                        "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
                        "size_bytes": 100
                    }
                ]
            }
        ]
    }"#;

    let err = KeyspaceManifest::from_json(json).unwrap_err();
    assert!(err.to_string().contains("has no version"));
}

#[test]
fn test_parse_rejects_non_canonical_ranges() {
    let json = r#"{
        "keyspace": "test",
        "version": "v1",
        "num_slot_groups": 2,
        "slot_groups": [
            { "start_slot": 0, "end_slot": 8000, "base": [] },
            { "start_slot": 8001, "end_slot": 16383, "base": [] }
        ]
    }"#;

    let err = KeyspaceManifest::from_json(json).unwrap_err();
    assert!(err.to_string().contains("must use canonical range"));
}

#[test]
fn test_owned_slot_groups() {
    let manifest = KeyspaceManifest {
        keyspace: "test".to_string(),
        version: "v1".to_string(),
        remove: false,
        num_slot_groups: 4,
        slot_groups: get_slot_group_ranges(4)
            .into_iter()
            .map(|(start_slot, end_slot)| SlotGroupSpec {
                start_slot,
                end_slot,
                base: vec![],
            })
            .collect(),
        stale_after_secs: None,
    };

    // Ownership is whatever the canonical Maglev assignment picks for shard 1 —
    // the same function the routing path uses, so the shard fetches exactly the
    // groups it serves.
    let assignments = crate::manifest::slot_group_assignments(2, 4);
    let expected: Vec<(u16, u16)> = get_slot_group_ranges(4)
        .into_iter()
        .enumerate()
        .filter(|(group, _)| assignments[*group] == 1)
        .map(|(_, range)| range)
        .collect();
    assert!(
        !expected.is_empty(),
        "shard 1 should own at least one group"
    );

    let owned = manifest.owned_slot_groups(1, 2);
    let owned_ranges: Vec<(u16, u16)> = owned.iter().map(|sg| sg.slot_range()).collect();
    assert_eq!(owned_ranges, expected);
}

#[test]
fn test_stale_after_secs_is_optional_and_round_trips() {
    let json = |extra: &str| {
        format!(
            r#"{{
                "keyspace": "users",
                "version": "v1",
                "num_slot_groups": 1,
                "slot_groups": [{{ "start_slot": 0, "end_slot": 16383, "base": [] }}]{extra}
            }}"#
        )
    };

    let without = KeyspaceManifest::from_json(&json("")).unwrap();
    assert_eq!(without.stale_after_secs, None);
    assert!(!without.to_json().unwrap().contains("stale_after_secs"));

    let with = KeyspaceManifest::from_json(&json(r#", "stale_after_secs": 7200"#)).unwrap();
    assert_eq!(with.stale_after_secs, Some(7200));
    assert_eq!(
        KeyspaceManifest::from_json(&with.to_json().unwrap()).unwrap(),
        with
    );
}

#[test]
fn test_malformed_stale_after_secs_is_ignored_not_fatal() {
    for value in [
        "-1",
        "1.5",
        "1e400",
        "18446744073709551616",
        "\"2h\"",
        "true",
        "{}",
    ] {
        let manifest = KeyspaceManifest::from_json(&format!(
            r#"{{
                "keyspace": "users",
                "version": "v1",
                "num_slot_groups": 1,
                "slot_groups": [{{ "start_slot": 0, "end_slot": 16383, "base": [] }}],
                "stale_after_secs": {value}
            }}"#
        ))
        .unwrap_or_else(|e| panic!("stale_after_secs = {value} must not reject the manifest: {e}"));
        assert_eq!(
            manifest.stale_after_secs, None,
            "stale_after_secs = {value}"
        );
    }
}

#[test]
fn test_repeated_stale_after_secs_is_ignored_not_fatal() {
    let manifest = KeyspaceManifest::from_json(
        r#"{
            "keyspace": "users",
            "version": "v1",
            "num_slot_groups": 1,
            "slot_groups": [{ "start_slot": 0, "end_slot": 16383, "base": [] }],
            "stale_after_secs": 7200,
            "stale_after_secs": 3600
        }"#,
    )
    .expect("a repeated stale_after_secs must not reject the manifest");
    assert_eq!(manifest.stale_after_secs, None);
}

#[test]
fn test_repeated_core_fields_are_still_rejected() {
    for repeated in [
        r#""keyspace": "users", "keyspace": "users""#,
        r#""keyspace": "users", "version": "v1", "version": "v2""#,
    ] {
        let err = KeyspaceManifest::from_json(&format!(
            r#"{{
                {repeated},
                "num_slot_groups": 1,
                "slot_groups": [{{ "start_slot": 0, "end_slot": 16383, "base": [] }}]
            }}"#
        ))
        .unwrap_err();
        assert!(
            err.to_string().contains("duplicate field"),
            "{repeated}: {err}"
        );
    }
}

#[test]
fn test_positional_manifest_still_parses() {
    let manifest = KeyspaceManifest::from_json(
        r#"["users", "v1", false, 1, [{ "start_slot": 0, "end_slot": 16383, "base": [] }]]"#,
    )
    .expect("the positional form a derived deserializer accepted must still load");
    assert_eq!(manifest.keyspace, "users");
    assert_eq!(manifest.version, "v1");
    assert_eq!(manifest.stale_after_secs, None);
}

/// Each manifest is rejected for the named fault, not for a later check.
#[test]
fn test_parse_rejects_one_fault_at_a_time() {
    let json = |keyspace: &str, count: &str, groups: &[(u16, u16)]| {
        let groups: Vec<_> = groups
            .iter()
            .map(|(start, end)| {
                format!(r#"{{ "start_slot": {start}, "end_slot": {end}, "base": [] }}"#)
            })
            .collect();
        format!(
            r#"{{ "keyspace": "{keyspace}", "version": "v1", {count}
                "slot_groups": [{}] }}"#,
            groups.join(",")
        )
    };
    let one = [(0, 16383)];
    let two = [(0, 8191), (8192, 16383)];
    let three = [(0, 5460), (5461, 10921), (10922, 16383)];
    // Control: the template is valid when nothing is wrong with it.
    for (count, groups) in [
        (r#""num_slot_groups": 1,"#, &one[..]),
        (r#""num_slot_groups": 2,"#, &two[..]),
    ] {
        let manifest = KeyspaceManifest::from_json(&json("ks", count, groups)).unwrap();
        assert_eq!(manifest.slot_groups.len(), groups.len());
    }

    let bad_count =
        |n: u32| format!("keyspace 'ks': num_slot_groups {n} must be a power of two in [1, 16384]");
    let mismatch = |len: usize, n: u32| {
        format!("keyspace 'ks': slot_groups len {len} does not match num_slot_groups {n}")
    };
    for (keyspace, count, groups, expected) in [
        (
            "",
            r#""num_slot_groups": 1,"#,
            &one[..],
            "Missing required field: keyspace name is empty".to_string(),
        ),
        (
            "ks",
            "",
            &one[..],
            "Missing required field: keyspace 'ks' has no num_slot_groups (and remove is false)"
                .to_string(),
        ),
        ("ks", r#""num_slot_groups": 0,"#, &[][..], bad_count(0)),
        ("ks", r#""num_slot_groups": 3,"#, &three[..], bad_count(3)),
        // The count is checked before the list, which would need 32768 entries.
        (
            "ks",
            r#""num_slot_groups": 32768,"#,
            &one[..],
            bad_count(32768),
        ),
        ("ks", r#""num_slot_groups": 2,"#, &one[..], mismatch(1, 2)),
        ("ks", r#""num_slot_groups": 1,"#, &two[..], mismatch(2, 1)),
    ] {
        let err = KeyspaceManifest::from_json(&json(keyspace, count, groups))
            .expect_err(&expected)
            .to_string();
        assert!(
            err.contains(&expected),
            "expected {expected:?}, got {err:?}"
        );
    }
}

#[test]
fn a_manifest_that_is_not_an_object_says_what_was_expected() {
    let error = KeyspaceManifest::from_json("5").unwrap_err().to_string();
    assert!(
        error.contains("expected a keyspace manifest object"),
        "{error}"
    );
}

#[test]
fn unknown_fields_are_skipped_whatever_their_type() {
    let manifest = KeyspaceManifest::from_json(
        r#"{"future": {"nested": [1, {"keyspace": "no"}]}, "keyspace": "ks", "remove": true, "note": null}"#,
    )
    .unwrap();
    assert_eq!(manifest.keyspace, "ks");
    assert!(manifest.is_removal());
}

#[test]
#[cfg_attr(miri, ignore = "parses 16,384 slot groups")]
fn a_slot_group_may_hold_a_single_slot() {
    let groups: Vec<_> = (0..16384)
        .map(|slot| format!(r#"{{"start_slot": {slot}, "end_slot": {slot}, "base": []}}"#))
        .collect();
    let json = format!(
        r#"{{"keyspace": "ks", "version": "v1", "num_slot_groups": 16384, "slot_groups": [{}]}}"#,
        groups.join(",")
    );
    let manifest = KeyspaceManifest::from_json(&json).unwrap();
    assert_eq!(manifest.slot_groups.len(), 16384);
}

#[test]
fn a_reversed_slot_range_is_reported_as_reversed() {
    let error = KeyspaceManifest::from_json(
        r#"{"keyspace": "ks", "version": "v1", "num_slot_groups": 1,
            "slot_groups": [{"start_slot": 16383, "end_slot": 0, "base": []}]}"#,
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains(
            "slot group 0 in keyspace 'ks' has invalid slot range: start (16383) > end (0)"
        ),
        "{error}"
    );
}

#[test]
fn slot_group_ranges_cover_every_slot_once_and_agree_with_routing() {
    assert_eq!(get_slot_group_ranges(1), [(0, 16383)]);
    let quarters = [(0, 4095), (4096, 8191), (8192, 12287), (12288, 16383)];
    assert_eq!(get_slot_group_ranges(4), quarters);
    for num_groups in (0..=14).map(|power| 1 << power) {
        let ranges = get_slot_group_ranges(num_groups);
        assert_eq!(ranges.len(), num_groups as usize);
        let mut next = 0;
        for (group, (start, end)) in ranges.into_iter().enumerate() {
            assert_eq!(u32::from(start), next, "{num_groups} groups");
            next = u32::from(end) + 1;
            for slot in [start, end] {
                assert_eq!(slot_to_group(u32::from(slot), num_groups), group);
            }
        }
        assert_eq!(next, HASH_SLOT_COUNT);
    }
}

#[test]
fn malformed_json_is_a_parse_error() {
    for json in ["not valid json", "", r#"{"keyspace": "ks""#] {
        let error = KeyspaceManifest::from_json(json).unwrap_err();
        assert!(matches!(error, ManifestError::ParseError(_)), "{error:?}");
    }
}
