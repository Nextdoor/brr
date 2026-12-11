use super::*;

#[test]
fn test_json_parser_valid_manifest() {
    let parser = JsonManifestParser::new();
    let content = r#"{
        "keyspace": "users",
        "version": "v1",
        "num_slot_groups": 1,
        "slot_groups": [
            {
                "start_slot": 0,
                "end_slot": 16383,
                "base": [
                    {
                        "path": "s3://bucket/data.sst",
                        "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
                        "size_bytes": 1024
                    }
                ]
            }
        ]
    }"#;

    let manifest = parser.parse(content).unwrap();
    assert_eq!(manifest.keyspace, "users");
    assert_eq!(manifest.slot_groups.len(), 1);
}

#[test]
fn test_json_parser_removal_manifest() {
    let parser = JsonManifestParser::new();
    let content = r#"{
        "keyspace": "deprecated",
        "remove": true
    }"#;

    let manifest = parser.parse(content).unwrap();
    assert_eq!(manifest.keyspace, "deprecated");
    assert!(manifest.is_removal());
}

#[test]
fn test_json_parser_invalid_json() {
    let parser = JsonManifestParser::new();
    let content = "not valid json";

    let result = parser.parse(content);
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), ManifestError::ParseError(_)));
}

#[test]
fn test_json_parser_validation_error() {
    let parser = JsonManifestParser::new();
    // Empty keyspace name should fail validation
    let content = r#"{
        "keyspace": "",
        "num_slot_groups": 1,
        "slot_groups": []
    }"#;

    let result = parser.parse(content);
    assert!(result.is_err());
}
