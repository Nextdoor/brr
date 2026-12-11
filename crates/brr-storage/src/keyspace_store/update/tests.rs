use super::*;
use crate::keyspace_store::slot_validation::SlotValidationReport;

fn slot_report() -> SlotValidationReport {
    SlotValidationReport::shape_error("ks", "v1", "any".to_string())
}

fn zero_digest() -> crate::manifest::Sha256Digest {
    crate::manifest::Sha256Digest::from_hex(&"0".repeat(64)).unwrap()
}

#[test]
fn failure_reason_pins_each_recoverable_failure_class() {
    // Spec contract: `docs/specs/keyspace-store.md#failure-classification`
    // and `docs/specs/slot-routing-validation.md#metrics` pin these
    // five labels (plus `disk_space`, which has no live path yet).
    // Asserted through `as_str()` so the test pins the exported label
    // values end-to-end, not just the enum variants.
    assert_eq!(
        UpdateError::SlotRouting(slot_report())
            .failure_reason()
            .as_str(),
        "slot_routing",
    );
    assert_eq!(
        UpdateError::Verification(VerificationError::ChecksumMismatch {
            expected: zero_digest(),
            actual: zero_digest(),
        })
        .failure_reason()
        .as_str(),
        "checksum_mismatch",
    );
    assert_eq!(
        UpdateError::Download(DownloadError::Verification(
            VerificationError::ChecksumMismatch {
                expected: zero_digest(),
                actual: zero_digest(),
            }
        ))
        .failure_reason()
        .as_str(),
        "checksum_mismatch",
    );
    assert_eq!(
        UpdateError::Download(DownloadError::UnsupportedScheme("ftp".to_string()))
            .failure_reason()
            .as_str(),
        "download_error",
    );
    assert_eq!(
        UpdateError::Storage(crate::error::Error::Storage("open".to_string()))
            .failure_reason()
            .as_str(),
        "sst_open",
    );
    assert_eq!(
        UpdateError::Io(std::io::Error::other("io"))
            .failure_reason()
            .as_str(),
        "sst_open",
    );
}
