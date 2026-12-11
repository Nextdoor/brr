use super::*;

#[test]
fn test_format_human_bytes() {
    assert_eq!(format_human_bytes(0), "0B");
    assert_eq!(format_human_bytes(512), "512B");
    assert_eq!(format_human_bytes(1023), "1023B");
    assert_eq!(format_human_bytes(1024), "1.00K");
    assert_eq!(format_human_bytes(1536), "1.50K");
    assert_eq!(format_human_bytes(1048576), "1.00M");
    assert_eq!(format_human_bytes(1073741824), "1.00G");
    assert_eq!(format_human_bytes(1099511627776), "1.00T");
    // Verify real-world dataset size
    assert_eq!(format_human_bytes(3_579_139_413), "3.33G");
}
