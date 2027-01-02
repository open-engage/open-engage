use super::*;

#[test]
fn normalization_rules() {
    assert_eq!(
        normalize_email("  Jane.Doe@Example.COM ").ok(),
        Some("jane.doe@example.com".to_string())
    );
    assert!(normalize_email("not-an-email").is_err());
    assert!(normalize_email("@example.com").is_err());
    assert!(normalize_email("a b@example.com").is_err());
    assert_eq!(
        normalize_phone("+90 532 123 45 67").ok(),
        Some("+905321234567".to_string())
    );
    assert_eq!(
        normalize_phone("+1 (555) 010-9999").ok(),
        Some("+15550109999".to_string())
    );
    assert!(normalize_phone("05551234567").is_err());
    assert!(normalize_phone("+0123456789").is_err());
    assert!(normalize_phone("+1234567").is_err());
    assert!(is_blocked("unknown"));
    assert!(!is_blocked("jane@example.com"));
}
