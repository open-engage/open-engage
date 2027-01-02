#![allow(clippy::unwrap_used)]

use super::*;
use open_engage_contracts::Config;

fn test_config() -> Config {
    Config {
        database_url: String::new(),
        master_key: vec![7u8; 32],
        pii_hash_key: vec![9u8; 32],
        kdl_dsn: None,
        export_dir: String::new(),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: true,
    }
}

#[test]
fn aes256_block_matches_known_vector() {
    let mut key = [0u8; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = index as u8;
    }
    let mut block = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
        0xee, 0xff,
    ];
    aes256_encrypt_block(&key, &mut block).unwrap();
    assert_eq!(
        block,
        [
            0x8e, 0xa2, 0xb7, 0xca, 0x51, 0x67, 0x45, 0xbf, 0xea, 0xfc, 0x49, 0x90, 0x4b,
            0x49, 0x60, 0x89,
        ]
    );
    aes256_decrypt_block(&key, &mut block).unwrap();
    assert_eq!(block[0], 0x00);
    assert_eq!(block[15], 0xff);
}

#[test]
fn key_wrap_round_trips_and_rejects_tampering() {
    let kek = [3u8; 32];
    let mut dek = [0u8; 32];
    for (index, byte) in dek.iter_mut().enumerate() {
        *byte = (index * 7) as u8;
    }
    let wrapped = kw_wrap(&kek, &dek).unwrap();
    assert_eq!(wrapped.len(), 40);
    assert_eq!(kw_unwrap(&kek, &wrapped).unwrap(), dek);

    let mut tampered = wrapped;
    tampered[20] ^= 1;
    assert!(kw_unwrap(&kek, &tampered).is_err());
}

#[test]
fn identifiers_normalize_before_hashing() {
    let config = test_config();
    assert_eq!(
        email_digest(&config, "  Ada@Example.com "),
        email_digest(&config, "ada@example.com")
    );
    assert_eq!(
        phone_digest(&config, "+90 (555) 123-45.67"),
        phone_digest(&config, "+905551234567")
    );
    assert_ne!(
        email_digest(&config, "a@example.com"),
        email_digest(&config, "b@example.com")
    );
}

#[test]
fn csv_exports_escape_formula_prefixes() {
    assert_eq!(escape_csv_cell("=cmd"), "'=cmd");
    assert_eq!(escape_csv_cell("+cmd"), "'+cmd");
    assert_eq!(escape_csv_cell("-cmd"), "'-cmd");
    assert_eq!(escape_csv_cell("@cmd"), "'@cmd");
    assert_eq!(escape_csv_cell("\tcmd"), "'\tcmd");
    assert_eq!(escape_csv_cell("safe"), "safe");
    assert_eq!(escape_csv_cell(""), "");
}

#[test]
fn masks_preserve_only_expected_parts() {
    assert_eq!(mask_email("ada.lovelace@example.com"), "a***@example.com");
    assert_eq!(mask_phone("+905551234567"), "+90******67");
    assert_eq!(mask_name("Ada"), "A***");
}

#[test]
fn password_hash_verification_checks_input_and_hash() {
    let phc = hash_password("correct horse battery staple").unwrap();
    assert!(phc.contains("argon2id"));
    assert!(verify_password("correct horse battery staple", &phc));
    assert!(!verify_password("wrong password value", &phc));
    assert!(hash_password("short").is_err());
}

#[test]
fn signed_session_rejects_tampering() {
    let config = test_config();
    let user = uuid::Uuid::from_u128(0x1020_3040_5060_7080_90a0_b0c0_d0e0_f001);
    let (cookie, csrf) = sign_session(&config, user);
    let session = verify_session(&config, &cookie).unwrap();
    assert_eq!(session.user_id, user);
    assert_eq!(session.csrf, csrf);
    assert!(verify_session(&config, &format!("{cookie}x")).is_none());
    assert!(verify_session(&config, "garbage").is_none());
}
