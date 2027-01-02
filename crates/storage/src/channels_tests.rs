use super::*;
use serde_json::json;

#[test]
fn credential_encryption_round_trips_and_rejects_wrong_keys() {
    let master = b"master-key-for-tests";
    let credentials = json!({"api_key":"secret-value","nested":{"token":"abc"}});
    let encrypted = encrypt_connection_credentials(master, &credentials);
    assert!(encrypted.is_ok());
    if let Ok((ciphertext, nonce)) = encrypted {
        assert_eq!(nonce.len(), 12);
        assert_ne!(ciphertext, serde_json::to_vec(&credentials).unwrap_or_default());
        let decrypted = decrypt_connection_credentials(master, &ciphertext, &nonce);
        assert_eq!(decrypted.ok(), Some(credentials));

        let wrong_key = decrypt_connection_credentials(b"other-master-key", &ciphertext, &nonce);
        assert!(matches!(
            wrong_key,
            Err(StorageError::Invalid(message)) if message == "secret undecryptable"
        ));
        let short_nonce = decrypt_connection_credentials(master, &ciphertext, &nonce[..3]);
        assert!(matches!(
            short_nonce,
            Err(StorageError::Invalid(message)) if message == "secret undecryptable"
        ));
    }
}

#[test]
fn public_config_strips_secret_fields_recursively() {
    let input = json!({
        "region": "us-east-1",
        "api_key": "x",
        "nested": {"access_token": "y", "key_id": "safe", "items": [{"password": "z", "ok": 1}]}
    });
    assert_eq!(
        strip_secret_fields(&input),
        json!({"region":"us-east-1","nested":{"key_id":"safe","items":[{"ok":1}]}})
    );
    assert!(matches!(
        validate_public_config(&input),
        Err(StorageError::Invalid(_))
    ));
}
