//! Shared crypto primitives used across engine modules (sessions, cursors,
//! unsubscribe tokens, PII hashing): HMAC-SHA-256, constant-time compare and
//! unpadded base64url. One implementation, one place to audit.

pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    hmac_sha256_parts(key, &[msg])
}

/// HMAC-SHA-256 over multiple parts without concatenating them first.
pub fn hmac_sha256_parts(key: &[u8], parts: &[&[u8]]) -> Vec<u8> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    let mut mac = match Hmac::<Sha256>::new_from_slice(key) {
        Ok(m) => m,
        Err(_) => return Vec::new(),
    };
    for part in parts {
        mac.update(part);
    }
    mac.finalize().into_bytes().to_vec()
}

/// Constant-time byte-slice equality (length check first).
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

pub fn b64url_nopad(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_sha256_matches_rfc_4231_vector() {
        // RFC 4231 test case 2.
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex::encode(&mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        assert_eq!(
            mac,
            hmac_sha256_parts(b"Jefe", &[b"what do ya ", b"want for nothing?"])
        );
    }

    #[test]
    fn ct_eq_and_b64url() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"ab"));
        assert_eq!(b64url_nopad(&[0xfb, 0xff, 0xfe]), "-__-");
    }
}
