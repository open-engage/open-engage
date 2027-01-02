// WebAuthn assertion/registration verification and OIDC sign-in.
// Included into console_accounts.rs (same module scope).

fn b64url_decode(text: &str) -> Option<Vec<u8>> {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    let cleaned = text.trim().trim_end_matches('=');
    URL_SAFE_NO_PAD.decode(cleaned).ok()
}

fn b64url_encode(bytes: &[u8]) -> String {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    URL_SAFE_NO_PAD.encode(bytes)
}

fn hmac256(key: &[u8], parts: &[&[u8]]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(key) else {
        return Vec::new();
    };
    for part in parts {
        mac.update(part);
    }
    mac.finalize().into_bytes().to_vec()
}

fn rp_id_of(request: &Request) -> String {
    let host = request.header("host").unwrap_or("localhost").trim();
    let host = host.rsplit_once(':').map(|(h, _)| h).unwrap_or(host);
    if host.is_empty() {
        "localhost".to_string()
    } else {
        host.to_string()
    }
}

fn request_base(request: &Request) -> String {
    let proto = request
        .header("x-forwarded-proto")
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or("http");
    let host = request.header("host").unwrap_or("localhost").trim();
    format!("{proto}://{host}")
}

/// Stateless signed challenge: `{rand_b64}.{exp}.{mac_b64}`. The browser
/// receives `rand_b64` as the WebAuthn challenge; the whole token is
/// returned by the client at assertion/registration time for MAC + expiry
/// verification.
fn issue_signed_challenge(master_key: &[u8], purpose: &str) -> (String, String) {
    let rand = wf::generate_token(32);
    let rand_b64 = b64url_encode(rand.as_bytes());
    let exp = chrono::Utc::now().timestamp() + 300;
    let mac = hmac256(
        master_key,
        &[
            purpose.as_bytes(),
            rand_b64.as_bytes(),
            exp.to_string().as_bytes(),
        ],
    );
    let token = format!("{rand_b64}.{exp}.{}", b64url_encode(&mac));
    (rand_b64, token)
}

fn verify_signed_challenge(master_key: &[u8], purpose: &str, token: &str, client_challenge: &str) -> bool {
    let mut parts = token.split('.');
    let (Some(rand_b64), Some(exp), Some(mac_b64)) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    if parts.next().is_some() || rand_b64 != client_challenge {
        return false;
    }
    let Ok(exp) = exp.parse::<i64>() else {
        return false;
    };
    if exp < chrono::Utc::now().timestamp() {
        return false;
    }
    let expected = hmac256(
        master_key,
        &[purpose.as_bytes(), rand_b64.as_bytes(), exp.to_string().as_bytes()],
    );
    let Some(given) = b64url_decode(mac_b64) else {
        return false;
    };
    given.ct_eq(&expected).unwrap_u8() == 1
}

fn session_cookie_header(svc: &crate::services::Services, user_id: Uuid) -> String {
    let (cookie_value, _csrf) = sec::sign_session(&svc.config, user_id);
    let secure = if std::env::var("OPENENGAGE_DEV_MODE").map(|v| v == "true").unwrap_or(false) {
        ""
    } else {
        "; Secure"
    };
    format!("oe_session={cookie_value}; HttpOnly{secure}; SameSite=Lax; Path=/; Max-Age=43200")
}

fn parse_client_data(raw: &[u8]) -> Option<Value> {
    serde_json::from_slice(raw).ok()
}

fn check_client_data(
    request: &Request,
    client_data_raw: &[u8],
    expected_type: &str,
    master_key: &[u8],
    purpose: &str,
    token: &str,
) -> ApiResult<()> {
    let data = parse_client_data(client_data_raw)
        .ok_or_else(|| invalid_field("client_data_json", "clientDataJSON is not valid JSON."))?;
    if data.get("type").and_then(Value::as_str) != Some(expected_type) {
        return Err(invalid_field("client_data_json", "Unexpected WebAuthn ceremony type."));
    }
    let challenge = data
        .get("challenge")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !verify_signed_challenge(master_key, purpose, token, challenge) {
        return Err(pd_problem(
            422,
            "invalid_webauthn_challenge",
            "Invalid challenge",
            "The WebAuthn challenge is invalid or expired.",
        ));
    }
    let origin = data.get("origin").and_then(Value::as_str).unwrap_or_default();
    let host = origin
        .split("://")
        .nth(1)
        .unwrap_or(origin)
        .split(['/', ':'])
        .next()
        .unwrap_or_default();
    if host != rp_id_of(request) {
        return Err(invalid_field("client_data_json", "Origin does not match this site."));
    }
    Ok(())
}

fn parse_auth_data(auth_data: &[u8], rp_id: &str) -> ApiResult<(u8, u32)> {
    use sha2::Digest;
    if auth_data.len() < 37 {
        return Err(invalid_field("authenticator_data", "authenticatorData is too short."));
    }
    let mut hasher = sha2::Sha256::new();
    hasher.update(rp_id.as_bytes());
    let rp_hash: [u8; 32] = hasher.finalize().into();
    if auth_data[..32] != rp_hash {
        return Err(invalid_field("authenticator_data", "rpIdHash does not match this site."));
    }
    let flags = auth_data[32];
    if flags & 0x01 == 0 {
        return Err(invalid_field("authenticator_data", "User presence flag is not set."));
    }
    let counter = u32::from_be_bytes([auth_data[33], auth_data[34], auth_data[35], auth_data[36]]);
    Ok((flags, counter))
}

/// Minimal CBOR decoder sufficient for a COSE_Key map (EC2 P-256).
enum Cbor {
    #[allow(dead_code)]
    Uint(u64),
    Int(i64),
    Bytes(Vec<u8>),
    Map(Vec<(Cbor, Cbor)>),
    Other,
}

fn cbor_read(bytes: &[u8], pos: &mut usize) -> Option<Cbor> {
    let first = *bytes.get(*pos)?;
    *pos += 1;
    let major = first >> 5;
    let info = first & 0x1f;
    let arg: u64 = if info < 24 {
        info as u64
    } else if info == 24 {
        let v = *bytes.get(*pos)? as u64;
        *pos += 1;
        v
    } else if info == 25 {
        let v = u16::from_be_bytes([*bytes.get(*pos)?, *bytes.get(*pos + 1)?]) as u64;
        *pos += 2;
        v
    } else if info == 26 {
        let v = u32::from_be_bytes([
            *bytes.get(*pos)?,
            *bytes.get(*pos + 1)?,
            *bytes.get(*pos + 2)?,
            *bytes.get(*pos + 3)?,
        ]) as u64;
        *pos += 4;
        v
    } else if info == 27 {
        let mut buf = [0u8; 8];
        buf.copy_from_slice(bytes.get(*pos..*pos + 8)?);
        *pos += 8;
        u64::from_be_bytes(buf)
    } else {
        return None;
    };
    match major {
        0 => Some(Cbor::Uint(arg)),
        1 => Some(Cbor::Int(-1 - arg as i64)),
        2 => {
            let len = arg as usize;
            let out = bytes.get(*pos..*pos + len)?.to_vec();
            *pos += len;
            Some(Cbor::Bytes(out))
        }
        5 => {
            let mut entries = Vec::new();
            for _ in 0..arg {
                let k = cbor_read(bytes, pos)?;
                let v = cbor_read(bytes, pos)?;
                entries.push((k, v));
            }
            Some(Cbor::Map(entries))
        }
        _ => Some(Cbor::Other),
    }
}

fn cose_ec2_xy(cose: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut pos = 0;
    let Cbor::Map(entries) = cbor_read(cose, &mut pos)? else {
        return None;
    };
    let mut x = None;
    let mut y = None;
    for (k, v) in entries {
        match (&k, &v) {
            (Cbor::Int(-2), Cbor::Bytes(b)) => x = Some(b.clone()),
            (Cbor::Int(-3), Cbor::Bytes(b)) => y = Some(b.clone()),
            _ => {}
        }
    }
    Some((x?, y?))
}

fn spki_p256(x: &[u8], y: &[u8]) -> Option<Vec<u8>> {
    if x.len() != 32 || y.len() != 32 {
        return None;
    }
    // SubjectPublicKeyInfo ::= SEQ(ALG SEQ(oid ecPublicKey, oid P-256), BITSTRING(04||x||y))
    let mut der = vec![
        0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x08,
        0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00, 0x04,
    ];
    der.extend_from_slice(x);
    der.extend_from_slice(y);
    Some(der)
}

/// Verify a `webauthn.create` attestation (attestation=none): rpIdHash,
/// user presence, challenge/origin, then extract the credential public
/// key from authData (COSE) and return its SPKI DER (base64url, stored).
fn verify_attestation_none(
    request: &Request,
    svc: &crate::services::Services,
    body: &Value,
) -> ApiResult<String> {
    let token = body
        .get("challenge_token")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let client_raw = body
        .get("client_data_json")
        .and_then(Value::as_str)
        .and_then(b64url_decode)
        .ok_or_else(|| invalid_field("client_data_json", "client_data_json (base64url) is required."))?;
    check_client_data(request, &client_raw, "webauthn.create", &svc.config.master_key, "webauthn-register", token)?;
    let auth_data = body
        .get("authenticator_data")
        .and_then(Value::as_str)
        .and_then(b64url_decode)
        .ok_or_else(|| invalid_field("authenticator_data", "authenticator_data (base64url) is required."))?;
    let rp_id = rp_id_of(request);
    let (flags, _counter) = parse_auth_data(&auth_data, &rp_id)?;
    if flags & 0x40 == 0 {
        return Err(invalid_field("authenticator_data", "Attested credential data is missing."));
    }
    if auth_data.len() < 55 {
        return Err(invalid_field("authenticator_data", "Attested credential data is truncated."));
    }
    let cred_len = u16::from_be_bytes([auth_data[53], auth_data[54]]) as usize;
    let cred_start = 55;
    let cred_end = cred_start + cred_len;
    if cred_end > auth_data.len() {
        return Err(invalid_field("authenticator_data", "Credential ID overruns authenticatorData."));
    }
    let stored_cred_id = b64url_encode(&auth_data[cred_start..cred_end]);
    let supplied = body.get("credential_id").and_then(Value::as_str).unwrap_or_default();
    if supplied != stored_cred_id {
        return Err(invalid_field("credential_id", "Credential ID does not match authenticatorData."));
    }
    let (x, y) = cose_ec2_xy(&auth_data[cred_end..])
        .ok_or_else(|| invalid_field("authenticator_data", "COSE public key not found."))?;
    let spki = spki_p256(&x, &y)
        .ok_or_else(|| invalid_field("authenticator_data", "Unsupported credential public key."))?;
    Ok(b64url_encode(&spki))
}

/// Verify a `webauthn.get` assertion against one stored credential.
/// Returns the new signature counter.
fn verify_assertion(
    request: &Request,
    svc: &crate::services::Services,
    body: &Value,
    stored_public_key_b64: &str,
    stored_sign_count: u32,
) -> ApiResult<u32> {
    verify_assertion_with_purpose(request, svc, body, stored_public_key_b64, stored_sign_count, "webauthn-login")
}

fn verify_assertion_with_purpose(
    request: &Request,
    svc: &crate::services::Services,
    body: &Value,
    stored_public_key_b64: &str,
    stored_sign_count: u32,
    purpose: &str,
) -> ApiResult<u32> {
    let token = body
        .get("challenge_token")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let client_raw = body
        .get("client_data_json")
        .and_then(Value::as_str)
        .and_then(b64url_decode)
        .ok_or_else(|| invalid_field("client_data_json", "client_data_json (base64url) is required."))?;
    check_client_data(request, &client_raw, "webauthn.get", &svc.config.master_key, purpose, token)?;
    let auth_data = body
        .get("authenticator_data")
        .and_then(Value::as_str)
        .and_then(b64url_decode)
        .ok_or_else(|| invalid_field("authenticator_data", "authenticator_data (base64url) is required."))?;
    let rp_id = rp_id_of(request);
    let (_flags, counter) = parse_auth_data(&auth_data, &rp_id)?;
    if counter != 0 && stored_sign_count != 0 && counter <= stored_sign_count {
        return Err(pd_problem(
            422,
            "invalid_webauthn_counter",
            "Invalid counter",
            "The authenticator signature counter did not advance.",
        ));
    }
    let signature = body
        .get("signature")
        .and_then(Value::as_str)
        .and_then(b64url_decode)
        .ok_or_else(|| invalid_field("signature", "signature (base64url) is required."))?;
    let spki = b64url_decode(stored_public_key_b64)
        .ok_or_else(|| invalid_field("public_key", "Stored credential key is unreadable."))?;
    use sha2::Digest;
    let mut hasher = sha2::Sha256::new();
    hasher.update(&client_raw);
    let client_hash: [u8; 32] = hasher.finalize().into();
    let mut signed = auth_data.clone();
    signed.extend_from_slice(&client_hash);
    let key = ring::signature::UnparsedPublicKey::new(&ring::signature::ECDSA_P256_SHA256_ASN1, &spki);
    key.verify(&signed, &signature).map_err(|_| {
        pd_problem(
            422,
            "invalid_webauthn_signature",
            "Invalid signature",
            "The WebAuthn assertion signature did not verify.",
        )
    })?;
    Ok(counter)
}

fn find_credential<'a>(
    credentials: &'a [Value],
    credential_id: &str,
) -> Option<&'a Value> {
    credentials
        .iter()
        .find(|c| c.get("credential_id").and_then(Value::as_str) == Some(credential_id))
}

async fn mfa_webauthn_login_challenge(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let body = parse_json_body(body_bytes(&request))?;
        let email = body
            .get("email")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid_field("email", "Email is required."))?
            .to_lowercase();
        let Some((user_id, _email, _hash, status)) =
            secstore::find_user_by_email(&svc.pool, &email).await.map_err(|_| pd_internal())?
        else {
            return Err(pd_problem(404, "user_not_found", "Not found", "User not found."));
        };
        if status != "active" {
            return Err(pd_problem(401, codes::UNAUTHORIZED, "Unauthorized", "Invalid credentials."));
        }
        let mfa = wstore::get_mfa(&svc.pool, user_id).await.map_err(|_| pd_internal())?;
        let has_key = mfa
            .as_ref()
            .and_then(|v| v.get("webauthn_credentials"))
            .and_then(Value::as_array)
            .is_some_and(|items| !items.is_empty());
        if !has_key {
            return Err(invalid_field("email", "No security key is registered for this account."));
        }
        let (challenge, token) = issue_signed_challenge(&svc.config.master_key, "webauthn-login");
        Ok(json_resp(
            json!({
                "challenge": challenge,
                "challenge_token": token,
                "rp": {"name": "Open-Engage", "id": rp_id_of(&request)},
                "timeout": 60000,
                "userVerification": "preferred",
            }),
            200,
        ))
    })
    .await
}

async fn mfa_webauthn_assert(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let user_id = session_user(&request, &svc).await?;
        let body = parse_json_body(body_bytes(&request))?;
        let credential_id = body
            .get("credential_id")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid_field("credential_id", "credential_id is required."))?;
        let mfa = wstore::get_mfa(&svc.pool, user_id)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| invalid_field("credential_id", "No MFA enrollment exists."))?;
        let mut credentials = mfa
            .get("webauthn_credentials")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let Some(stored) = find_credential(&credentials, credential_id).cloned() else {
            return Err(invalid_field("credential_id", "Unknown credential."));
        };
        let stored_key = stored.get("public_key").and_then(Value::as_str).unwrap_or_default();
        let stored_count = stored.get("sign_count").and_then(Value::as_u64).unwrap_or(0) as u32;
        let counter = verify_assertion(&request, &svc, &body, stored_key, stored_count)?;
        for cred in &mut credentials {
            if cred.get("credential_id").and_then(Value::as_str) == Some(credential_id) {
                cred["sign_count"] = json!(counter);
            }
        }
        let secret = mfa.get("totp_secret").and_then(Value::as_str).map(str::to_string);
        let enabled = mfa.get("totp_enabled").and_then(Value::as_bool).unwrap_or(false);
        let hashes: Vec<String> = mfa
            .get("recovery_codes_hashed")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
            .unwrap_or_default();
        wstore::upsert_mfa(&svc.pool, user_id, secret.as_deref(), enabled, &hashes, &Value::Array(credentials), true)
            .await
            .map_err(|_| pd_internal())?;
        audit(&state, &format!("user:{user_id}"), "mfa.webauthn_verified", "user", &user_id.to_string(), json!({})).await;
        Ok(json_resp(json!({"verified": true}), 200))
    })
    .await
}

async fn mfa_webauthn_login(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let body = parse_json_body(body_bytes(&request))?;
        let email = body
            .get("email")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid_field("email", "Email is required."))?
            .to_lowercase();
        let credential_id = body
            .get("credential_id")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid_field("credential_id", "credential_id is required."))?;
        let Some((user_id, _email, _hash, status)) =
            secstore::find_user_by_email(&svc.pool, &email).await.map_err(|_| pd_internal())?
        else {
            return Err(pd_problem(401, codes::UNAUTHORIZED, "Unauthorized", "Invalid credentials."));
        };
        if status != "active" {
            return Err(pd_problem(401, codes::UNAUTHORIZED, "Unauthorized", "Invalid credentials."));
        }
        let mut mfa = wstore::get_mfa(&svc.pool, user_id)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(|| invalid_field("credential_id", "No security key is registered."))?;
        let mut credentials = mfa
            .get("webauthn_credentials")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let Some(stored) = find_credential(&credentials, credential_id).cloned() else {
            return Err(invalid_field("credential_id", "Unknown credential."));
        };
        let stored_key = stored.get("public_key").and_then(Value::as_str).unwrap_or_default();
        let stored_count = stored.get("sign_count").and_then(Value::as_u64).unwrap_or(0) as u32;
        let counter = verify_assertion(&request, &svc, &body, stored_key, stored_count)?;
        for cred in &mut credentials {
            if cred.get("credential_id").and_then(Value::as_str) == Some(credential_id) {
                cred["sign_count"] = json!(counter);
            }
        }
        let secret = mfa.get("totp_secret").and_then(Value::as_str).map(str::to_string);
        let enabled = mfa.get("totp_enabled").and_then(Value::as_bool).unwrap_or(false);
        let hashes: Vec<String> = mfa
            .get("recovery_codes_hashed")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
            .unwrap_or_default();
        wstore::upsert_mfa(&svc.pool, user_id, secret.as_deref(), enabled, &hashes, &Value::Array(credentials), true)
            .await
            .map_err(|_| pd_internal())?;
        let _ = &mut mfa;
        let _ = secstore::touch_last_login(&svc.pool, user_id).await;
        let role = secstore::user_role(&svc.pool, user_id).await.ok().flatten();
        audit(&state, &format!("user:{user_id}"), "auth.login.succeeded", "user", &user_id.to_string(), json!({"via": "webauthn"})).await;
        let cookie = session_cookie_header(&svc, user_id);
        Ok(json_resp(json!({"user_id": user_id.to_string(), "role": role}), 200)
            .with_header("set-cookie", cookie))
    })
    .await
}

// ---------------------------------------------------------------------------
// OIDC sign-in (discovery + authorization code + RS256 id_token verify)
// ---------------------------------------------------------------------------

fn der_len(out: &mut Vec<u8>, len: usize) {
    if len < 128 {
        out.push(len as u8);
    } else if len < 256 {
        out.push(0x81);
        out.push(len as u8);
    } else {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    }
}

fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    der_len(&mut out, content.len());
    out.extend_from_slice(content);
    out
}

fn rsa_spki(n_b64: &str, e_b64: &str) -> Option<Vec<u8>> {
    let n = b64url_decode(n_b64)?;
    let e = b64url_decode(e_b64)?;
    let int = |bytes: &[u8]| -> Vec<u8> {
        let mut content = Vec::new();
        if bytes.first().is_some_and(|b| b & 0x80 != 0) {
            content.push(0);
        }
        content.extend_from_slice(bytes);
        der_tlv(0x02, &content)
    };
    let pkcs1 = {
        let mut body = int(&n);
        body.extend_from_slice(&int(&e));
        der_tlv(0x30, &body)
    };
    let alg = der_tlv(
        0x30,
        &[
            der_tlv(0x06, &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01]),
            der_tlv(0x05, &[]),
        ]
        .concat(),
    );
    let mut bit_content = vec![0u8];
    bit_content.extend_from_slice(&pkcs1);
    let mut spki_body = alg;
    spki_body.extend_from_slice(&der_tlv(0x03, &bit_content));
    Some(der_tlv(0x30, &spki_body))
}

async fn oidc_discovery(issuer: &str) -> ApiResult<Value> {
    let url = format!("{}/.well-known/openid-configuration", issuer.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|_| pd_internal())?;
    let doc: Value = client
        .get(&url)
        .send()
        .await
        .map_err(|_| pd_problem(502, "oidc_discovery_failed", "Bad gateway", "OIDC discovery failed."))?
        .json()
        .await
        .map_err(|_| pd_problem(502, "oidc_discovery_failed", "Bad gateway", "OIDC discovery returned invalid JSON."))?;
    Ok(doc)
}

async fn enabled_oidc_provider(svc: &crate::services::Services) -> ApiResult<Value> {
    let providers = wstore::list_identity_providers(&svc.pool)
        .await
        .map_err(|_| pd_internal())?;
    providers
        .into_iter()
        .find(|p| p.get("status").and_then(Value::as_str) == Some("enabled"))
        .ok_or_else(|| pd_problem(404, "oidc_not_configured", "Not found", "No OIDC provider is enabled."))
}

async fn oidc_login(state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = state.get().await.map_err(|_| pd_internal())?;
        let provider = enabled_oidc_provider(&svc).await?;
        let issuer = provider.get("issuer").and_then(Value::as_str).unwrap_or_default().to_string();
        let client_id = provider.get("client_id").and_then(Value::as_str).unwrap_or_default().to_string();
        let discovery = oidc_discovery(&issuer).await?;
        let authorize_endpoint = discovery
            .get("authorization_endpoint")
            .and_then(Value::as_str)
            .ok_or_else(|| pd_problem(502, "oidc_discovery_failed", "Bad gateway", "Discovery missing authorization_endpoint."))?;
        let nonce = wf::generate_token(32);
        let exp = chrono::Utc::now().timestamp() + 600;
        let mac = hmac256(
            &svc.config.master_key,
            &[b"oidc-state", nonce.as_bytes(), exp.to_string().as_bytes()],
        );
        let state = format!("{nonce}.{exp}.{}", b64url_encode(&mac));
        let redirect_uri = format!("{}/console/oidc/callback", request_base(&request));
        let mut url = reqwest::Url::parse(authorize_endpoint)
            .map_err(|_| pd_internal())?;
        url.query_pairs_mut()
            .append_pair("client_id", &client_id)
            .append_pair("response_type", "code")
            .append_pair("scope", "openid email profile")
            .append_pair("state", &state)
            .append_pair("nonce", &nonce)
            .append_pair("redirect_uri", &redirect_uri);
        Ok(json_resp(json!({}), 302)
            .with_status(302)
            .with_header("location", url.to_string()))
    })
    .await
}

fn oidc_role_from_mapping(mapping: &Value, claims: &Value) -> String {
    if let Some(role) = mapping.get("role").and_then(Value::as_str)
        && Role::parse(role).is_some()
    {
        return role.to_string();
    }
    if let (Some(claim), Some(map)) = (
        mapping.get("claim").and_then(Value::as_str),
        mapping.get("map").and_then(Value::as_object),
    ) {
        let values: Vec<&str> = match claims.get(claim) {
            Some(Value::Array(items)) => items.iter().filter_map(Value::as_str).collect(),
            Some(Value::String(s)) => vec![s.as_str()],
            _ => Vec::new(),
        };
        for value in values {
            if let Some(role) = map.get(value).and_then(Value::as_str)
                && Role::parse(role).is_some()
            {
                return role.to_string();
            }
        }
    }
    mapping
        .get("default")
        .and_then(Value::as_str)
        .filter(|r| Role::parse(r).is_some())
        .unwrap_or("member")
        .to_string()
}

async fn oidc_callback(service_state: Inject<ServiceState>, request: Request) -> Response {
    respond(async move {
        let svc = service_state.get().await.map_err(|_| pd_internal())?;
        let provider = enabled_oidc_provider(&svc).await?;
        let provider_id: Uuid = provider
            .get("provider_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse().ok())
            .ok_or_else(pd_internal)?;
        let issuer = provider.get("issuer").and_then(Value::as_str).unwrap_or_default().trim_end_matches('/').to_string();
        let query = request.uri().query().unwrap_or_default().to_string();
        let param = |name: &str| -> String {
            query
                .split('&')
                .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
                .map(crate::http::handlers::common::percent_decode)
                .unwrap_or_default()
        };
        let code = param("code");
        let state = param("state");
        if code.is_empty() || state.is_empty() {
            return Err(invalid_field("code", "Authorization code and state are required."));
        }
        let mut state_parts = state.split('.');
        let (Some(nonce), Some(exp_s), Some(mac_b64)) =
            (state_parts.next(), state_parts.next(), state_parts.next())
        else {
            return Err(invalid_field("state", "Invalid state."));
        };
        let exp: i64 = exp_s.parse().map_err(|_| invalid_field("state", "Invalid state."))?;
        if exp < chrono::Utc::now().timestamp() {
            return Err(pd_problem(410, "oidc_state_expired", "Gone", "The sign-in request expired."));
        }
        let expected = hmac256(
            &svc.config.master_key,
            &[b"oidc-state", nonce.as_bytes(), exp.to_string().as_bytes()],
        );
        let given = b64url_decode(mac_b64).ok_or_else(|| invalid_field("state", "Invalid state."))?;
        if !given.ct_eq(&expected).unwrap_u8() == 1 {
            return Err(invalid_field("state", "Invalid state."));
        }
        let (client_id, secret_ct, secret_nonce) = wstore::get_identity_provider_secret(&svc.pool, provider_id)
            .await
            .map_err(|_| pd_internal())?
            .ok_or_else(pd_internal)?;
        let client_secret = match (secret_ct, secret_nonce) {
            (Some(ct), Some(nonce_b)) => {
                open_engage_engine::delivery::decrypt_secret(&svc.config.master_key, &ct, &nonce_b)
                    .unwrap_or_default()
            }
            _ => String::new(),
        };
        let discovery = oidc_discovery(&issuer).await?;
        let token_endpoint = discovery
            .get("token_endpoint")
            .and_then(Value::as_str)
            .ok_or_else(|| pd_problem(502, "oidc_discovery_failed", "Bad gateway", "Discovery missing token_endpoint."))?
            .to_string();
        let jwks_uri = discovery
            .get("jwks_uri")
            .and_then(Value::as_str)
            .ok_or_else(|| pd_problem(502, "oidc_discovery_failed", "Bad gateway", "Discovery missing jwks_uri."))?
            .to_string();
        let redirect_uri = format!("{}/console/oidc/callback", request_base(&request));
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|_| pd_internal())?;
        let token_resp: Value = client
            .post(&token_endpoint)
            .form(&[
                ("grant_type", "authorization_code"),
                ("code", code.as_str()),
                ("redirect_uri", redirect_uri.as_str()),
                ("client_id", client_id.as_str()),
                ("client_secret", client_secret.as_str()),
            ])
            .send()
            .await
            .map_err(|_| pd_problem(502, "oidc_token_failed", "Bad gateway", "OIDC token exchange failed."))?
            .json()
            .await
            .map_err(|_| pd_problem(502, "oidc_token_failed", "Bad gateway", "OIDC token response was invalid."))?;
        let id_token = token_resp
            .get("id_token")
            .and_then(Value::as_str)
            .ok_or_else(|| pd_problem(502, "oidc_token_failed", "Bad gateway", "Token response missing id_token."))?;
        let mut jwt_parts = id_token.split('.');
        let (Some(header_b64), Some(payload_b64), Some(sig_b64)) =
            (jwt_parts.next(), jwt_parts.next(), jwt_parts.next())
        else {
            return Err(invalid_field("id_token", "Malformed id_token."));
        };
        let header_raw = b64url_decode(header_b64).ok_or_else(|| invalid_field("id_token", "Malformed id_token."))?;
        let header: Value = serde_json::from_slice(&header_raw)
            .map_err(|_| invalid_field("id_token", "Malformed id_token header."))?;
        if header.get("alg").and_then(Value::as_str) != Some("RS256") {
            return Err(invalid_field("id_token", "Unsupported id_token signing algorithm."));
        }
        let kid = header.get("kid").and_then(Value::as_str).unwrap_or_default();
        let jwks: Value = client
            .get(&jwks_uri)
            .send()
            .await
            .map_err(|_| pd_problem(502, "oidc_jwks_failed", "Bad gateway", "OIDC JWKS fetch failed."))?
            .json()
            .await
            .map_err(|_| pd_problem(502, "oidc_jwks_failed", "Bad gateway", "OIDC JWKS was invalid."))?;
        let jwk = jwks
            .get("keys")
            .and_then(Value::as_array)
            .and_then(|keys| {
                keys.iter()
                    .find(|k| k.get("kid").and_then(Value::as_str) == Some(kid))
                    .or_else(|| keys.first())
            })
            .ok_or_else(|| pd_problem(502, "oidc_jwks_failed", "Bad gateway", "No matching signing key."))?
            .clone();
        let (Some(n_b64), Some(e_b64)) = (
            jwk.get("n").and_then(Value::as_str),
            jwk.get("e").and_then(Value::as_str),
        ) else {
            return Err(pd_problem(502, "oidc_jwks_failed", "Bad gateway", "Signing key is incomplete."));
        };
        let spki = rsa_spki(n_b64, e_b64)
            .ok_or_else(|| pd_problem(502, "oidc_jwks_failed", "Bad gateway", "Signing key is unreadable."))?;
        let signature = b64url_decode(sig_b64).ok_or_else(|| invalid_field("id_token", "Malformed signature."))?;
        let signing_input = format!("{header_b64}.{payload_b64}");
        let key = ring::signature::UnparsedPublicKey::new(
            &ring::signature::RSA_PKCS1_2048_8192_SHA256,
            &spki,
        );
        key.verify(signing_input.as_bytes(), &signature).map_err(|_| {
            pd_problem(401, codes::UNAUTHORIZED, "Unauthorized", "id_token signature verification failed.")
        })?;
        let payload_raw = b64url_decode(payload_b64).ok_or_else(|| invalid_field("id_token", "Malformed claims."))?;
        let claims: Value = serde_json::from_slice(&payload_raw)
            .map_err(|_| invalid_field("id_token", "Malformed claims."))?;
        let iss = claims.get("iss").and_then(Value::as_str).unwrap_or_default().trim_end_matches('/');
        if iss != issuer {
            return Err(invalid_field("id_token", "Unexpected issuer."));
        }
        let aud_ok = match claims.get("aud") {
            Some(Value::String(a)) => a == &client_id,
            Some(Value::Array(items)) => items.iter().any(|v| v.as_str() == Some(client_id.as_str())),
            _ => false,
        };
        if !aud_ok {
            return Err(invalid_field("id_token", "Unexpected audience."));
        }
        let exp_claim = claims.get("exp").and_then(Value::as_i64).unwrap_or(0);
        if exp_claim <= chrono::Utc::now().timestamp() {
            return Err(pd_problem(401, codes::UNAUTHORIZED, "Unauthorized", "id_token expired."));
        }
        if claims.get("nonce").and_then(Value::as_str) != Some(nonce) {
            return Err(invalid_field("id_token", "Nonce mismatch."));
        }
        let email = claims
            .get("email")
            .and_then(Value::as_str)
            .map(|e| e.trim().to_lowercase())
            .filter(|e| !e.is_empty())
            .ok_or_else(|| invalid_field("email", "id_token has no email claim."))?;
        if claims.get("email_verified").and_then(Value::as_bool) == Some(false) {
            return Err(pd_problem(403, codes::FORBIDDEN, "Forbidden", "The provider reports this email as unverified."));
        }
        let mapping = provider.get("role_mapping").cloned().unwrap_or_else(|| json!({}));
        let role = oidc_role_from_mapping(&mapping, &claims);
        let display_name = claims.get("name").and_then(Value::as_str).map(str::to_string);
        let user_id = match secstore::find_user_by_email(&svc.pool, &email).await.map_err(|_| pd_internal())? {
            Some((uid, _email, _hash, status)) => {
                if status != "active" {
                    return Err(pd_problem(401, codes::UNAUTHORIZED, "Unauthorized", "Account is disabled."));
                }
                uid
            }
            None => {
                let random_password = wf::generate_token(32);
                accounts::create_user_by(
                    &svc.pool,
                    &email,
                    display_name.as_deref(),
                    &random_password,
                    &role,
                    &format!("oidc:{provider_id}"),
                )
                .await
                .map_err(map_engine_error)?
            }
        };
        let _ = secstore::touch_last_login(&svc.pool, user_id).await;
        audit(&service_state, &format!("user:{user_id}"), "auth.login.succeeded", "user", &user_id.to_string(), json!({"via": "oidc"})).await;
        let cookie = session_cookie_header(&svc, user_id);
        Ok(json_resp(json!({}), 302)
            .with_status(302)
            .with_header("location", "/")
            .with_header("set-cookie", cookie))
    })
    .await
}
