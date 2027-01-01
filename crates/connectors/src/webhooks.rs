//! Signed outbound webhooks: HMAC-SHA256 signing (01 §10.3), the SSRF
//! guard (04 §7), retry backoff, and the in-process mock destination.
//!
//! The `Destination` port has exactly one real v0.1 adapter (signed HTTP
//! webhooks) plus [`MockDestination`] for CI/tests. No Meta code (v0.2).

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use url::Url;

type HmacSha256 = Hmac<Sha256>;

// ---------------------------------------------------------------------------
// HMAC-SHA256 signing: v1=<hex> over `timestamp + "." + raw_body` (01 §10.3)
// ---------------------------------------------------------------------------

pub fn hmac_sha256_hex(secret: &str, msg: &[u8]) -> String {
    let mut mac = match HmacSha256::new_from_slice(secret.as_bytes()) {
        Ok(m) => m,
        Err(_) => return String::new(),
    };
    mac.update(msg);
    hex::encode(mac.finalize().into_bytes())
}

/// Signature header value for a delivery: `v1=<64hex>`.
pub fn sign(secret: &str, timestamp: &str, raw_body: &[u8]) -> String {
    let mut payload = Vec::with_capacity(timestamp.len() + 1 + raw_body.len());
    payload.extend_from_slice(timestamp.as_bytes());
    payload.push(b'.');
    payload.extend_from_slice(raw_body);
    format!("v1={}", hmac_sha256_hex(secret, &payload))
}

pub fn constant_time_eq_pub(a: &[u8], b: &[u8]) -> bool {
    constant_time_eq(a, b)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    // No `subtle` dependency in this crate; small constant-time compare.
    let mut diff = (a.len() ^ b.len()) as u8;
    let n = a.len().max(b.len());
    for i in 0..n {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= x ^ y;
    }
    diff == 0
}

/// Verify a `v1=` signature in constant time.
pub fn verify(secret: &str, timestamp: &str, raw_body: &[u8], header: &str) -> bool {
    let expected = sign(secret, timestamp, raw_body);
    constant_time_eq(expected.as_bytes(), header.as_bytes())
}

/// Verify plus the ±300 s replay window (receiver-side; used in tests).
pub fn verify_with_window(
    secret: &str,
    timestamp: &str,
    raw_body: &[u8],
    header: &str,
    now_unix: i64,
) -> bool {
    let Ok(ts) = timestamp.parse::<i64>() else {
        return false;
    };
    if (now_unix - ts).abs() > 300 {
        return false;
    }
    verify(secret, timestamp, raw_body, header)
}

// ---------------------------------------------------------------------------
// SHA-1 (pure; needed for Twilio HMAC-SHA1 and SNS SignatureVersion 1 —
// the workspace has sha2 but no sha1 crate and Cargo.toml is frozen).
// ---------------------------------------------------------------------------

pub fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for block in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let tmp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = tmp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, v) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_be_bytes());
    }
    out
}

pub fn hmac_with_digest(
    key: &[u8],
    msg: &[u8],
    digest: fn(&[u8]) -> Vec<u8>,
    block_size: usize,
) -> Vec<u8> {
    let mut k: Vec<u8> = if key.len() > block_size {
        digest(key)
    } else {
        key.to_vec()
    };
    k.resize(block_size, 0);
    let ipad: Vec<u8> = k.iter().map(|b| b ^ 0x36).collect();
    let opad: Vec<u8> = k.iter().map(|b| b ^ 0x5c).collect();
    let mut inner = ipad;
    inner.extend_from_slice(msg);
    let inner_hash = digest(&inner);
    let mut outer = opad;
    outer.extend_from_slice(&inner_hash);
    digest(&outer)
}

pub fn hmac_sha1(key: &[u8], msg: &[u8]) -> [u8; 20] {
    let out = hmac_with_digest(key, msg, |d| sha1(d).to_vec(), 64);
    let mut arr = [0u8; 20];
    arr.copy_from_slice(&out[..20]);
    arr
}

// ---------------------------------------------------------------------------
// Retry backoff (01 §10.4): [5,30,120,600,3600,21600,86400] ±20% jitter.
// ---------------------------------------------------------------------------

pub const WEBHOOK_BACKOFF_SECS: [u64; 7] = [5, 30, 120, 600, 3600, 21600, 86400];

/// Backoff after attempt `attempt` (1-based). `jitter_frac` in [-0.2, 0.2].
pub fn webhook_backoff_secs(attempt: u32, jitter_frac: f64) -> u64 {
    let idx = (attempt.saturating_sub(1) as usize).min(WEBHOOK_BACKOFF_SECS.len() - 1);
    let base = WEBHOOK_BACKOFF_SECS[idx] as f64;
    let jittered = base * (1.0 + jitter_frac.clamp(-0.2, 0.2));
    (jittered.round() as u64).max(1)
}

/// Provider job backoff (CARD-007): min(1h, 4^attempt s) ±10%.
pub fn provider_backoff_secs(attempt: u32, jitter_frac: f64) -> u64 {
    let pow = 4u64.checked_pow(attempt.min(10)).unwrap_or(3600);
    let base = pow.min(3600) as f64;
    ((base * (1.0 + jitter_frac.clamp(-0.1, 0.1))).round() as u64).max(1)
}

// ---------------------------------------------------------------------------
// SSRF guard (04 §7.2)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct SsrfPolicy {
    /// `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS`: http allowed to loopback only.
    pub allow_insecure_loopback: bool,
    /// Extra denied CIDRs (IPv4 CIDR strings) from env; deny list always wins.
    pub deny_cidrs: Vec<String>,
    /// Egress allowlist (IPv4 CIDRs or exact hostnames); empty = allow public.
    pub allowlist: Vec<String>,
}

impl SsrfPolicy {
    pub fn from_env() -> Self {
        let allow_insecure = std::env::var("OPENENGAGE_ALLOW_INSECURE_WEBHOOKS")
            .map(|v| v == "true")
            .unwrap_or(false);
        let split = |var: &str| -> Vec<String> {
            std::env::var(var)
                .unwrap_or_default()
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        };
        SsrfPolicy {
            allow_insecure_loopback: allow_insecure,
            deny_cidrs: split("OPENENGAGE_WEBHOOK_DENY_CIDRS"),
            allowlist: split("OPENENGAGE_WEBHOOK_EGRESS_ALLOWLIST"),
        }
    }
}

/// Injectable DNS (tests supply a fake resolver; prod uses the OS resolver).
pub trait DnsResolver: Send + Sync {
    fn resolve(&self, host: &str, port: u16) -> Vec<IpAddr>;
}

#[derive(Debug, Default, Clone)]
pub struct SystemResolver;

impl DnsResolver for SystemResolver {
    fn resolve(&self, host: &str, port: u16) -> Vec<IpAddr> {
        // Blocking std resolver; called once per attempt/hop. In dev/test
        // loopback hosts resolve instantly via /etc/hosts.
        let target = format!("{host}:{port}");
        match target.to_socket_addrs() {
            Ok(iter) => iter.map(|a| a.ip()).collect(),
            Err(_) => Vec::new(),
        }
    }
}

/// Unmap IPv4-mapped / IPv4-compatible IPv6 to IPv4.
pub fn unmap_v6(ip: Ipv6Addr) -> Option<Ipv4Addr> {
    let seg = ip.segments();
    if seg[..5].iter().all(|s| *s == 0) && seg[5] == 0xffff {
        return Some(Ipv4Addr::new(
            (seg[6] >> 8) as u8,
            seg[6] as u8,
            (seg[7] >> 8) as u8,
            seg[7] as u8,
        ));
    }
    if seg[..6].iter().all(|s| *s == 0) {
        let v4 = Ipv4Addr::new(
            (seg[6] >> 8) as u8,
            seg[6] as u8,
            (seg[7] >> 8) as u8,
            seg[7] as u8,
        );
        // :: and ::1 are not IPv4 forms.
        if v4 != Ipv4Addr::new(0, 0, 0, 0) && v4 != Ipv4Addr::new(0, 0, 0, 1) {
            return Some(v4);
        }
    }
    None
}

fn in_v4(ip: Ipv4Addr, base: Ipv4Addr, prefix: u32) -> bool {
    let mask: u32 = if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    };
    (u32::from(ip) & mask) == (u32::from(base) & mask)
}

fn in_v4_cidr(ip: Ipv4Addr, cidr: &str) -> bool {
    let Some((base, prefix)) = cidr.split_once('/') else {
        return std::net::IpAddr::V4(ip).to_string() == cidr;
    };
    let Ok(base_ip) = base.parse::<Ipv4Addr>() else {
        return false;
    };
    let Ok(prefix) = prefix.parse::<u32>() else {
        return false;
    };
    prefix <= 32 && in_v4(ip, base_ip, prefix)
}

fn in_v6_prefix(ip: Ipv6Addr, base: Ipv6Addr, prefix: u32) -> bool {
    let a = u128::from(ip);
    let b = u128::from(base);
    if prefix == 0 {
        return true;
    }
    if prefix >= 128 {
        return a == b;
    }
    let shift = 128 - prefix;
    (a >> shift) == (b >> shift)
}

/// Check one address against the deny list. Returns the SSRF reason code on
/// block. `allow_loopback` is the dev-loopback http exception.
pub fn check_ip(ip: IpAddr, allow_loopback: bool, deny_cidrs: &[String]) -> Result<(), String> {
    match ip {
        IpAddr::V4(v4) => check_v4(v4, allow_loopback, deny_cidrs),
        IpAddr::V6(v6) => {
            if let Some(v4) = unmap_v6(v6) {
                return check_v4(v4, allow_loopback, deny_cidrs);
            }
            check_v6(v6, allow_loopback, deny_cidrs)
        }
    }
}

fn check_v4(ip: Ipv4Addr, allow_loopback: bool, deny_cidrs: &[String]) -> Result<(), String> {
    for cidr in deny_cidrs {
        if in_v4_cidr(ip, cidr) {
            return Err("denied_network".into());
        }
    }
    if ip.is_loopback() {
        return if allow_loopback {
            Ok(())
        } else {
            Err("loopback_address".into())
        };
    }
    if ip.is_link_local() {
        return Err("link_local_address".into());
    }
    if ip.is_multicast() || ip.is_unspecified() || ip.is_broadcast() {
        return Err("denied_network".into());
    }
    if ip.is_private() || in_v4(ip, Ipv4Addr::new(100, 64, 0, 0), 10) {
        return Err("private_address".into());
    }
    let denied: [(Ipv4Addr, u32); 8] = [
        (Ipv4Addr::new(0, 0, 0, 0), 8),
        (Ipv4Addr::new(192, 0, 0, 0), 24),
        (Ipv4Addr::new(192, 0, 2, 0), 24),
        (Ipv4Addr::new(198, 51, 100, 0), 24),
        (Ipv4Addr::new(203, 0, 113, 0), 24),
        (Ipv4Addr::new(198, 18, 0, 0), 15),
        (Ipv4Addr::new(240, 0, 0, 0), 4),
        (Ipv4Addr::new(255, 255, 255, 255), 32),
    ];
    for (base, prefix) in denied {
        if in_v4(ip, base, prefix) {
            return Err("denied_network".into());
        }
    }
    Ok(())
}

fn check_v6(ip: Ipv6Addr, allow_loopback: bool, deny_cidrs: &[String]) -> Result<(), String> {
    if ip.is_loopback() {
        return if allow_loopback {
            Ok(())
        } else {
            Err("loopback_address".into())
        };
    }
    if ip.is_unicast_link_local() {
        return Err("link_local_address".into());
    }
    if ip.is_multicast() || ip.is_unspecified() {
        return Err("denied_network".into());
    }
    let denied: [(Ipv6Addr, u32); 7] = [
        (Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0), 32),
        (Ipv6Addr::new(0x64, 0xff9b, 0, 0, 0, 0, 0, 0), 96),
        (Ipv6Addr::new(0x64, 0xff9b, 1, 0, 0, 0, 0, 0), 48),
        (Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 0), 32),
        (Ipv6Addr::new(0x2002, 0, 0, 0, 0, 0, 0, 0), 16),
        (Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 0), 10),
        (Ipv6Addr::new(0xff00, 0, 0, 0, 0, 0, 0, 0), 8),
    ];
    for (base, prefix) in denied {
        if in_v6_prefix(ip, base, prefix) {
            return Err("denied_network".into());
        }
    }
    if in_v6_prefix(ip, Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 0), 7) {
        return Err("private_address".into());
    }
    for cidr in deny_cidrs {
        if let Some((base, prefix)) = cidr.split_once('/') {
            if let (Ok(b6), Ok(p)) = (base.parse::<Ipv6Addr>(), prefix.parse::<u32>()) {
                if p <= 128 && in_v6_prefix(ip, b6, p) {
                    return Err("denied_network".into());
                }
            }
        }
    }
    Ok(())
}

fn is_blocked_hostname(host: &str) -> bool {
    let h = host.trim_end_matches('.');
    h == "localhost"
        || h.ends_with(".localhost")
        || h.ends_with(".local")
        || h.ends_with(".internal")
        || h == "metadata.google.internal"
        || h == "instance-data"
        || h == "metadata"
        || h == "kubernetes.default.svc"
}

#[derive(Debug, Clone)]
pub struct VettedUrl {
    pub url: Url,
    pub host: String,
    pub port: u16,
    pub addrs: Vec<IpAddr>,
    pub scheme_is_https: bool,
}

/// Validate a destination URL per 04 §7.2 (syntax + scheme/port/hostname +
/// DNS + deny list + allowlist). Callers re-run this on every attempt and
/// every redirect hop. Errors are the SSRF reason codes, never the IP.
pub fn validate_url(
    raw: &str,
    policy: &SsrfPolicy,
    resolver: &dyn DnsResolver,
) -> Result<VettedUrl, String> {
    if raw.chars().any(|c| c.is_control()) {
        return Err("denied_network".into());
    }
    let url = Url::parse(raw).map_err(|_| "scheme_not_allowed".to_string())?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err("userinfo_not_allowed".into());
    }
    if url.fragment().is_some() {
        return Err("denied_network".into());
    }
    let scheme = url.scheme().to_string();
    let dev_http = scheme == "http" && policy.allow_insecure_loopback;
    if scheme != "https" && !dev_http {
        return Err("scheme_not_allowed".into());
    }
    let host_raw = url.host_str().unwrap_or("").to_string();
    if host_raw.is_empty() || host_raw.contains('%') {
        return Err("hostname_blocked".into());
    }
    let host = host_raw.trim_end_matches('.').to_lowercase();
    let explicit_port = url.port();
    let port: u16 = match (scheme.as_str(), explicit_port) {
        ("https", None) | ("https", Some(443)) => 443,
        ("http", None) => 80,
        ("http", Some(p)) if dev_http => p,
        ("http", Some(80)) | ("http", Some(443)) => explicit_port.unwrap_or(80),
        _ => return Err("port_not_allowed".into()),
    };
    let literal_ip: Option<IpAddr> = parse_ip_literal(&host);
    let is_loopback_host = match literal_ip {
        Some(IpAddr::V4(v4)) => v4.is_loopback(),
        Some(IpAddr::V6(v6)) => v6.is_loopback() || unmap_v6(v6).is_some_and(|v| v.is_loopback()),
        None => host == "localhost" || host.ends_with(".localhost"),
    };
    // Dev-loopback http may use loopback hosts/IPs (and ephemeral ports).
    let dev_loopback_ok = dev_http && is_loopback_host;
    if scheme == "http" && !dev_loopback_ok {
        // http (even with the dev flag) to a non-loopback host is not allowed.
        return Err("scheme_not_allowed".into());
    }
    if !dev_loopback_ok && is_blocked_hostname(&host) {
        return Err("hostname_blocked".into());
    }
    let addrs: Vec<IpAddr> = match literal_ip {
        Some(ip) => vec![ip],
        None => {
            let resolved = resolver.resolve(&host, port);
            if resolved.is_empty() {
                if dev_loopback_ok {
                    vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]
                } else {
                    return Err("dns_resolution_failed".into());
                }
            } else {
                resolved
            }
        }
    };
    // All answers must pass (04 §7.2 step 5).
    for addr in &addrs {
        check_ip(*addr, dev_loopback_ok, &policy.deny_cidrs)?;
    }
    if !policy.allowlist.is_empty() {
        let host_ok = policy.allowlist.iter().any(|a| a == &host);
        let ip_ok = addrs.iter().any(|addr| match addr {
            IpAddr::V4(v4) => policy.allowlist.iter().any(|a| in_v4_cidr(*v4, a)),
            IpAddr::V6(v6) => policy
                .allowlist
                .iter()
                .any(|a| a.contains(':') && a == &v6.to_string()),
        });
        if !host_ok && !ip_ok {
            return Err("egress_not_allowlisted".into());
        }
    }
    Ok(VettedUrl {
        url,
        host,
        port,
        addrs,
        scheme_is_https: scheme == "https",
    })
}

/// Parse an IP-literal host (WHATWG URL already normalizes decimal/hex/
/// octal IPv4 forms to dotted quadruples, so those arrive checked).
fn parse_ip_literal(host: &str) -> Option<IpAddr> {
    if let Ok(v4) = host.parse::<Ipv4Addr>() {
        return Some(IpAddr::V4(v4));
    }
    if let Ok(v6) = host.parse::<Ipv6Addr>() {
        return Some(IpAddr::V6(v6));
    }
    // url crate keeps IPv6 brackets off host_str().
    let trimmed = host.trim_start_matches('[').trim_end_matches(']');
    trimmed.parse::<Ipv6Addr>().ok().map(IpAddr::V6)
}

// ---------------------------------------------------------------------------
// Delivery client: pinned vetted IP, no proxy, manual redirects (max 3,
// each hop re-validated), 64 KiB response cap without draining.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct WebhookRequest {
    pub url: String,
    pub body: Vec<u8>,
    pub headers: Vec<(String, String)>,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone)]
pub struct DeliverOutcome {
    pub status: u16,
    pub body_preview: Vec<u8>,
    pub retry_after_secs: Option<u64>,
    pub headers: std::collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub enum DeliverError {
    /// SSRF block (permanent): `destination_url_blocked:<reason>`.
    Blocked(String),
    /// Retryable network/timeout failure.
    Retryable(String),
    /// Permanent redirect-shape failure (missing Location / >3 hops).
    Permanent(String),
}

pub fn classify_status(status: u16) -> &'static str {
    match status {
        200..=299 => "success",
        408 | 425 | 429 | 500..=599 => "retryable",
        _ => "permanent",
    }
}

fn parse_retry_after(value: Option<&reqwest::header::HeaderValue>) -> Option<u64> {
    let v = value?.to_str().ok()?;
    v.trim().parse::<u64>().ok()
}

/// Deliver one signed webhook. Re-validates the URL (fresh DNS) and pins the
/// vetted IP via reqwest's `resolve` for this attempt; redirects are
/// followed manually for at most 3 hops, every hop re-validated.
pub async fn deliver(
    policy: &SsrfPolicy,
    resolver: &dyn DnsResolver,
    req: &WebhookRequest,
) -> Result<DeliverOutcome, DeliverError> {
    let mut current_url = req.url.clone();
    let mut prev_https = false;
    for hop in 0..=3u32 {
        let vetted = validate_url(&current_url, policy, resolver).map_err(DeliverError::Blocked)?;
        if prev_https && !vetted.scheme_is_https {
            return Err(DeliverError::Blocked("scheme_not_allowed".into()));
        }
        prev_https = vetted.scheme_is_https;
        let timeout = Duration::from_millis(req.timeout_ms.clamp(100, 30_000));
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .connect_timeout(Duration::from_secs(5));
        if let Some(addr) = vetted.addrs.first() {
            builder = builder.resolve(&vetted.host, SocketAddr::new(*addr, vetted.port));
        }
        let client = builder
            .build()
            .map_err(|e| DeliverError::Retryable(e.to_string()))?;
        let mut request = client.post(vetted.url.clone()).body(req.body.clone());
        for (name, value) in &req.headers {
            request = request.header(name.as_str(), value.as_str());
        }
        let mut response = match request.send().await {
            Ok(r) => r,
            Err(e) => return Err(DeliverError::Retryable(e.to_string())),
        };
        let status = response.status().as_u16();
        if [301u16, 302, 303, 307, 308].contains(&status) {
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            let Some(loc) = location else {
                return Err(DeliverError::Permanent("redirect_without_location".into()));
            };
            if hop == 3 {
                return Err(DeliverError::Permanent("too_many_redirects".into()));
            }
            current_url = vetted
                .url
                .join(&loc)
                .map(|u| u.to_string())
                .map_err(|_| DeliverError::Blocked("denied_network".into()))?;
            continue;
        }
        if (300..400).contains(&status) {
            return Err(DeliverError::Permanent("non_redirect_3xx".into()));
        }
        let retry_after = parse_retry_after(response.headers().get(reqwest::header::RETRY_AFTER));
        let resp_headers = response.headers().clone();
        let mut body: Vec<u8> = Vec::new();
        // Read at most 64 KiB, then close without draining further.
        loop {
            if body.len() >= 65536 {
                break;
            }
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    let room = 65536 - body.len();
                    body.extend_from_slice(&chunk[..chunk.len().min(room)]);
                }
                Ok(None) => break,
                Err(_) => break,
            }
        }
        let header_map = crate::capture_response(status, &resp_headers, "").headers;
        return Ok(DeliverOutcome {
            status,
            body_preview: body,
            retry_after_secs: retry_after,
            headers: header_map,
        });
    }
    Err(DeliverError::Permanent("too_many_redirects".into()))
}

// ---------------------------------------------------------------------------
// Destination port + mock (CARD-008): exactly one real adapter (signed
// webhook, above) and this recording mock for CI/tests.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RecordedCall {
    pub kind: String, // "deliver" | "delete"
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
    pub user_id: Option<String>,
}

#[derive(Debug, Default, Clone)]
pub struct MockDestination {
    pub calls: Arc<Mutex<Vec<RecordedCall>>>,
}

impl MockDestination {
    pub fn new() -> Self {
        MockDestination::default()
    }
    pub fn record_deliver(&self, url: &str, headers: Vec<(String, String)>, body: &[u8]) {
        let mut guard = match self.calls.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.push(RecordedCall {
            kind: "deliver".into(),
            url: url.to_string(),
            headers,
            body: String::from_utf8_lossy(body).to_string(),
            user_id: None,
        });
    }
    /// Erasure `Delete(user_id)` (CARD-008 Outcome).
    pub fn delete(&self, user_id: &str) {
        let mut guard = match self.calls.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.push(RecordedCall {
            kind: "delete".into(),
            url: String::new(),
            headers: Vec::new(),
            body: String::new(),
            user_id: Some(user_id.to_string()),
        });
    }
    pub fn calls_snapshot(&self) -> Vec<RecordedCall> {
        match self.calls.lock() {
            Ok(g) => g.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }
}

/// Build the standard outbound header set for a delivery.
pub fn signed_headers(
    secret: &str,
    event_id: &str,
    event_type: &str,
    delivery_id: &str,
    attempt: u32,
    timestamp: &str,
    raw_body: &[u8],
) -> Vec<(String, String)> {
    vec![
        ("Content-Type".into(), "application/json".into()),
        ("User-Agent".into(), "OpenEngage-Webhook/0.1".into()),
        ("X-OpenEngage-Event-Id".into(), event_id.to_string()),
        ("X-OpenEngage-Event-Type".into(), event_type.to_string()),
        ("X-OpenEngage-Delivery-Id".into(), delivery_id.to_string()),
        ("X-OpenEngage-Attempt".into(), attempt.to_string()),
        ("X-OpenEngage-Timestamp".into(), timestamp.to_string()),
        (
            "X-OpenEngage-Signature".into(),
            sign(secret, timestamp, raw_body),
        ),
    ]
}

pub fn headers_map(headers: &[(String, String)]) -> HashMap<String, String> {
    headers.iter().cloned().collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    // 01 §10.3 worked vector.
    const BODY: &str = "{\"event_id\":\"evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5\",\"type\":\"journey.completed\",\"occurred_at\":\"2026-12-28T10:00:00Z\",\"data\":{\"journey_id\":\"0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8\",\"version\":2,\"run_id\":\"0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9\",\"user_id\":\"usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5\",\"outcome\":\"completed\",\"completed_at\":\"2026-12-28T10:00:00Z\"}}";
    const SECRET: &str = "whsec_5b9e2f7a1c3d4e6f8091a2b3c4d5e6f7";

    #[test]
    fn api_017_worked_vector_signature() {
        assert_eq!(BODY.len(), 345);
        let sig = sign(SECRET, "1798452000", BODY.as_bytes());
        assert_eq!(
            sig,
            "v1=3d6980621bc0b0f594c9ee86b11e8acca132802dd3953961db34bef7f5d9f7f1"
        );
        assert!(verify(SECRET, "1798452000", BODY.as_bytes(), &sig));
    }

    #[test]
    fn api_017_one_byte_tamper_fails() {
        let sig = sign(SECRET, "1798452000", BODY.as_bytes());
        let mut tampered = BODY.as_bytes().to_vec();
        tampered[10] ^= 1;
        assert!(!verify(SECRET, "1798452000", &tampered, &sig));
        assert!(!verify(
            "wrong-secret-xx",
            "1798452000",
            BODY.as_bytes(),
            &sig
        ));
        assert!(!verify(SECRET, "1798452001", BODY.as_bytes(), &sig));
    }

    #[test]
    fn sha1_known_vectors() {
        assert_eq!(
            hex::encode(sha1(b"abc")),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            hex::encode(sha1(b"")),
            "da39a3ee5e6b4b0d3255bfef95601890afd80709"
        );
        // RFC 2202 HMAC-SHA1 case 1/2.
        assert_eq!(
            hex::encode(hmac_sha1(&[0x0b; 20], b"Hi There")),
            "b617318655057264e28bc0b6fb378c8ef146be00"
        );
        assert_eq!(
            hex::encode(hmac_sha1(b"Jefe", b"what do ya want for nothing?")),
            "effcdf6ae5eb2fa2d27416d5f184df9c259a7c79"
        );
    }

    struct FakeResolver(HashMap<String, Vec<IpAddr>>);
    impl DnsResolver for FakeResolver {
        fn resolve(&self, host: &str, _port: u16) -> Vec<IpAddr> {
            self.0.get(host).cloned().unwrap_or_default()
        }
    }

    fn resolver_with(pairs: &[(&str, &str)]) -> FakeResolver {
        let mut map = HashMap::new();
        for (h, ip) in pairs {
            map.insert(h.to_string(), vec![ip.parse::<IpAddr>().unwrap()]);
        }
        FakeResolver(map)
    }

    #[test]
    fn sec_002_blocked_vectors() {
        let policy = SsrfPolicy::default();
        let resolver = resolver_with(&[
            ("169.254.169.254.nip.io", "169.254.169.254"),
            ("example.com", "93.184.216.34"),
        ]);
        let cases: &[(&str, &str)] = &[
            (
                "https://169.254.169.254/latest/meta-data/",
                "link_local_address",
            ),
            ("https://169.254.169.254.nip.io/", "link_local_address"),
            ("https://10.0.0.1/hook", "private_address"),
            ("https://172.16.0.1/hook", "private_address"),
            ("https://192.168.1.1/hook", "private_address"),
            ("https://100.64.0.1/hook", "private_address"),
            ("https://[::1]/hook", "loopback_address"),
            ("https://[fc00::1]/hook", "private_address"),
            ("https://[fe80::1]/hook", "link_local_address"),
            ("https://127.0.0.1:5432/", "port_not_allowed"),
            ("https://localhost/hook", "hostname_blocked"),
            ("https://LOCALHOST./hook", "hostname_blocked"),
            ("https://0.0.0.0/hook", "denied_network"),
            ("https://[::ffff:127.0.0.1]/hook", "loopback_address"),
            (
                "https://[::ffff:169.254.169.254]/hook",
                "link_local_address",
            ),
            ("https://[64:ff9b::a9fe:a9fe]/hook", "denied_network"),
            ("https://[2002:a9fe:a9fe::]/hook", "denied_network"),
            ("file:///etc/passwd", "scheme_not_allowed"),
            ("ftp://example.com/", "scheme_not_allowed"),
            ("https://user:pass@example.com/hook", "userinfo_not_allowed"),
            ("https://example.com:8080/hook", "port_not_allowed"),
            ("https://2130706433/hook", "loopback_address"),
            ("https://0x7f000001/hook", "loopback_address"),
            ("https://0177.0.0.1/hook", "loopback_address"),
            ("http://example.com/hook", "scheme_not_allowed"),
        ];
        for (url, reason) in cases {
            let err = validate_url(url, &policy, &resolver).unwrap_err();
            assert_eq!(&err, reason, "url={url}");
        }
    }

    #[test]
    fn sec_002_mixed_answers_and_allowlist() {
        let policy = SsrfPolicy::default();
        let mut m = HashMap::new();
        m.insert(
            "mixed.example.com".to_string(),
            vec![
                "93.184.216.34".parse::<IpAddr>().unwrap(),
                "::1".parse::<IpAddr>().unwrap(),
            ],
        );
        let resolver = FakeResolver(m);
        assert_eq!(
            validate_url("https://mixed.example.com/hook", &policy, &resolver).unwrap_err(),
            "loopback_address"
        );
        let allow = SsrfPolicy {
            allowlist: vec!["8.8.8.0/24".into()],
            ..Default::default()
        };
        let resolver2 = resolver_with(&[("example.com", "93.184.216.34")]);
        assert_eq!(
            validate_url("https://example.com/hook", &allow, &resolver2).unwrap_err(),
            "egress_not_allowlisted"
        );
        // Public allowed with default policy.
        assert!(validate_url("https://example.com/hook", &policy, &resolver2).is_ok());
        // Unknown host -> dns_resolution_failed.
        assert_eq!(
            validate_url("https://missing.example.com/hook", &policy, &resolver2).unwrap_err(),
            "dns_resolution_failed"
        );
    }

    #[test]
    fn sec_002_dev_loopback_http_allowed_only() {
        let policy = SsrfPolicy {
            allow_insecure_loopback: true,
            ..Default::default()
        };
        let resolver = resolver_with(&[]);
        assert!(validate_url("http://127.0.0.1:8080/hook", &policy, &resolver).is_ok());
        assert!(validate_url("http://localhost:18080/hook", &policy, &resolver).is_ok());
        // http to public stays blocked even with the dev flag.
        let r2 = resolver_with(&[("example.com", "93.184.216.34")]);
        assert_eq!(
            validate_url("http://example.com/hook", &policy, &r2).unwrap_err(),
            "scheme_not_allowed"
        );
        // https to loopback still blocked (loopback_address).
        assert_eq!(
            validate_url("https://127.0.0.1/hook", &policy, &resolver).unwrap_err(),
            "loopback_address"
        );
    }

    #[test]
    fn webhook_backoff_schedule() {
        assert_eq!(webhook_backoff_secs(1, 0.0), 5);
        assert_eq!(webhook_backoff_secs(2, 0.0), 30);
        assert_eq!(webhook_backoff_secs(7, 0.0), 86400);
        assert_eq!(webhook_backoff_secs(99, 0.0), 86400);
        assert_eq!(webhook_backoff_secs(1, 0.2), 6);
        assert_eq!(webhook_backoff_secs(1, -0.2), 4);
        assert_eq!(provider_backoff_secs(1, 0.0), 4);
        assert_eq!(provider_backoff_secs(2, 0.0), 16);
        assert_eq!(provider_backoff_secs(10, 0.0), 3600);
    }

    #[test]
    fn mock_destination_records_and_deletes() {
        let mock = MockDestination::new();
        mock.record_deliver("https://example.com", vec![], b"{}");
        mock.delete("usr_1");
        let calls = mock.calls_snapshot();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1].kind, "delete");
        assert_eq!(calls[1].user_id.as_deref(), Some("usr_1"));
    }
}
