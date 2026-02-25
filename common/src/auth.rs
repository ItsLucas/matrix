use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use crate::error::MatrixError;

type HmacSha256 = Hmac<Sha256>;

/// Header name for request timestamp.
pub const TIMESTAMP_HEADER: &str = "x-matrix-timestamp";

/// Header name for request nonce.
pub const NONCE_HEADER: &str = "x-matrix-nonce";

/// Header name for authorization.
pub const AUTHORIZATION_HEADER: &str = "authorization";

/// Authorization prefix for HMAC signatures.
pub const AUTHORIZATION_PREFIX: &str = "HMAC-SHA256 ";

/// In-memory nonce cache for replay protection.
#[derive(Debug, Default)]
pub struct NonceCache {
    entries: Mutex<HashMap<String, i64>>,
}

impl NonceCache {
    /// Create a new empty nonce cache.
    pub fn new() -> Self {
        Self::default()
    }

    /// Validate and store nonce for replay protection.
    pub fn check_and_store(
        &self,
        nonce: &str,
        timestamp: i64,
        now: i64,
        window_secs: i64,
    ) -> Result<(), MatrixError> {
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| MatrixError::Auth("nonce cache lock poisoned".to_string()))?;
        entries.retain(|_, seen_ts| now - *seen_ts <= window_secs);

        if entries.contains_key(nonce) {
            return Err(MatrixError::Auth("replay request detected".to_string()));
        }

        entries.insert(nonce.to_string(), timestamp);
        Ok(())
    }
}

/// Compute SHA256 hex digest of request body.
pub fn body_sha256_hex(body: &[u8]) -> String {
    let digest = Sha256::digest(body);
    hex_encode(&digest)
}

/// Build canonical string for signing and verification.
pub fn canonical_string(
    method: &str,
    path: &str,
    timestamp: i64,
    nonce: &str,
    body_sha256: &str,
) -> String {
    format!(
        "{}\n{}\n{}\n{}\n{}",
        method.to_uppercase(),
        path,
        timestamp,
        nonce,
        body_sha256
    )
}

/// Generate request signature from request attributes.
pub fn sign_request(
    secret: &str,
    method: &str,
    path: &str,
    timestamp: i64,
    nonce: &str,
    body: &[u8],
) -> Result<String, MatrixError> {
    let body_hash = body_sha256_hex(body);
    let signing_payload = canonical_string(method, path, timestamp, nonce, &body_hash);
    sign_payload(secret, &signing_payload)
}

/// Verify request signature with timestamp window and nonce replay checks.
#[derive(Debug)]
pub struct VerifyRequestInput<'a> {
    /// HTTP method.
    pub method: &'a str,
    /// Request path.
    pub path: &'a str,
    /// Unix timestamp from request header.
    pub timestamp: i64,
    /// Replay-protection nonce from request header.
    pub nonce: &'a str,
    /// Raw request body bytes.
    pub body: &'a [u8],
    /// Signature supplied by request header.
    pub signature: &'a str,
    /// Allowed clock skew window in seconds.
    pub window_secs: i64,
    /// Current unix timestamp.
    pub now: i64,
}

/// Verify request signature with timestamp window and nonce replay checks.
pub fn verify_request(
    secret: &str,
    input: &VerifyRequestInput<'_>,
    nonce_cache: &NonceCache,
) -> Result<(), MatrixError> {
    if (input.now - input.timestamp).abs() > input.window_secs {
        return Err(MatrixError::Auth(
            "request timestamp is outside window".to_string(),
        ));
    }

    let expected_signature = sign_request(
        secret,
        input.method,
        input.path,
        input.timestamp,
        input.nonce,
        input.body,
    )?;
    if !constant_time_eq(expected_signature.as_bytes(), input.signature.as_bytes()) {
        return Err(MatrixError::Auth("invalid signature".to_string()));
    }

    nonce_cache.check_and_store(input.nonce, input.timestamp, input.now, input.window_secs)?;

    Ok(())
}

/// Return current unix timestamp in seconds.
pub fn unix_timestamp_now() -> Result<i64, MatrixError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| MatrixError::Auth(format!("system clock error: {error}")))?;
    Ok(now.as_secs() as i64)
}

fn sign_payload(secret: &str, payload: &str) -> Result<String, MatrixError> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .map_err(|error| MatrixError::Auth(format!("failed to initialize hmac: {error}")))?;
    mac.update(payload.as_bytes());
    let bytes = mac.finalize().into_bytes();
    Ok(hex_encode(&bytes))
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }

    let mut diff = 0u8;
    for (left_byte, right_byte) in left.iter().zip(right.iter()) {
        diff |= left_byte ^ right_byte;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_verify_request_accepts_valid_signature() {
        let secret = "super-secret";
        let timestamp = 1_700_000_000;
        let nonce = "nonce-a";
        let body = br#"{"ok":true}"#;
        let signature = sign_request(
            secret,
            "POST",
            "/notify/pull-config",
            timestamp,
            nonce,
            body,
        )
        .expect("failed to sign");
        let nonce_cache = NonceCache::new();

        let result = verify_request(
            secret,
            &VerifyRequestInput {
                method: "POST",
                path: "/notify/pull-config",
                timestamp,
                nonce,
                body,
                signature: &signature,
                window_secs: 300,
                now: timestamp + 5,
            },
            &nonce_cache,
        );

        assert!(result.is_ok());
    }

    #[test]
    fn test_verify_request_rejects_expired_timestamp() {
        let secret = "super-secret";
        let timestamp = 1_700_000_000;
        let nonce = "nonce-b";
        let body = b"";
        let signature =
            sign_request(secret, "GET", "/status", timestamp, nonce, body).expect("failed to sign");
        let nonce_cache = NonceCache::new();

        let result = verify_request(
            secret,
            &VerifyRequestInput {
                method: "GET",
                path: "/status",
                timestamp,
                nonce,
                body,
                signature: &signature,
                window_secs: 300,
                now: timestamp + 600,
            },
            &nonce_cache,
        );

        assert!(
            matches!(result, Err(MatrixError::Auth(message)) if message.contains("outside window"))
        );
    }

    #[test]
    fn test_verify_request_rejects_replay_nonce() {
        let secret = "super-secret";
        let timestamp = 1_700_000_000;
        let nonce = "nonce-c";
        let body = b"";
        let signature =
            sign_request(secret, "GET", "/logs", timestamp, nonce, body).expect("failed to sign");
        let nonce_cache = NonceCache::new();

        let first = verify_request(
            secret,
            &VerifyRequestInput {
                method: "GET",
                path: "/logs",
                timestamp,
                nonce,
                body,
                signature: &signature,
                window_secs: 300,
                now: timestamp,
            },
            &nonce_cache,
        );
        assert!(first.is_ok());

        let second = verify_request(
            secret,
            &VerifyRequestInput {
                method: "GET",
                path: "/logs",
                timestamp,
                nonce,
                body,
                signature: &signature,
                window_secs: 300,
                now: timestamp + 1,
            },
            &nonce_cache,
        );
        assert!(matches!(second, Err(MatrixError::Auth(message)) if message.contains("replay")));
    }

    #[test]
    fn test_verify_request_rejects_body_tampering() {
        let secret = "super-secret";
        let timestamp = 1_700_000_000;
        let nonce = "nonce-d";
        let original_body = br#"{"msg":"original"}"#;
        let tampered_body = br#"{"msg":"tampered"}"#;
        let signature = sign_request(
            secret,
            "POST",
            "/notify/pull-config",
            timestamp,
            nonce,
            original_body,
        )
        .expect("failed to sign");
        let nonce_cache = NonceCache::new();

        let result = verify_request(
            secret,
            &VerifyRequestInput {
                method: "POST",
                path: "/notify/pull-config",
                timestamp,
                nonce,
                body: tampered_body,
                signature: &signature,
                window_secs: 300,
                now: timestamp,
            },
            &nonce_cache,
        );

        assert!(
            matches!(result, Err(MatrixError::Auth(message)) if message.contains("invalid signature"))
        );
    }

    #[test]
    fn test_verify_request_does_not_consume_nonce_on_bad_signature() {
        let secret = "super-secret";
        let timestamp = 1_700_000_000;
        let nonce = "nonce-e";
        let body = b"{}";
        let bad_signature = "deadbeef";
        let valid_signature = sign_request(
            secret,
            "POST",
            "/notify/pull-config",
            timestamp,
            nonce,
            body,
        )
        .expect("failed to sign");
        let nonce_cache = NonceCache::new();

        let first = verify_request(
            secret,
            &VerifyRequestInput {
                method: "POST",
                path: "/notify/pull-config",
                timestamp,
                nonce,
                body,
                signature: bad_signature,
                window_secs: 300,
                now: timestamp,
            },
            &nonce_cache,
        );
        assert!(
            matches!(first, Err(MatrixError::Auth(message)) if message.contains("invalid signature"))
        );

        let second = verify_request(
            secret,
            &VerifyRequestInput {
                method: "POST",
                path: "/notify/pull-config",
                timestamp,
                nonce,
                body,
                signature: &valid_signature,
                window_secs: 300,
                now: timestamp + 1,
            },
            &nonce_cache,
        );
        assert!(second.is_ok());
    }
}
