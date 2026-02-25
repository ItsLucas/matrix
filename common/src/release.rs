use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::MatrixError;

type HmacSha256 = Hmac<Sha256>;

/// Signed release manifest used by updater workflows.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ReleaseManifest {
    /// Target release version.
    pub version: String,
    /// Target architecture (for example: x86_64 or aarch64).
    pub arch: String,
    /// Download URL for release artifact.
    pub url: String,
    /// SHA256 hex digest for artifact bytes.
    pub sha256: String,
    /// HMAC-SHA256 signature over canonical manifest payload.
    pub signature: String,
    /// Optional minimum agent version required to apply update.
    pub min_agent_version: Option<String>,
}

/// Parse release manifest from JSON text.
pub fn parse_release_manifest_json(input: &str) -> Result<ReleaseManifest, MatrixError> {
    serde_json::from_str(input)
        .map_err(|error| MatrixError::Serialization(format!("invalid release manifest: {error}")))
}

/// Build canonical payload string for manifest signature checks.
pub fn canonical_manifest_payload(manifest: &ReleaseManifest) -> String {
    format!(
        "{}\n{}\n{}\n{}\n{}",
        manifest.version,
        manifest.arch,
        manifest.url,
        manifest.sha256,
        manifest.min_agent_version.as_deref().unwrap_or_default()
    )
}

/// Sign release manifest payload using HMAC-SHA256.
pub fn sign_release_manifest(
    manifest: &ReleaseManifest,
    secret: &str,
) -> Result<String, MatrixError> {
    sign_payload(secret, &canonical_manifest_payload(manifest))
}

/// Verify release manifest signature using HMAC-SHA256.
pub fn verify_release_manifest(
    manifest: &ReleaseManifest,
    secret: &str,
) -> Result<(), MatrixError> {
    let expected = sign_release_manifest(manifest, secret)?;
    if !constant_time_eq(expected.as_bytes(), manifest.signature.as_bytes()) {
        return Err(MatrixError::Auth(
            "release manifest signature verification failed".to_string(),
        ));
    }
    Ok(())
}

/// Verify artifact bytes match expected SHA256 hex digest.
pub fn verify_artifact_sha256(bytes: &[u8], expected_sha256: &str) -> Result<(), MatrixError> {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let actual = hex_encode(&digest);
    if actual != expected_sha256 {
        return Err(MatrixError::Serialization(format!(
            "artifact checksum mismatch: expected {expected_sha256}, got {actual}"
        )));
    }
    Ok(())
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

    fn sample_manifest() -> ReleaseManifest {
        ReleaseManifest {
            version: "0.2.0".to_string(),
            arch: "x86_64".to_string(),
            url: "https://example.invalid/matrix-agent-0.2.0-x86_64.tar.gz".to_string(),
            sha256: "6f79063f4516d66f5f6f81f07f0f839f1f5f429640955c1b6dd7b38714f530f4".to_string(),
            signature: String::new(),
            min_agent_version: Some("0.1.0".to_string()),
        }
    }

    #[test]
    fn test_verify_manifest_signature_success() {
        let mut manifest = sample_manifest();
        manifest.signature = sign_release_manifest(&manifest, "test-secret").expect("sign");
        verify_release_manifest(&manifest, "test-secret").expect("verify should pass");
    }

    #[test]
    fn test_verify_manifest_signature_failure() {
        let mut manifest = sample_manifest();
        manifest.signature = sign_release_manifest(&manifest, "secret-a").expect("sign");
        let error = verify_release_manifest(&manifest, "secret-b").expect_err("must fail");
        assert!(error.to_string().contains("signature verification failed"));
    }

    #[test]
    fn test_verify_artifact_sha256() {
        let bytes = b"matrix";
        let digest = "6e00cd562cc2d88e238dfb81d9439de7ec843ee9d0c9879d549cb1436786f975";
        verify_artifact_sha256(bytes, digest).expect("digest should match");
    }

    #[test]
    fn test_parse_release_manifest_json() {
        let manifest = sample_manifest();
        let text = serde_json::to_string(&manifest).expect("serialize");
        let parsed = parse_release_manifest_json(&text).expect("parse");
        assert_eq!(parsed.version, "0.2.0");
        assert_eq!(parsed.arch, "x86_64");
    }
}
