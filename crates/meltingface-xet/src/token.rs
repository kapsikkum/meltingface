//! Short-lived HMAC-SHA256 bearer tokens for the Xet CAS write path.
//!
//! Wire format (see `docs/xet-ingest.md` §6):
//!
//! ```text
//! mfx1.<base64url(payload JSON)>.<base64url(HMAC-SHA256(key, "mfx1.<payload>"))>
//! ```
//!
//! The payload is `{"r":<repo_uuid>,"t":<revision>,"s":"write","e":<unix exp>}`.
//! Signature comparison is constant time.

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::error::XetError;

type HmacSha256 = Hmac<Sha256>;

/// Fixed prefix of every token this server mints.
pub const XET_TOKEN_PREFIX: &str = "mfx1";

/// Response header the client reads for the CAS base URL.
pub const CAS_URL_HEADER: &str = "X-Xet-Cas-Url";
/// Response header the client reads for the bearer token.
pub const XET_ACCESS_TOKEN_HEADER: &str = "X-Xet-Access-Token";
/// Response header the client reads for the expiry (decimal unix seconds).
pub const TOKEN_EXPIRATION_HEADER: &str = "X-Xet-Token-Expiration";

/// Longest token accepted; real tokens are a few hundred bytes. Checked before
/// any decoding or HMAC work.
pub const MAX_TOKEN_LEN: usize = 4096;

/// Operation a token authorizes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum XetScope {
    /// Read access to CAS objects.
    Read,
    /// Write access: xorb and shard uploads.
    Write,
}

impl XetScope {
    /// Lowercase name used on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

impl std::fmt::Display for XetScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Claims carried by a CAS bearer token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct XetTokenClaims {
    /// Repository the token is bound to (`r`).
    #[serde(rename = "r")]
    pub repo_uuid: String,
    /// Revision or branch the upload targets (`t`); the literal `None` for PRs.
    #[serde(rename = "t")]
    pub revision: String,
    /// Authorized operation (`s`).
    #[serde(rename = "s")]
    pub scope: XetScope,
    /// Expiry, unix seconds (`e`).
    #[serde(rename = "e")]
    pub exp: u64,
}

impl XetTokenClaims {
    /// Build claims for `repo_uuid` at `revision`, valid until `exp`.
    pub fn new(
        repo_uuid: impl Into<String>,
        revision: impl Into<String>,
        scope: XetScope,
        exp: u64,
    ) -> Self {
        Self {
            repo_uuid: repo_uuid.into(),
            revision: revision.into(),
            scope,
            exp,
        }
    }

    /// Write-scoped claims, the only kind the upload path needs.
    pub fn write(repo_uuid: impl Into<String>, revision: impl Into<String>, exp: u64) -> Self {
        Self::new(repo_uuid, revision, XetScope::Write, exp)
    }

    /// Whether these claims authorize uploads.
    pub fn is_write(&self) -> bool {
        self.scope == XetScope::Write
    }

    /// Whether the token is still valid at `now` (unix seconds).
    pub fn is_live(&self, now: u64) -> bool {
        self.exp > now
    }
}

/// Body of `GET /api/{t}s/{repo}/xet-write-token/{rev}`, matching the
/// `CasJWTInfo` shape the Rust client deserializes
/// (`xet:xet_client/src/hub_client/types.rs:8-15`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct XetTokenResponse {
    /// Signed bearer token.
    pub access_token: String,
    /// Absolute CAS base URL, no trailing slash.
    pub cas_url: String,
    /// Token expiry, unix seconds.
    pub exp: u64,
}

/// A file-specific read capability. `token_id` is the exact live Hub token
/// that authorized it, or None for an anonymous public read.
#[derive(Clone, Serialize, Deserialize)]
pub struct XetReadGrant {
    pub repo_uuid: String,
    pub token_id: Option<i64>,
    pub oid: String,
    pub hash: String,
    pub size: u64,
    pub exp: u64,
    pub fetch: Option<XetFetchGrant>,
}

/// The fetch HTTP client does not send a bearer token. Its URL carries this
/// signed restriction, authorizing one exact physical range with no footer.
#[derive(Clone, Serialize, Deserialize)]
pub struct XetFetchGrant {
    pub xorb: String,
    pub start: u32,
    pub end: u32,
    pub stored_size: u64,
}

impl XetTokenResponse {
    /// The three `X-Xet-*` headers older `hf_xet` builds parse
    /// (`hub:utils/_xet.py:89-111`).
    pub fn headers(&self) -> Vec<(String, String)> {
        vec![
            (CAS_URL_HEADER.to_owned(), self.cas_url.clone()),
            (
                XET_ACCESS_TOKEN_HEADER.to_owned(),
                self.access_token.clone(),
            ),
            (TOKEN_EXPIRATION_HEADER.to_owned(), self.exp.to_string()),
        ]
    }
}

/// HMAC-SHA256 signer/verifier holding the server's 32-byte key.
#[derive(Clone)]
pub struct XetTokens {
    key: [u8; 32],
}

impl XetTokens {
    /// Wrap a raw 32-byte key.
    pub fn new(key: [u8; 32]) -> Self {
        Self { key }
    }

    /// Parse a base64 (standard or url-safe, padded or not) 32-byte key.
    pub fn from_base64(encoded: &str) -> Result<Self, XetError> {
        let trimmed = encoded.trim();
        let decoded = match STANDARD.decode(trimmed) {
            Ok(bytes) => bytes,
            Err(_) => URL_SAFE_NO_PAD.decode(trimmed).map_err(|_| {
                XetError::BadSigningKey("expected base64 for a 32-byte key".to_owned())
            })?,
        };
        let key: [u8; 32] = decoded.as_slice().try_into().map_err(|_| {
            XetError::BadSigningKey(format!("expected 32 bytes, got {} bytes", decoded.len()))
        })?;
        Ok(Self { key })
    }

    /// The raw signing key.
    pub fn key(&self) -> &[u8; 32] {
        &self.key
    }

    /// Mint a token for `claims`.
    pub fn issue(&self, claims: &XetTokenClaims) -> Result<String, XetError> {
        self.issue_payload(claims)
    }

    pub fn issue_read(&self, claims: &XetReadGrant) -> Result<String, XetError> {
        self.issue_payload(claims)
    }

    fn issue_payload(&self, claims: &impl Serialize) -> Result<String, XetError> {
        let payload =
            serde_json::to_vec(claims).map_err(|err| XetError::BadTokenPayload(err.to_string()))?;
        let encoded_payload = URL_SAFE_NO_PAD.encode(payload);
        let signing_input = format!("{XET_TOKEN_PREFIX}.{encoded_payload}");
        let signature = self.sign(signing_input.as_bytes())?;
        Ok(format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(signature)
        ))
    }

    /// Verify `token` at `now` (unix seconds) and return its claims.
    pub fn verify(&self, token: &str, now: u64) -> Result<XetTokenClaims, XetError> {
        let claims: XetTokenClaims = self.verify_payload(token)?;
        if !claims.is_live(now) {
            return Err(XetError::TokenExpired);
        }
        Ok(claims)
    }

    pub fn verify_read(&self, token: &str, now: u64) -> Result<XetReadGrant, XetError> {
        let claims: XetReadGrant = self.verify_payload(token)?;
        if claims.exp <= now {
            return Err(XetError::TokenExpired);
        }
        Ok(claims)
    }

    fn verify_payload<T: serde::de::DeserializeOwned>(&self, token: &str) -> Result<T, XetError> {
        let token = token.trim();
        if token.len() > MAX_TOKEN_LEN {
            return Err(XetError::BadToken("token too long".to_owned()));
        }
        let mut parts = token.split('.');
        let prefix = parts
            .next()
            .ok_or_else(|| XetError::BadToken("empty token".to_owned()))?;
        if prefix != XET_TOKEN_PREFIX {
            return Err(XetError::BadToken(format!(
                "unknown token prefix {prefix:?}"
            )));
        }
        let encoded_payload = parts
            .next()
            .ok_or_else(|| XetError::BadToken("missing payload".to_owned()))?;
        let encoded_signature = parts
            .next()
            .ok_or_else(|| XetError::BadToken("missing signature".to_owned()))?;
        if parts.next().is_some() {
            return Err(XetError::BadToken("trailing token segments".to_owned()));
        }

        let signature = URL_SAFE_NO_PAD
            .decode(encoded_signature)
            .map_err(|err| XetError::BadToken(format!("signature is not base64url: {err}")))?;
        let signing_input = format!("{XET_TOKEN_PREFIX}.{encoded_payload}");
        let mut mac = HmacSha256::new_from_slice(&self.key)
            .map_err(|err| XetError::BadSigningKey(err.to_string()))?;
        mac.update(signing_input.as_bytes());
        mac.verify_slice(&signature)
            .map_err(|_| XetError::BadToken("signature mismatch".to_owned()))?;

        let payload = URL_SAFE_NO_PAD
            .decode(encoded_payload)
            .map_err(|err| XetError::BadToken(format!("payload is not base64url: {err}")))?;
        serde_json::from_slice(&payload)
            .map_err(|err| XetError::BadToken(format!("invalid payload: {err}")))
    }

    /// Like [`Self::verify`], but also require the write scope.
    pub fn verify_write(&self, token: &str, now: u64) -> Result<XetTokenClaims, XetError> {
        let claims = self.verify(token, now)?;
        if !claims.is_write() {
            return Err(XetError::WrongScope {
                scope: claims.scope.as_str().to_owned(),
            });
        }
        Ok(claims)
    }

    /// Verify a write token and require that it is bound to `repo_uuid`.
    ///
    /// The repo is taken from the server's own lookup of the request, never from
    /// the request body; a token minted for another repo is rejected.
    pub fn verify_write_for_repo(
        &self,
        token: &str,
        now: u64,
        repo_uuid: &str,
    ) -> Result<XetTokenClaims, XetError> {
        let claims = self.verify_write(token, now)?;
        if claims.repo_uuid != repo_uuid {
            return Err(XetError::WrongRepo);
        }
        Ok(claims)
    }

    /// Issue `claims` and build the JSON body plus headers for the token route.
    pub fn response(
        &self,
        claims: &XetTokenClaims,
        cas_url: &str,
    ) -> Result<XetTokenResponse, XetError> {
        Ok(XetTokenResponse {
            access_token: self.issue(claims)?,
            cas_url: cas_url.to_owned(),
            exp: claims.exp,
        })
    }

    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, XetError> {
        let mut mac = HmacSha256::new_from_slice(&self.key)
            .map_err(|err| XetError::BadSigningKey(err.to_string()))?;
        mac.update(message);
        Ok(mac.finalize().into_bytes().to_vec())
    }
}

impl std::fmt::Debug for XetTokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("XetTokens { key: <redacted> }")
    }
}
