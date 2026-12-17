//! Access-token generation, hashing, and `Authorization` header parsing.

use base64::alphabet::STANDARD as BASE64_ALPHABET;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig};
use base64::engine::DecodePaddingMode;
use base64::Engine as _;
use rand_core::{OsRng, RngCore};
use sha2::{Digest, Sha256};

use crate::actor::Scope;

/// Required prefix of every access token.
pub const TOKEN_PREFIX: &str = "melt_";

/// Number of random bytes in a token.
pub const TOKEN_BYTES: usize = 32;

/// Fixed width of the base62 body: `ceil(256 / log2(62))`.
pub const TOKEN_ENCODED_LEN: usize = 43;

/// Standard base64 that tolerates missing padding, since hand-built `Basic`
/// headers often drop it.
const BASE64_LENIENT: GeneralPurpose = GeneralPurpose::new(
    &BASE64_ALPHABET,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Base62 alphabet (digits, upper, lower).
const BASE62_ALPHABET: &[u8; 62] =
    b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// A malformed `Authorization` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AuthHeaderError {
    /// The header is empty, has no scheme, or the scheme is unsupported.
    #[error("malformed Authorization header")]
    Malformed,
    /// Basic credentials were not valid base64-encoded UTF-8.
    #[error("invalid Basic credentials")]
    BadBasic,
}

/// Parsed credentials from an `Authorization` header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Credentials {
    /// `Authorization: Bearer <token>`.
    Bearer(String),
    /// `Authorization: Basic base64(<username>:<secret>)`.
    Basic {
        /// Git sends the username it was given; it may be `x-access-token`, the
        /// account name, or anything the client defaulted to.
        username: String,
        /// The token (normally) or a password.
        password: String,
    },
}

/// Generate a new token: `melt_` followed by the base62 form of 32 random bytes
/// (256 bits from the OS RNG), left-padded with `0` to [`TOKEN_ENCODED_LEN`]
/// characters so the length never varies.
///
/// The plaintext is shown once; only [`hash_token`] output is stored.
pub fn generate_token() -> String {
    let mut bytes = [0u8; TOKEN_BYTES];
    OsRng.fill_bytes(&mut bytes);
    let body = base62_encode(&bytes);
    format!("{TOKEN_PREFIX}{body:0>width$}", width = TOKEN_ENCODED_LEN)
}

/// sha256 of the plaintext, lowercase hex. This is what the database stores and
/// what lookups are keyed on.
pub fn hash_token(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

/// Cheap shape check for logs and reject-early paths (never a substitute for a
/// database lookup).
pub fn is_token_shaped(value: &str) -> bool {
    let Some(rest) = value.strip_prefix(TOKEN_PREFIX) else {
        return false;
    };
    !rest.is_empty() && rest.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

/// Map a stored token scope onto a [`Scope`]; unknown values are read-only.
pub fn token_scope(scope: &str) -> Scope {
    Scope::from_token_scope(scope)
}

/// Encode bytes as a base62 string, most significant digit first.
///
/// Implemented in-house so token generation pulls in no extra dependency; the
/// encoding is length-preserving-ish (~44 characters for 32 bytes), not padded.
pub fn base62_encode(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return String::new();
    }

    // Little-endian base62 digits.
    let mut digits: Vec<u8> = Vec::with_capacity(bytes.len() * 2);
    let mut chunk: Vec<u8> = bytes.to_vec();

    while !chunk.is_empty() {
        let mut remainder: u32 = 0;
        let mut quotient: Vec<u8> = Vec::with_capacity(chunk.len());
        for byte in &chunk {
            let acc = remainder * 256 + u32::from(*byte);
            let digit = acc / 62;
            remainder = acc % 62;
            // Skip leading zeros so the quotient does not grow.
            if !quotient.is_empty() || digit != 0 {
                quotient.push(digit as u8);
            }
        }
        digits.push(remainder as u8);
        chunk = quotient;
    }

    digits
        .iter()
        .rev()
        .map(|digit| BASE62_ALPHABET[*digit as usize] as char)
        .collect()
}

/// Parse an `Authorization` header value.
///
/// Schemes are matched case-insensitively, as the HTTP spec requires.
pub fn parse_authorization(value: &str) -> Result<Credentials, AuthHeaderError> {
    let value = value.trim();
    let (scheme, rest) = value.split_once(' ').ok_or(AuthHeaderError::Malformed)?;
    let rest = rest.trim();
    if rest.is_empty() {
        return Err(AuthHeaderError::Malformed);
    }

    if scheme.eq_ignore_ascii_case("bearer") {
        if rest.contains(char::is_whitespace) {
            return Err(AuthHeaderError::Malformed);
        }
        return Ok(Credentials::Bearer(rest.to_owned()));
    }

    if scheme.eq_ignore_ascii_case("basic") {
        let decoded = BASE64_LENIENT
            .decode(rest.as_bytes())
            .map_err(|_| AuthHeaderError::BadBasic)?;
        let decoded = String::from_utf8(decoded).map_err(|_| AuthHeaderError::BadBasic)?;
        let (username, password) = decoded.split_once(':').ok_or(AuthHeaderError::BadBasic)?;
        return Ok(Credentials::Basic {
            username: username.to_owned(),
            password: password.to_owned(),
        });
    }

    Err(AuthHeaderError::Malformed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;

    #[test]
    fn base62_is_big_endian_and_stable() {
        assert_eq!(base62_encode(&[]), "");
        assert_eq!(base62_encode(&[0]), "0");
        assert_eq!(base62_encode(&[1]), "1");
        assert_eq!(base62_encode(&[61]), "z");
        assert_eq!(base62_encode(&[62]), "10");
        assert_eq!(base62_encode(&[255]), "47");
    }

    #[test]
    fn tokens_are_prefixed_and_alnum() {
        let token = generate_token();
        assert!(token.starts_with(TOKEN_PREFIX), "{token}");
        assert!(is_token_shaped(&token));
        assert_eq!(token.len(), TOKEN_PREFIX.len() + TOKEN_ENCODED_LEN);
        assert_ne!(token, generate_token());
        assert!(!is_token_shaped("melt_"));
        assert!(!is_token_shaped("ghp_abc"));
        assert!(!is_token_shaped("melt_ab-cd"));
    }

    #[test]
    fn max_value_fits_the_fixed_width() {
        assert_eq!(base62_encode(&[0xff; TOKEN_BYTES]).len(), TOKEN_ENCODED_LEN);
    }

    #[test]
    fn generated_tokens_do_not_repeat() {
        let tokens: std::collections::HashSet<String> =
            (0..256).map(|_| generate_token()).collect();
        assert_eq!(tokens.len(), 256);
    }

    #[test]
    fn hashes_are_sha256_hex() {
        let hash = hash_token("melt_abc");
        assert_eq!(hash.len(), 64);
        assert!(hash.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(hash, hash_token("melt_abc"));
        assert_ne!(hash, hash_token("melt_abd"));
    }

    #[test]
    fn parses_bearer() {
        assert_eq!(
            parse_authorization("Bearer melt_abc").expect("bearer"),
            Credentials::Bearer("melt_abc".to_owned())
        );
        // Scheme is case-insensitive and surrounding space is ignored.
        assert_eq!(
            parse_authorization("  bearer   melt_abc  ").expect("bearer"),
            Credentials::Bearer("melt_abc".to_owned())
        );
        assert!(parse_authorization("Bearer").is_err());
        assert!(parse_authorization("Bearer ").is_err());
        assert!(parse_authorization("Bearer a b").is_err());
        assert!(parse_authorization("").is_err());
        assert!(parse_authorization("Digest abc").is_err());
    }

    #[test]
    fn parses_basic() {
        // base64("alice:melt_abc")
        let header = format!("Basic {}", STANDARD.encode("alice:melt_abc"));
        assert_eq!(
            parse_authorization(&header).expect("basic"),
            Credentials::Basic {
                username: "alice".to_owned(),
                password: "melt_abc".to_owned(),
            }
        );

        // A password may contain colons; only the first one separates.
        let header = format!("Basic {}", STANDARD.encode("alice:pa:ss"));
        assert_eq!(
            parse_authorization(&header).expect("basic"),
            Credentials::Basic {
                username: "alice".to_owned(),
                password: "pa:ss".to_owned(),
            }
        );

        let header = format!("Basic {}", STANDARD.encode("nocolon"));
        assert!(parse_authorization(&header).is_err());
        assert!(parse_authorization("Basic !!!notbase64").is_err());
        // Missing padding is tolerated; invalid UTF-8 and empty payloads are not.
        let unpadded = format!("Basic {}", STANDARD.encode("a:b").trim_end_matches('='));
        assert!(parse_authorization(&unpadded).is_ok());
        assert!(parse_authorization("Basic").is_err());
        assert!(
            parse_authorization(&format!("Basic {}", STANDARD.encode([0xff, b':', 0xfe]))).is_err()
        );
        // Empty username (`:token`) is valid.
        assert_eq!(
            parse_authorization(&format!("Basic {}", STANDARD.encode(":melt_x"))).expect("basic"),
            Credentials::Basic {
                username: String::new(),
                password: "melt_x".to_owned()
            }
        );
    }

    #[test]
    fn token_scope_mapping() {
        assert_eq!(token_scope("read"), Scope::Read);
        assert_eq!(token_scope("write"), Scope::Write);
        assert_eq!(token_scope("admin"), Scope::Read);
        assert_eq!(token_scope(""), Scope::Read);
    }
}
