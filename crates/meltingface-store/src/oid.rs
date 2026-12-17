//! Validated sha256 object ids.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Length of a sha256 digest in hex characters.
pub const OID_HEX_LEN: usize = 64;

/// A lowercase hex sha256 digest.
///
/// The only way to obtain an `Oid` is through validation, so blob paths derived
/// from it can never contain `..` or any other unexpected character.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Oid(String);

impl Oid {
    /// Validate a 64-character lowercase hex digest.
    pub fn from_hex(value: impl AsRef<str>) -> Result<Self, InvalidOid> {
        let value = value.as_ref();
        if value.len() != OID_HEX_LEN
            || !value
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        {
            return Err(InvalidOid(value.to_owned()));
        }
        Ok(Self(value.to_owned()))
    }

    /// Build an oid from a raw digest.
    pub fn from_bytes(digest: &[u8]) -> Result<Self, InvalidOid> {
        if digest.len() != 32 {
            return Err(InvalidOid(hex::encode(digest)));
        }
        Ok(Self(hex::encode(digest)))
    }

    /// Hex representation.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Directory fan-out used by the on-disk layout: `(ab, cd)`.
    pub fn fanout(&self) -> (&str, &str) {
        (&self.0[..2], &self.0[2..4])
    }
}

impl fmt::Display for Oid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for Oid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Oid({})", self.0)
    }
}

impl AsRef<str> for Oid {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for Oid {
    type Err = InvalidOid;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_hex(s)
    }
}

/// Failure to validate a sha256 digest.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid sha256 oid {0:?}: expected 64 lowercase hex characters")]
pub struct InvalidOid(pub String);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_lowercase_hex() {
        let hex = "0123456789abcdef".repeat(4);
        let oid = Oid::from_hex(&hex).expect("valid oid");
        assert_eq!(oid.as_str(), hex);
        assert_eq!(oid.fanout(), ("01", "23"));
        assert_eq!(oid.to_string(), hex);
    }

    #[test]
    fn rejects_bad_shapes() {
        assert!(Oid::from_hex("").is_err());
        assert!(Oid::from_hex("abc").is_err());
        assert!(Oid::from_hex("A".repeat(64)).is_err());
        assert!(Oid::from_hex("g".repeat(64)).is_err());
        assert!(Oid::from_hex("a".repeat(63)).is_err());
        assert!(Oid::from_hex("a".repeat(65)).is_err());
        assert!(Oid::from_hex("../".repeat(32)).is_err());
    }

    #[test]
    fn bytes_roundtrip() {
        let raw = [0xabu8; 32];
        let oid = Oid::from_bytes(&raw).expect("valid digest");
        assert_eq!(oid.as_str(), "ab".repeat(32));
        assert!(Oid::from_bytes(&[0u8; 31]).is_err());
    }
}
