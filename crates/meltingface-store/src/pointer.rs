//! Git LFS pointer files (spec v1).
//!
//! A pointer is a small text blob:
//!
//! ```text
//! version https://git-lfs.github.com/spec/v1
//! oid sha256:<64 hex>
//! size <decimal>
//! ```

use std::fmt;

use crate::oid::{InvalidOid, Oid};

/// Exact first line of an LFS pointer.
pub const POINTER_VERSION_LINE: &str = "version https://git-lfs.github.com/spec/v1";

/// Maximum accepted pointer size, per the LFS spec.
pub const MAX_POINTER_LEN: usize = 1024;

const OID_PREFIX: &str = "sha256:";

/// A parsed LFS pointer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LfsPointer {
    oid: Oid,
    size: u64,
}

impl LfsPointer {
    /// Build a pointer from its parts.
    pub fn new(oid: Oid, size: u64) -> Self {
        Self { oid, size }
    }

    /// Parse pointer bytes.
    ///
    /// Strict: the canonical layout emitted by [`LfsPointer`] is required, that
    /// is the version line, then `oid`, then `size`, each terminated by a bare
    /// `\n`. Carriage returns, blank lines, unknown keys and reordered keys are
    /// rejected so that every accepted pointer round-trips byte for byte.
    pub fn parse(bytes: &[u8]) -> Result<Self, PointerError> {
        if bytes.len() > MAX_POINTER_LEN {
            return Err(PointerError::TooLong);
        }
        let text = std::str::from_utf8(bytes).map_err(|_| PointerError::NotUtf8)?;
        let (version, body) = text.split_once('\n').ok_or_else(|| {
            if text == POINTER_VERSION_LINE {
                PointerError::MissingNewline
            } else {
                PointerError::BadVersion
            }
        })?;
        if version != POINTER_VERSION_LINE {
            return Err(PointerError::BadVersion);
        }
        let body = body
            .strip_suffix('\n')
            .ok_or(PointerError::MissingNewline)?;

        let mut oid = None;
        let mut size = None;
        for line in body.split('\n') {
            let (key, value) = line
                .split_once(' ')
                .ok_or_else(|| PointerError::MalformedLine(line.to_owned()))?;
            match key {
                "oid" => {
                    if oid.is_some() {
                        return Err(PointerError::DuplicateField("oid"));
                    }
                    if size.is_some() {
                        return Err(PointerError::FieldOrder);
                    }
                    let digest = value.strip_prefix(OID_PREFIX).ok_or_else(|| {
                        PointerError::InvalidField {
                            field: "oid",
                            value: value.to_owned(),
                        }
                    })?;
                    oid = Some(Oid::from_hex(digest)?);
                }
                "size" => {
                    if size.is_some() {
                        return Err(PointerError::DuplicateField("size"));
                    }
                    let invalid = || PointerError::InvalidField {
                        field: "size",
                        value: value.to_owned(),
                    };
                    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(invalid());
                    }
                    size = Some(value.parse::<u64>().map_err(|_| invalid())?);
                }
                other => return Err(PointerError::UnknownField(other.to_owned())),
            }
        }

        Ok(Self {
            oid: oid.ok_or(PointerError::MissingField("oid"))?,
            size: size.ok_or(PointerError::MissingField("size"))?,
        })
    }

    /// The sha256 oid.
    pub fn oid(&self) -> &Oid {
        &self.oid
    }

    /// Declared content size in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Canonical pointer bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl fmt::Display for LfsPointer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{POINTER_VERSION_LINE}\noid {OID_PREFIX}{}\nsize {}\n",
            self.oid, self.size
        )
    }
}

/// Cheap check used by upload paths and tree walks: does this look like a
/// pointer rather than file content?
pub fn is_pointer(bytes: &[u8]) -> bool {
    bytes.len() <= MAX_POINTER_LEN && bytes.starts_with(POINTER_VERSION_LINE.as_bytes())
}

/// Pointer parse failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PointerError {
    /// Larger than [`MAX_POINTER_LEN`].
    #[error("LFS pointer exceeds {MAX_POINTER_LEN} bytes")]
    TooLong,
    /// Not UTF-8.
    #[error("LFS pointer is not valid UTF-8")]
    NotUtf8,
    /// First line missing or wrong.
    #[error("unsupported or missing LFS pointer version line")]
    BadVersion,
    /// Pointer does not end with a newline.
    #[error("LFS pointer must end with a newline")]
    MissingNewline,
    /// Keys are not in the canonical `oid`, `size` order.
    #[error("LFS pointer keys must appear in the order oid, size")]
    FieldOrder,
    /// Required field absent.
    #[error("missing LFS pointer field {0:?}")]
    MissingField(&'static str),
    /// Field repeated.
    #[error("duplicate LFS pointer field {0:?}")]
    DuplicateField(&'static str),
    /// Field value invalid.
    #[error("invalid LFS pointer {field} value {value:?}")]
    InvalidField {
        /// Field name.
        field: &'static str,
        /// Offending value.
        value: String,
    },
    /// Line without `key value` shape.
    #[error("malformed LFS pointer line {0:?}")]
    MalformedLine(String),
    /// Unknown key.
    #[error("unrecognised LFS pointer field {0:?}")]
    UnknownField(String),
    /// Invalid digest.
    #[error(transparent)]
    InvalidOid(#[from] InvalidOid),
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn sample() -> (&'static str, u64) {
        (
            "8f0b5be5e0f9c1f2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8091a",
            123456789,
        )
    }

    #[test]
    fn roundtrip() {
        let (hex, size) = sample();
        let oid = Oid::from_hex(hex).expect("oid");
        let pointer = LfsPointer::new(oid.clone(), size);
        let bytes = pointer.to_bytes();
        assert_eq!(
            String::from_utf8(bytes.clone()).expect("utf8"),
            format!("version https://git-lfs.github.com/spec/v1\noid sha256:{hex}\nsize {size}\n")
        );
        assert_eq!(LfsPointer::parse(&bytes).expect("parse"), pointer);
        assert!(is_pointer(&bytes));
    }

    #[test]
    fn rejects_oversized() {
        let mut bytes = format!(
            "{POINTER_VERSION_LINE}\noid sha256:{}\nsize 1\n",
            "a".repeat(64)
        )
        .into_bytes();
        bytes.extend(std::iter::repeat_n(b'\n', MAX_POINTER_LEN));
        assert!(bytes.len() > MAX_POINTER_LEN);
        assert!(matches!(
            LfsPointer::parse(&bytes),
            Err(PointerError::TooLong)
        ));
        assert!(!is_pointer(&bytes));
    }

    #[test]
    fn rejects_missing_and_bad_fields() {
        let hex = "a".repeat(64);
        let cases = [
            (
                POINTER_VERSION_LINE.to_owned(),
                PointerError::MissingNewline,
            ),
            (
                format!("{POINTER_VERSION_LINE}\nsize 1\n"),
                PointerError::MissingField("oid"),
            ),
            (
                format!("version https://example.com/spec/v9\noid sha256:{hex}\nsize 1\n"),
                PointerError::BadVersion,
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid md5:{hex}\nsize 1\n"),
                PointerError::InvalidField {
                    field: "oid",
                    value: format!("md5:{hex}"),
                },
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:zz\nsize 1\n"),
                PointerError::InvalidOid(InvalidOid("zz".to_owned())),
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\nsize -1\n"),
                PointerError::InvalidField {
                    field: "size",
                    value: "-1".to_owned(),
                },
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\nsize 1\nsize 2\n"),
                PointerError::DuplicateField("size"),
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\nsize 1\nextra 2\n"),
                PointerError::UnknownField("extra".to_owned()),
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\nsize 1\nnokeyvalue\n"),
                PointerError::MalformedLine("nokeyvalue".to_owned()),
            ),
            ("not a pointer".to_owned(), PointerError::BadVersion),
            (
                POINTER_VERSION_LINE.to_owned(),
                PointerError::MissingNewline,
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\nsize 1"),
                PointerError::MissingNewline,
            ),
            (
                format!("{POINTER_VERSION_LINE}\r\noid sha256:{hex}\nsize 1\n"),
                PointerError::BadVersion,
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\r\nsize 1\n"),
                PointerError::InvalidOid(InvalidOid(format!("{hex}\r"))),
            ),
            (
                format!("{POINTER_VERSION_LINE}\nsize 1\noid sha256:{hex}\n"),
                PointerError::FieldOrder,
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\n\nsize 1\n"),
                PointerError::MalformedLine(String::new()),
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\nsize 1\n\n"),
                PointerError::MalformedLine(String::new()),
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\nsize +1\n"),
                PointerError::InvalidField {
                    field: "size",
                    value: "+1".to_owned(),
                },
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\nsize 99999999999999999999\n"),
                PointerError::InvalidField {
                    field: "size",
                    value: "99999999999999999999".to_owned(),
                },
            ),
            (
                format!(
                    "{POINTER_VERSION_LINE}\noid sha256:{}\nsize 1\n",
                    hex.to_uppercase()
                ),
                PointerError::InvalidOid(InvalidOid(hex.to_uppercase())),
            ),
            (
                format!("{POINTER_VERSION_LINE}\noid sha256:{hex}\nsize 1\noid sha256:{hex}\n"),
                PointerError::DuplicateField("oid"),
            ),
        ];
        for (bytes, expected) in cases {
            assert_eq!(
                LfsPointer::parse(bytes.as_bytes()),
                Err(expected),
                "{}",
                String::from_utf8_lossy(bytes.as_bytes())
            );
        }
    }

    #[test]
    fn rejects_non_utf8() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(POINTER_VERSION_LINE.as_bytes());
        bytes.extend_from_slice(b"\noid \xff\n");
        assert_eq!(LfsPointer::parse(&bytes), Err(PointerError::NotUtf8));
    }

    #[test]
    fn is_pointer_boundaries() {
        assert!(!is_pointer(b""));
        assert!(!is_pointer(b"hello world"));
        assert!(is_pointer(POINTER_VERSION_LINE.as_bytes()));
        assert!(!is_pointer(&vec![b'a'; MAX_POINTER_LEN + 1]));
    }

    proptest! {
        #[test]
        fn roundtrip_arbitrary(
            digest in prop::collection::vec(any::<u8>(), 32..=32),
            size in 0u64..=u64::MAX,
        ) {
            let raw: [u8; 32] = digest.try_into().expect("32 bytes");
            let oid = Oid::from_bytes(&raw).expect("valid digest");
            let pointer = LfsPointer::new(oid, size);
            let encoded = pointer.to_bytes();
            prop_assert!(encoded.len() <= MAX_POINTER_LEN);
            prop_assert!(is_pointer(&encoded));
            let decoded = LfsPointer::parse(&encoded).expect("parse emitted pointer");
            prop_assert_eq!(decoded, pointer);
        }
    }
}
