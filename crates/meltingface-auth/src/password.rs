//! Argon2id password hashing.
//!
//! Hashes are PHC strings (`$argon2id$v=19$m=19456,t=2,p=1$...`), so the
//! parameters travel with the hash and can be tuned later without breaking
//! existing accounts.

use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::Argon2;
use rand_core::OsRng;

/// Longest password accepted, in bytes. Bounds the work an unauthenticated
/// caller can make argon2 do.
pub const MAX_PASSWORD_LEN: usize = 1024;

/// Failure to produce a hash. Verification never fails, it returns `false`.
#[derive(Debug, thiserror::Error)]
pub enum PasswordError {
    /// The hash could not be computed.
    #[error("password hashing failed: {0}")]
    Hash(String),
    /// The password exceeds [`MAX_PASSWORD_LEN`].
    #[error("password is too long")]
    TooLong,
}

/// Hash a password with argon2id and a fresh random salt.
///
/// Parameters are the argon2 crate defaults (argon2id, v19, m=19456 KiB, t=2,
/// p=1), the OWASP minimum recommendation; they are embedded in the PHC string.
pub fn hash_password(password: &str) -> Result<String, PasswordError> {
    if password.len() > MAX_PASSWORD_LEN {
        return Err(PasswordError::TooLong);
    }
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|hash| hash.to_string())
        .map_err(|err| PasswordError::Hash(err.to_string()))
}

/// Verify a password against a stored PHC string.
///
/// Any parse or verification failure returns `false`; timing differences
/// between "no such user" and "wrong password" are the caller's problem (compare
/// against a dummy hash when the user does not exist).
pub fn verify_password(password: &str, phc_hash: &str) -> bool {
    if password.len() > MAX_PASSWORD_LEN {
        return false;
    }
    let Ok(parsed) = PasswordHash::new(phc_hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let hash = hash_password("correct horse battery staple").expect("hash");
        assert!(hash.starts_with("$argon2id$"), "{hash}");
        assert!(verify_password("correct horse battery staple", &hash));
        assert!(!verify_password("wrong", &hash));
        assert!(!verify_password(
            "correct horse battery staple",
            "not a phc string"
        ));
        assert!(!verify_password("", &hash));
    }

    #[test]
    fn default_parameters_are_argon2id_owasp() {
        let hash = hash_password("x").expect("hash");
        assert!(
            hash.starts_with("$argon2id$v=19$m=19456,t=2,p=1$"),
            "{hash}"
        );
    }

    #[test]
    fn overlong_passwords_are_refused() {
        let long = "a".repeat(MAX_PASSWORD_LEN + 1);
        assert!(matches!(hash_password(&long), Err(PasswordError::TooLong)));
        let hash = hash_password("x").expect("hash");
        assert!(!verify_password(&long, &hash));
    }

    #[test]
    fn salts_differ() {
        let a = hash_password("same").expect("hash");
        let b = hash_password("same").expect("hash");
        assert_ne!(a, b, "each hash must use a fresh salt");
        assert!(verify_password("same", &a));
        assert!(verify_password("same", &b));
    }
}
