//! The key an install seals its saved connections under, as text: its
//! variable, and the one check of a value before anything uses it. The
//! sealing itself is `weft_access_store::crypt`; the local install's
//! setup (`weft daemon reconcile`) checks a key with the same function before
//! it keeps it.

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;

/// The environment variable the install's sealing key is read from.
// SYNC: KEY_ENV <-> setup.sh (the closing line saying where a new key is), scripts/run-db-tests.sh,
//       scripts/run-e2e.sh, deploy/terraform/gcp/secrets.tf, .env.example
pub const KEY_ENV: &str = "CREDENTIAL_ENCRYPTION_KEY";

/// The key every local install without one of its own sealed under,
/// before installs made their own. It is in the public source, so it
/// protects nothing: no install takes it as its key ([`parse`]), and the
/// only code that opens with it is the carry to the install's own
/// (`weft_access_store::own_key`).
pub const OLDER_INSTALLS_SHARED: &[u8; 32] = b"weft-dev-credential-sealing-key!";

/// The one way out when the key the database was sealed under is gone
/// for good, or is being replaced on purpose: the command that forgets
/// what the install's key does not open, on a local install. Every
/// message that names it first says to put the right key back.
// SYNC: FORGET_COMMAND <-> crates/weft-cli/src/main.rs (DaemonAction::ForgetUnreadable), docs/src/connections/how-they-work.md
pub const FORGET_COMMAND: &str = "weft daemon forget-unreadable";

/// The same on the runtime's own binary, which is what
/// [`FORGET_COMMAND`] runs, and all a cloud install has.
// SYNC: RUNTIME_FORGET_COMMAND <-> crates/weft-runtime/src/main.rs (Command::ForgetUnreadable)
pub const RUNTIME_FORGET_COMMAND: &str = "weft-runtime forget-unreadable";

/// The 32 bytes `base64` spells, or why it is no key an install may seal
/// under: not base64 of exactly 32 bytes, or the key in the public
/// source.
pub fn parse(base64: &str) -> Result<[u8; 32], String> {
    let key: [u8; 32] = BASE64
        .decode(base64.trim())
        .ok()
        .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
        .ok_or_else(|| format!("{KEY_ENV} must be base64 of exactly 32 bytes; generate one with: openssl rand -base64 32"))?;
    if &key == OLDER_INSTALLS_SHARED {
        return Err(format!(
            "{KEY_ENV} is the key written in weft's public source, which protects nothing. Remove that line from \
             the install's secrets file (`weft daemon which` prints its path) and from your shell and .env, then \
             start the install again: it makes its own key and seals what is stored under it"
        ));
    }
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_base64_of_exactly_32_bytes_and_never_the_public_one() {
        assert_eq!(parse(&BASE64.encode([1u8; 32])), Ok([1u8; 32]));
        assert_eq!(parse(&format!(" {}\n", BASE64.encode([1u8; 32]))), Ok([1u8; 32]), "as a file hands it over");
        for bad in [BASE64.encode([1u8; 31]), BASE64.encode([1u8; 33]), "not base64!".to_string(), String::new()] {
            let why = parse(&bad).expect_err("no key");
            assert!(why.contains("exactly 32 bytes"), "{why}");
        }
        let why = parse(&BASE64.encode(OLDER_INSTALLS_SHARED)).expect_err("the public key was taken");
        assert!(why.contains("public source"), "{why}");
    }
}
