//! At-rest sealing of stored credential material (AES-256-GCM).
//!
//! Every secret the store persists (a grant's values, an app snapshot,
//! a pending consent's app + PKCE verifier, a subscription's echo
//! token) is sealed before it lands in Postgres and opened right after
//! it is read, so a database dump alone carries no usable credential.
//! Non-secret row data (service names, scopes, value NAMES, a public
//! client id) stays plain so queries keep working on it.
//!
//! The key comes from `CREDENTIAL_ENCRYPTION_KEY` (base64, exactly 32
//! bytes), and every install has its own: a local install's is made at
//! its first start and kept in its secrets file (`weft daemon which`
//! prints the path), a cloud install's by its Terraform. A missing or
//! malformed key is a panic at first use: there is no key to fall back
//! on, and silently sealing under a wrong one would strand every
//! credential.
//!
//! Sealed format: base64(nonce || ciphertext), 12-byte nonce, random
//! per seal. There is no key rotation: changing the key strands every
//! sealed row, so rotate by reconnecting. The one carry there is, from
//! the key older local installs shared to the install's own, is
//! `crate::own_key`.

use aes_gcm::aead::{Aead, Generate, KeyInit, Nonce};
use aes_gcm::Aes256Gcm;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;

const NONCE_SIZE: usize = 12;

pub use weft_core::sealing_key::KEY_ENV;
use weft_core::sealing_key::OLDER_INSTALLS_SHARED as KEY_OLDER_INSTALLS_SHARED;

/// A key stored credential material is sealed under.
pub struct SealingKey(Aes256Gcm);

/// Why a sealed text did not open under a key.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NotOpened {
    /// It is not sealed text at all (not base64, or too short to carry
    /// a nonce).
    Malformed(String),
    /// It was sealed under another key, or changed since.
    AnotherKey,
}

impl SealingKey {
    /// The key `base64` spells: exactly 32 bytes, and never the one in
    /// the public source (`weft_core::sealing_key::parse`, the check the
    /// local install's start makes too).
    pub fn from_base64(base64: &str) -> anyhow::Result<Self> {
        Ok(Self::from_bytes(&weft_core::sealing_key::parse(base64).map_err(anyhow::Error::msg)?))
    }

    fn from_bytes(key: &[u8; 32]) -> Self {
        Self(Aes256Gcm::new_from_slice(key).expect("a 32-byte key always fits AES-256"))
    }

    /// The key older local installs shared (`weft_core::sealing_key::OLDER_INSTALLS_SHARED`),
    /// for the carry that opens what they sealed.
    pub fn older_installs_shared() -> Self {
        Self::from_bytes(KEY_OLDER_INSTALLS_SHARED)
    }

    pub(crate) fn seal_bytes(&self, plain: &[u8]) -> String {
        let nonce = Nonce::<Aes256Gcm>::generate();
        let ct = self.0.encrypt(&nonce, plain).expect("AES-GCM encryption cannot fail");
        let mut combined = Vec::with_capacity(NONCE_SIZE + ct.len());
        combined.extend_from_slice(&nonce);
        combined.extend_from_slice(&ct);
        BASE64.encode(combined)
    }

    pub(crate) fn open_bytes(&self, sealed: &str) -> Result<Vec<u8>, NotOpened> {
        let combined = BASE64.decode(sealed).map_err(|e| NotOpened::Malformed(format!("it is not base64: {e}")))?;
        if combined.len() < NONCE_SIZE {
            return Err(NotOpened::Malformed("it is too short to carry a nonce".into()));
        }
        let (nonce, ct) = combined.split_at(NONCE_SIZE);
        let nonce = Nonce::<Aes256Gcm>::try_from(nonce).expect("split at the nonce's size");
        self.0.decrypt(&nonce, ct).map_err(|_| NotOpened::AnotherKey)
    }

    /// Seal a JSON value under this key ([`seal_json`] under the
    /// install's own).
    pub fn seal_json(&self, v: &serde_json::Value) -> anyhow::Result<String> {
        Ok(self.seal_bytes(&serde_json::to_vec(v)?))
    }

    /// Seal a secret string under this key ([`seal_str`] under the
    /// install's own).
    pub fn seal_str(&self, s: &str) -> String {
        self.seal_bytes(s.as_bytes())
    }

    /// Open a JSON value sealed under this key. Loud on a key mismatch,
    /// naming the fix.
    pub fn open_json(&self, sealed: &str) -> anyhow::Result<serde_json::Value> {
        Ok(serde_json::from_slice(&self.open(sealed)?)?)
    }

    /// Open a secret string sealed under this key.
    pub fn open_str(&self, sealed: &str) -> anyhow::Result<String> {
        Ok(String::from_utf8(self.open(sealed)?)?)
    }

    fn open(&self, sealed: &str) -> anyhow::Result<Vec<u8>> {
        self.open_bytes(sealed).map_err(|why| match why {
            NotOpened::Malformed(why) => anyhow::anyhow!("sealed credential data cannot be read: {why}"),
            NotOpened::AnotherKey => anyhow::anyhow!(
                "stored credential data does not open under this install's {KEY_ENV}, so it was sealed under \
                 another key. If the key changed, put the right one back first. Only if that key is gone for good: \
                 `{}` lists what the current key does not open and forgets it once you confirm, and then you \
                 connect the affected services again",
                weft_core::sealing_key::FORGET_COMMAND
            ),
        })
    }
}

/// The install's own key, read once from [`KEY_ENV`].
fn own() -> &'static SealingKey {
    static OWN: std::sync::OnceLock<SealingKey> = std::sync::OnceLock::new();
    OWN.get_or_init(|| match std::env::var(KEY_ENV) {
        Ok(b64) => SealingKey::from_base64(&b64).unwrap_or_else(|e| panic!("{e}")),
        // This crate's own unit tests seal with no install around them.
        #[cfg(test)]
        Err(_) => SealingKey::from_bytes(b"a key this crate's own tests use"),
        #[cfg(not(test))]
        Err(_) => panic!(
            "{KEY_ENV} is not set, so nothing can be sealed or opened. Every install has its own key: a local \
             install's is in its secrets file (`weft daemon which` prints the path; `weft daemon start` makes \
             one when it is missing), and a test run gets one from scripts/run-db-tests.sh"
        ),
    })
}

/// Seal a JSON value (a values map, an app snapshot) for storage.
pub fn seal_json(v: &serde_json::Value) -> anyhow::Result<String> {
    own().seal_json(v)
}

/// Open a sealed JSON value. Loud on a key mismatch, naming the fix.
pub fn open_json(sealed: &str) -> anyhow::Result<serde_json::Value> {
    own().open_json(sealed)
}

/// Seal a single secret string (a PKCE verifier, an echo token).
pub fn seal_str(s: &str) -> String {
    own().seal_str(s)
}

/// Open a sealed secret string.
pub fn open_str(sealed: &str) -> anyhow::Result<String> {
    own().open_str(sealed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealed_data_round_trips_and_is_not_plaintext() {
        let v = serde_json::json!({"token": "xoxb-secret", "refresh_token": "r-secret"});
        let sealed = seal_json(&v).unwrap();
        assert!(!sealed.contains("xoxb-secret"));
        assert!(!sealed.contains("token"));
        assert_eq!(open_json(&sealed).unwrap(), v);

        let sealed = seal_str("verifier-123");
        assert!(!sealed.contains("verifier"));
        assert_eq!(open_str(&sealed).unwrap(), "verifier-123");
    }

    /// What one key sealed opens under that key alone, and the reason it
    /// does not open says whether another key could.
    #[test]
    fn a_sealed_text_opens_under_its_own_key_only() {
        let own = SealingKey::from_base64(&BASE64.encode([7u8; 32])).unwrap();
        let shared = SealingKey::older_installs_shared();
        let sealed = shared.seal_str("xoxb-secret");
        assert_eq!(shared.open_bytes(&sealed).unwrap(), b"xoxb-secret");
        assert_eq!(own.open_bytes(&sealed), Err(NotOpened::AnotherKey));
        assert!(matches!(own.open_bytes("not sealed text"), Err(NotOpened::Malformed(_))));
        assert!(matches!(own.open_bytes("YWJj"), Err(NotOpened::Malformed(_))), "too short for a nonce");
    }

    #[test]
    fn a_key_is_base64_of_exactly_32_bytes() {
        assert!(SealingKey::from_base64(&BASE64.encode([1u8; 32])).is_ok());
        assert!(SealingKey::from_base64(&format!(" {}\n", BASE64.encode([1u8; 32]))).is_ok(), "as a file hands it over");
        for bad in [BASE64.encode([1u8; 31]), BASE64.encode([1u8; 33]), "not base64!".to_string(), String::new()] {
            let Err(why) = SealingKey::from_base64(&bad) else { panic!("'{bad}' is no key") };
            assert!(why.to_string().contains("exactly 32 bytes"), "{why}");
        }
        // The key in the public source is no install's own.
        let Err(why) = SealingKey::from_base64(&BASE64.encode(KEY_OLDER_INSTALLS_SHARED)) else { panic!("the public key was taken") };
        assert!(why.to_string().contains("public source"), "{why}");
    }

    #[test]
    fn every_seal_uses_a_fresh_nonce() {
        // Same plaintext, different ciphertext: a dump cannot even tell
        // two connections share a credential.
        assert_ne!(seal_str("same"), seal_str("same"));
    }

    #[test]
    fn tampered_data_refuses_to_open() {
        let sealed = seal_str("secret");
        // Flip a character in the middle of the base64 payload (the
        // last char only part-fills a byte, so flipping it can be a
        // no-op after decoding).
        let mid = sealed.len() / 2;
        let flipped = if sealed.as_bytes()[mid] == b'A' { "B" } else { "A" };
        let tampered = format!("{}{}{}", &sealed[..mid], flipped, &sealed[mid + 1..]);
        let err = open_str(&tampered).unwrap_err().to_string();
        assert!(err.contains("CREDENTIAL_ENCRYPTION_KEY"), "{err}");
    }
}
