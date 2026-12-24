//! Encryption for serialized Telegram session state.
//!
//! Wire format: `VERSIONED_MAGIC || nonce (24 bytes) || ciphertext || tag (16 bytes)`.

use std::fs::OpenOptions;
use std::hash::{Hash, Hasher};
use std::io;

use chacha20poly1305::{
    aead::{Aead, Generate, KeyInit, Payload},
    Key, XChaCha20Poly1305, XNonce,
};
use keyring::Entry;
use zeroize::Zeroize;

pub const VERSIONED_MAGIC: &[u8; 5] = b"TGRS\x01";

const KEY_LEN: usize = 32;
const NONCE_LEN: usize = 24;
const TAG_LEN: usize = 16;
const HEADER_LEN: usize = VERSIONED_MAGIC.len() + NONCE_LEN;
const KEYRING_SERVICE: &str = "telegram-rs";

pub struct SessionCipher {
    key: [u8; KEY_LEN],
    associated_data: Vec<u8>,
}

impl SessionCipher {
    pub fn from_key(key: [u8; KEY_LEN]) -> Self {
        Self::with_associated_data(key, VERSIONED_MAGIC.to_vec())
    }

    pub fn load_or_create(account_id: &str) -> io::Result<Self> {
        let entry = Entry::new(KEYRING_SERVICE, account_id).map_err(io::Error::other)?;
        // Keyring backends do not provide atomic create-if-absent. Serialize
        // first use across processes so two successful writes cannot leave
        // each process holding a different encryption key.
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        account_id.hash(&mut hasher);
        let lock_path = std::env::temp_dir().join(format!(
            "telegram-rs-session-keyring-{:016x}.lock",
            hasher.finish()
        ));
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        std::fs::File::lock(&lock)?;
        let key = match entry.get_secret() {
            Ok(secret) => secret.try_into().map_err(|_| {
                invalid_data("stored Telegram session key has an invalid length")
            })?,
            Err(keyring::Error::NoEntry) => {
                let mut key = <[u8; KEY_LEN]>::try_generate().map_err(io::Error::other)?;
                if let Err(error) = entry.set_secret(&key) {
                    key.zeroize();
                    return Err(io::Error::other(error));
                }
                key
            }
            Err(error) => return Err(io::Error::other(error)),
        };

        let mut associated_data = Vec::with_capacity(VERSIONED_MAGIC.len() + account_id.len());
        associated_data.extend_from_slice(VERSIONED_MAGIC);
        associated_data.extend_from_slice(account_id.as_bytes());
        Ok(Self::with_associated_data(key, associated_data))
    }

    pub fn seal(&self, plaintext: &[u8]) -> io::Result<Vec<u8>> {
        let key = Key::try_from(&self.key[..]).map_err(|_| invalid_data("invalid session key"))?;
        let cipher = XChaCha20Poly1305::new(&key);
        let nonce = XNonce::try_generate().map_err(io::Error::other)?;
        let ciphertext = cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: plaintext,
                    aad: &self.associated_data,
                },
            )
            .map_err(|_| io::Error::other("failed to encrypt Telegram session"))?;

        let mut sealed = Vec::with_capacity(HEADER_LEN + ciphertext.len());
        sealed.extend_from_slice(VERSIONED_MAGIC);
        sealed.extend_from_slice(&nonce);
        sealed.extend_from_slice(&ciphertext);
        Ok(sealed)
    }

    pub fn open(&self, sealed: &[u8]) -> io::Result<Vec<u8>> {
        if sealed.len() < HEADER_LEN + TAG_LEN || !sealed.starts_with(VERSIONED_MAGIC) {
            return Err(invalid_data("invalid or truncated Telegram session format"));
        }

        let key = Key::try_from(&self.key[..]).map_err(|_| invalid_data("invalid session key"))?;
        let cipher = XChaCha20Poly1305::new(&key);
        let nonce = XNonce::try_from(&sealed[VERSIONED_MAGIC.len()..HEADER_LEN])
            .map_err(|_| invalid_data("invalid Telegram session nonce"))?;
        cipher
            .decrypt(
                &nonce,
                Payload {
                    msg: &sealed[HEADER_LEN..],
                    aad: &self.associated_data,
                },
            )
            .map_err(|_| invalid_data("Telegram session authentication failed"))
    }

    fn with_associated_data(key: [u8; KEY_LEN], associated_data: Vec<u8>) -> Self {
        Self {
            key,
            associated_data,
        }
    }
}

impl Drop for SessionCipher {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cipher() -> SessionCipher {
        SessionCipher::from_key([7_u8; KEY_LEN])
    }

    #[test]
    fn roundtrip() {
        let cipher = cipher();
        let plaintext = b"serialized telegram session";
        assert_eq!(cipher.open(&cipher.seal(plaintext).unwrap()).unwrap(), plaintext);
        assert_eq!(cipher.open(&cipher.seal(b"").unwrap()).unwrap(), b"");
    }

    #[test]
    fn wrong_key_is_rejected() {
        let sealed = cipher().seal(b"secret").unwrap();
        let other = SessionCipher::from_key([8_u8; KEY_LEN]);
        assert_eq!(other.open(&sealed).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn tampering_is_rejected() {
        let cipher = cipher();
        let mut sealed = cipher.seal(b"secret").unwrap();
        sealed[HEADER_LEN] ^= 1;
        assert!(cipher.open(&sealed).is_err());

        let mut sealed = cipher.seal(b"secret").unwrap();
        sealed[0] ^= 1;
        assert!(cipher.open(&sealed).is_err());
    }

    #[test]
    fn truncation_is_rejected_without_panicking() {
        let cipher = cipher();
        let sealed = cipher.seal(b"secret").unwrap();
        for len in 0..sealed.len() {
            assert!(cipher.open(&sealed[..len]).is_err());
        }
    }

    #[test]
    fn seals_use_unique_nonces() {
        let cipher = cipher();
        let first = cipher.seal(b"same plaintext").unwrap();
        let second = cipher.seal(b"same plaintext").unwrap();
        assert_ne!(
            &first[VERSIONED_MAGIC.len()..HEADER_LEN],
            &second[VERSIONED_MAGIC.len()..HEADER_LEN]
        );
        assert_ne!(first, second);
    }

    #[test]
    fn account_binding_is_authenticated() {
        let a = SessionCipher::with_associated_data([9_u8; KEY_LEN], b"TGRS\x01a".to_vec());
        let b = SessionCipher::with_associated_data([9_u8; KEY_LEN], b"TGRS\x01b".to_vec());
        assert!(b.open(&a.seal(b"secret").unwrap()).is_err());
    }
}
