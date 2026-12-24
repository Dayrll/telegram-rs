//! Custom session storage: `FileSession` (implements `Session`) that holds a
//! serializable `SessionData`, persisted encrypted with an account-bound key.

use std::collections::HashMap;
use std::io;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::Mutex;

use futures_core::future::BoxFuture;
use grammers_session::types::{DcOption, PeerId, PeerInfo, UpdateState, UpdatesState};
use grammers_session::{Session, SessionData};
use serde::{Deserialize, Serialize};

use crate::secure_fs::{atomic_write, correct_private_file_permissions, ensure_private_dir};
use crate::session_crypto::{SessionCipher, VERSIONED_MAGIC};
use chacha20poly1305::aead::Generate;

// ponytail: one save lock is enough for a desktop client; shard by path if needed.
static SESSION_SAVE_LOCK: Mutex<()> = Mutex::new(());

/// Generates a nonzero, cryptographically random id for the account registry.
/// Keeping generation here avoids another direct dependency in the UI crate.
pub fn random_account_id() -> io::Result<u64> {
    loop {
        let bytes = <[u8; 8]>::try_generate().map_err(io::Error::other)?;
        let id = u64::from_le_bytes(bytes);
        if id != 0 {
            return Ok(id);
        }
    }
}

/// In-memory serializable session, driven by our own persistence.
#[derive(Default)]
pub struct FileSession {
    data: Mutex<SessionData>,
}

/// Persisted representation: `SessionData` is not serializable as-is, but all
/// of its public fields are. We serialize them through a wrapper.
#[derive(Serialize, Deserialize)]
struct PersistedSession {
    home_dc: i32,
    dc_options: HashMap<i32, DcOption>,
    peer_infos: HashMap<PeerId, PeerInfo>,
    updates_state: UpdatesState,
}

impl FileSession {
    /// A pristine session with the default known datacenters.
    pub fn new() -> Self {
        Self::default()
    }

    /// Full state (auth keys included) as a `SessionData`.
    pub fn snapshot(&self) -> SessionData {
        let d = &self.data.lock().unwrap();
        SessionData {
            home_dc: d.home_dc,
            dc_options: d.dc_options.clone(),
            peer_infos: d.peer_infos.clone(),
            updates_state: d.updates_state.clone(),
        }
    }

    /// Restores a previously saved state.
    pub fn restore(&self, data: SessionData) {
        *self.data.lock().unwrap() = data;
    }
}

impl Session for FileSession {
    type Error = std::convert::Infallible;

    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        Ok(self.data.lock().unwrap().home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            self.data.lock().unwrap().home_dc = dc_id;
            Ok(())
        })
    }

    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, Self::Error> {
        Ok(self.data.lock().unwrap().dc_options.get(&dc_id).cloned())
    }

    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), Self::Error>> {
        let dc_option = dc_option.clone();
        Box::pin(async move {
            self.data
                .lock()
                .unwrap()
                .dc_options
                .insert(dc_option.id, dc_option);
            Ok(())
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, Self::Error>> {
        Box::pin(async move { Ok(self.data.lock().unwrap().peer_infos.get(&peer).cloned()) })
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            self.data.lock().unwrap().peer_infos.insert(peer.id(), peer);
            Ok(())
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, Self::Error>> {
        Box::pin(async move { Ok(self.data.lock().unwrap().updates_state.clone()) })
    }

    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.data.lock().unwrap();
            match update {
                UpdateState::All(updates_state) => data.updates_state = updates_state,
                UpdateState::Primary { pts, date, seq } => {
                    data.updates_state.pts = pts;
                    data.updates_state.date = date;
                    data.updates_state.seq = seq;
                }
                UpdateState::Secondary { qts } => {
                    data.updates_state.qts = qts;
                }
                UpdateState::Channel { id, pts } => {
                    data.updates_state
                        .channels
                        .retain(|c| c.id != id);
                    data.updates_state
                        .channels
                        .push(grammers_session::types::ChannelState { id, pts });
                }
            }
            Ok(())
        })
    }
}

fn snapshot(session: &FileSession) -> PersistedSession {
    let snap = session.snapshot();
    PersistedSession {
        home_dc: snap.home_dc,
        dc_options: snap.dc_options,
        peer_infos: snap.peer_infos,
        updates_state: snap.updates_state,
    }
}

fn restore(persisted: PersistedSession) -> FileSession {
    let session = FileSession::new();
    session.restore(SessionData {
        home_dc: persisted.home_dc,
        dc_options: persisted.dc_options,
        peer_infos: persisted.peer_infos,
        updates_state: persisted.updates_state,
    });
    session
}

fn session_parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn save_with_cipher(
    session: &FileSession,
    path: &Path,
    cipher: &SessionCipher,
) -> io::Result<()> {
    let _save_guard = SESSION_SAVE_LOCK.lock().unwrap();
    ensure_private_dir(session_parent(path))?;
    // Serialize snapshot and replacement together so an older snapshot cannot
    // finish after and overwrite a newer concurrent save.
    let plaintext = bincode::serialize(&snapshot(session)).map_err(io::Error::other)?;
    atomic_write(path, &cipher.seal(&plaintext)?)
}

fn load_with_cipher(path: &Path, cipher: &SessionCipher) -> io::Result<Option<FileSession>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let encrypted = bytes.starts_with(VERSIONED_MAGIC);
    let plaintext = if encrypted {
        cipher.open(&bytes)?
    } else {
        bytes
    };
    let persisted = bincode::deserialize(&plaintext)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let session = restore(persisted);
    if !encrypted {
        // Replace legacy plaintext before returning the session to any caller.
        save_with_cipher(&session, path, cipher)?;
    }
    Ok(Some(session))
}

/// Loads and decrypts an account session. Absence returns `Ok(None)`; malformed
/// data, authentication failures and keyring failures are reported to the caller.
pub fn load_secure(path: &Path, account_id: &str) -> io::Result<Option<FileSession>> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => {
            ensure_private_dir(session_parent(path))?;
            correct_private_file_permissions(path)?;
        }
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Telegram session path is not a regular file",
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    }
    let cipher = SessionCipher::load_or_create(account_id)?;
    load_with_cipher(path, &cipher)
}

/// Loads an account-bound session, accepting the pre-registry `legacy` key as
/// a one-time migration fallback. A successful fallback is re-encrypted under
/// the random account id before the session is used. Errors are never treated
/// as an absent session.
pub fn load_secure_migrated(path: &Path, account_id: &str) -> io::Result<Option<FileSession>> {
    match load_secure(path, account_id) {
        Ok(session) => Ok(session),
        Err(account_error) if account_id != "legacy" => {
            let session = load_secure(path, "legacy").map_err(|legacy_error| {
                io::Error::new(
                    legacy_error.kind(),
                    format!(
                        "account-bound decrypt failed: {account_error}; legacy decrypt failed: {legacy_error}"
                    ),
                )
            })?;
            if let Some(session) = &session {
                save_secure(session, path, account_id)?;
            }
            Ok(session)
        }
        Err(error) => Err(error),
    }
}

/// Encrypts and atomically saves an account session with private permissions.
pub fn save_secure(session: &FileSession, path: &Path, account_id: &str) -> io::Result<()> {
    let cipher = SessionCipher::load_or_create(account_id)?;
    save_with_cipher(session, path, &cipher)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "tg-session-{label}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn cipher() -> SessionCipher {
        SessionCipher::from_key([42; 32])
    }

    fn session_at(home_dc: i32) -> FileSession {
        let session = FileSession::new();
        session.restore(SessionData {
            home_dc,
            ..Default::default()
        });
        session
    }

    #[test]
    fn encrypted_roundtrip_uses_private_atomic_storage() {
        let dir = TestDir::new("roundtrip");
        let path = dir.0.join("nested/session");
        save_with_cipher(&session_at(2), &path, &cipher()).unwrap();
        assert!(std::fs::read(&path).unwrap().starts_with(VERSIONED_MAGIC));
        let loaded = load_with_cipher(&path, &cipher()).unwrap().unwrap();
        assert_eq!(loaded.home_dc_id(), Ok(2));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(
                std::fs::metadata(path.parent().unwrap())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
    }

    #[test]
    fn legacy_plaintext_is_migrated_before_returning() {
        let dir = TestDir::new("migration");
        let path = dir.0.join("session");
        let plaintext = bincode::serialize(&snapshot(&session_at(4))).unwrap();
        std::fs::write(&path, plaintext).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        }

        let loaded = load_with_cipher(&path, &cipher()).unwrap().unwrap();
        assert_eq!(loaded.home_dc_id(), Ok(4));
        assert!(std::fs::read(&path).unwrap().starts_with(VERSIONED_MAGIC));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn corrupt_sessions_are_errors_not_new_accounts() {
        let dir = TestDir::new("corrupt");
        let path = dir.0.join("session");
        std::fs::write(&path, b"not a session").unwrap();
        let error = match load_with_cipher(&path, &cipher()) {
            Err(error) => error,
            Ok(_) => panic!("a corrupt session must not load"),
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        std::fs::write(&path, cipher().seal(b"not bincode").unwrap()).unwrap();
        assert!(load_with_cipher(&path, &cipher()).is_err());
    }

    #[test]
    fn absent_session_returns_none_without_touching_the_keyring() {
        let dir = TestDir::new("absent");
        assert!(load_secure(&dir.0.join("missing"), "legacy").unwrap().is_none());
    }
}