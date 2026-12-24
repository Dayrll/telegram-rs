//! On-disk multi-account registry. All paths are derived from the explicit
//! application data root; this module never consults process-global state.

use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AccountId(u64);

impl AccountId {
    pub fn get(self) -> u64 {
        self.0
    }

    pub fn parse(text: &str) -> Option<Self> {
        let id = text.trim().parse().ok()?;
        (id != 0).then_some(Self(id))
    }

    pub fn directory_name(self) -> String {
        self.0.to_string()
    }
}

impl fmt::Display for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountPaths {
    id: AccountId,
    directory: PathBuf,
}

impl AccountPaths {
    fn new(root: &Path, id: AccountId) -> Self {
        Self {
            id,
            directory: root.join("accounts").join(id.directory_name()),
        }
    }

    pub fn id(&self) -> AccountId {
        self.id
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    pub fn session(&self) -> PathBuf {
        self.directory.join("session.bin")
    }

    pub fn data(&self) -> PathBuf {
        self.directory.join("data")
    }

    pub fn last_chat(&self) -> PathBuf {
        self.directory.join("last-chat")
    }

    pub fn notifications(&self) -> PathBuf {
        self.directory.join("notifications")
    }

    pub fn emoji_recents(&self) -> PathBuf {
        self.directory.join("emoji-recents")
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountRegistry {
    active: Option<AccountId>,
    order: Vec<AccountId>,
}

impl AccountRegistry {
    /// Loads the registry, repairing an absent/stale active selection in
    /// memory. If there is no registry yet, existing legacy data is migrated.
    pub fn load(root: impl AsRef<Path>) -> io::Result<Self> {
        let root = root.as_ref();
        tg::secure_fs::ensure_private_dir(&root.join("accounts"))?;
        let _lock = lock_registry(root)?;
        Self::load_locked(root)
    }

    fn load_locked(root: &Path) -> io::Result<Self> {
        let registry_path = root.join("accounts").join("registry");
        let text = match fs::read_to_string(&registry_path) {
            Ok(text) => text,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return migrate_legacy(root);
            }
            Err(error) => return Err(error),
        };

        let mut order = Vec::new();
        for line in text.lines() {
            if let Some(id) = AccountId::parse(line) {
                if !order.contains(&id) {
                    order.push(id);
                }
            }
        }
        let active = read_active(root).or_else(|| order.first().copied());
        let active = active.filter(|id| order.contains(id)).or_else(|| order.first().copied());
        // A committed registry means migration finished; a crash may only have
        // prevented removal of its now-stale transaction marker.
        let _ = fs::remove_file(legacy_transaction_path(root));
        Ok(Self { active, order })
    }

    pub fn active(&self) -> Option<AccountId> {
        self.active
    }

    pub fn order(&self) -> &[AccountId] {
        &self.order
    }

    pub fn contains(&self, id: AccountId) -> bool {
        self.order.contains(&id)
    }

    pub fn paths(&self, root: impl AsRef<Path>, id: AccountId) -> Option<AccountPaths> {
        self.contains(id)
            .then(|| AccountPaths::new(root.as_ref(), id))
    }

    pub fn active_paths(&self, root: impl AsRef<Path>) -> Option<AccountPaths> {
        self.paths(root, self.active?)
    }

    /// Allocates and persists a new account. Its data directory is created;
    /// session and UI marker files are created later by their normal users.
    pub fn add(&mut self, root: impl AsRef<Path>) -> io::Result<AccountId> {
        let root = root.as_ref();
        tg::secure_fs::ensure_private_dir(&root.join("accounts"))?;
        let _lock = lock_registry(root)?;
        *self = Self::load_locked(root)?;
        let id = allocate_id(root, &self.order)?;
        let paths = AccountPaths::new(root, id);
        tg::secure_fs::ensure_private_dir(paths.directory())?;
        if let Err(error) = tg::secure_fs::ensure_private_dir(&paths.data()) {
            let _ = fs::remove_dir(paths.directory());
            return Err(error);
        }

        let mut next = self.clone();
        next.order.push(id);
        if next.active.is_none() {
            next.active = Some(id);
        }
        if let Err(error) = next.persist(root) {
            let _ = fs::remove_dir_all(paths.directory());
            return Err(error);
        }
        *self = next;
        Ok(id)
    }

    /// Removes an account from the registry without deleting its files. This
    /// keeps removal recoverable and prevents an I/O error from losing data.
    pub fn remove(&mut self, root: impl AsRef<Path>, id: AccountId) -> io::Result<bool> {
        let root = root.as_ref();
        tg::secure_fs::ensure_private_dir(&root.join("accounts"))?;
        let _lock = lock_registry(root)?;
        *self = Self::load_locked(root)?;
        let Some(index) = self.order.iter().position(|candidate| *candidate == id) else {
            return Ok(false);
        };
        let mut next = self.clone();
        next.order.remove(index);
        if next.active == Some(id) {
            next.active = next.order.first().copied();
        }
        next.persist(root)?;
        *self = next;
        Ok(true)
    }

    pub fn set_active(&mut self, root: impl AsRef<Path>, id: AccountId) -> io::Result<()> {
        let root = root.as_ref();
        tg::secure_fs::ensure_private_dir(&root.join("accounts"))?;
        let _lock = lock_registry(root)?;
        *self = Self::load_locked(root)?;
        if !self.contains(id) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "account is not in the registry",
            ));
        }
        if self.active == Some(id) {
            return Ok(());
        }
        write_atomic(&root.join("active-account"), format!("{id}\n").as_bytes())?;
        self.active = Some(id);
        Ok(())
    }

    fn persist(&self, root: &Path) -> io::Result<()> {
        let mut text = String::new();
        for id in &self.order {
            text.push_str(&id.to_string());
            text.push('\n');
        }
        let active = self.active.map_or_else(String::new, |id| format!("{id}\n"));
        write_atomic(&root.join("active-account"), active.as_bytes())?;
        // A stale active id is discarded on load; committing the registry first
        // could instead expose a registry whose active id was never persisted.
        write_atomic(&root.join("accounts").join("registry"), text.as_bytes())
    }
}

fn lock_registry(root: &Path) -> io::Result<fs::File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(root.join("accounts").join("registry.lock"))?;
    file.lock()?;
    Ok(file)
}

fn read_active(root: &Path) -> Option<AccountId> {
    AccountId::parse(&fs::read_to_string(root.join("active-account")).ok()?)
}

fn allocate_id(root: &Path, existing: &[AccountId]) -> io::Result<AccountId> {
    for _ in 0..128 {
        let id = AccountId(tg::session::random_account_id()?);
        if id.0 != 0
            && !existing.contains(&id)
            && !AccountPaths::new(root, id).directory().exists()
        {
            return Ok(id);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate a unique account id",
    ))
}

fn write_atomic(path: &Path, contents: &[u8]) -> io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "registry path has no parent")
    })?;
    fs::create_dir_all(parent)?;
    let name = path.file_name().and_then(|name| name.to_str()).unwrap_or("registry");

    for _ in 0..128 {
        let sequence = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let temporary = parent.join(format!(".{name}.{}.{}.tmp", std::process::id(), sequence));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = match options.open(&temporary) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        };
        let result = file
            .write_all(contents)
            .and_then(|_| file.sync_all())
            .and_then(|_| {
                drop(file);
                fs::rename(&temporary, path)
            });
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        return result;
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate a registry temporary file",
    ))
}

const LEGACY_FILES: [&str; 5] = [
    ".tg.session",
    "data",
    "last-chat",
    "notifications",
    "emoji-recents",
];
const LEGACY_TRANSACTION_FILE: &str = "legacy-migration";

fn legacy_transaction_path(root: &Path) -> PathBuf {
    root.join("accounts").join(LEGACY_TRANSACTION_FILE)
}

fn migrate_legacy(root: &Path) -> io::Result<AccountRegistry> {
    match fs::read_to_string(legacy_transaction_path(root)) {
        Ok(text) => {
            let id = AccountId::parse(&text).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid legacy migration transaction")
            })?;
            return finish_legacy_migration(root, id);
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    if !LEGACY_FILES.iter().any(|name| root.join(name).exists()) {
        return Ok(AccountRegistry::default());
    }
    tg::secure_fs::ensure_private_dir(&root.join("accounts"))?;
    let id = allocate_id(root, &[])?;
    migrate_legacy_as(root, id)
}

fn migrate_legacy_as(root: &Path, id: AccountId) -> io::Result<AccountRegistry> {
    let paths = AccountPaths::new(root, id);
    tg::secure_fs::ensure_private_dir(paths.directory())?;
    if let Err(error) = write_atomic(
        &legacy_transaction_path(root),
        format!("{}\n", id.directory_name()).as_bytes(),
    ) {
        let _ = fs::remove_dir(paths.directory());
        return Err(error);
    }
    finish_legacy_migration(root, id)
}

fn finish_legacy_migration(root: &Path, id: AccountId) -> io::Result<AccountRegistry> {
    let paths = AccountPaths::new(root, id);
    let destinations = [
        paths.session(),
        paths.data(),
        paths.last_chat(),
        paths.notifications(),
        paths.emoji_recents(),
    ];

    let result = (|| {
        for (name, destination) in LEGACY_FILES.iter().zip(&destinations) {
            let source = root.join(name);
            if !source.exists() {
                continue;
            }
            if destination.exists() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("refusing to overwrite {}", destination.display()),
                ));
            }
            fs::rename(&source, destination)?;
        }
        let registry = AccountRegistry {
            active: Some(id),
            order: vec![id],
        };
        registry.persist(root)?;
        Ok(registry)
    })();

    match result {
        Ok(registry) => {
            // Once the registry is committed the migration is durable. A stale
            // marker is harmless and is removed by the next registry load.
            let _ = fs::remove_file(legacy_transaction_path(root));
            Ok(registry)
        }
        Err(error) => {
            if let Err(rollback) = rollback_legacy_migration(root, id) {
                return Err(io::Error::new(
                    rollback.kind(),
                    format!("legacy migration failed: {error}; rollback failed: {rollback}"),
                ));
            }
            Err(error)
        }
    }
}

fn rollback_legacy_migration(root: &Path, id: AccountId) -> io::Result<()> {
    let paths = AccountPaths::new(root, id);
    let destinations = [
        paths.session(),
        paths.data(),
        paths.last_chat(),
        paths.notifications(),
        paths.emoji_recents(),
    ];
    for (name, destination) in LEGACY_FILES.iter().zip(&destinations).rev() {
        let source = root.join(name);
        if !source.exists() && destination.exists() {
            fs::rename(destination, &source)?;
        }
    }
    // Keep the empty destination and transaction so a later load retries with
    // the same account id rather than allocating a duplicate account.
    let _ = fs::remove_file(root.join("accounts").join("registry"));
    let _ = fs::remove_file(root.join("active-account"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let sequence = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "telegram-rs-accounts-{}-{}-{}-{}",
                name,
                std::process::id(),
                SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos(),
                sequence
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn fresh_registry() {
        let dir = TestDir::new("fresh");
        let registry = AccountRegistry::load(&dir.0).unwrap();
        assert_eq!(registry.active(), None);
        assert!(registry.order().is_empty());
        assert!(dir.0.join("accounts").is_dir());
    }

    #[test]
    fn stale_writers_merge_instead_of_losing_accounts() {
        let dir = TestDir::new("stale-writers");
        let mut first_writer = AccountRegistry::load(&dir.0).unwrap();
        let mut second_writer = AccountRegistry::load(&dir.0).unwrap();
        let first = first_writer.add(&dir.0).unwrap();
        let second = second_writer.add(&dir.0).unwrap();

        let loaded = AccountRegistry::load(&dir.0).unwrap();
        assert_eq!(loaded.order(), &[first, second]);
        assert_eq!(second_writer.order(), &[first, second]);
    }

    #[test]
    fn reload_preserves_order_and_active() {
        let dir = TestDir::new("reload");
        let mut registry = AccountRegistry::load(&dir.0).unwrap();
        let first = registry.add(&dir.0).unwrap();
        let second = registry.add(&dir.0).unwrap();
        registry.set_active(&dir.0, second).unwrap();

        let loaded = AccountRegistry::load(&dir.0).unwrap();
        assert_eq!(loaded.order(), &[first, second]);
        assert_eq!(loaded.active(), Some(second));
        assert!(loaded.paths(&dir.0, first).unwrap().data().is_dir());
    }

    #[test]
    fn allocated_ids_are_unique() {
        let dir = TestDir::new("unique");
        let mut registry = AccountRegistry::default();
        for _ in 0..64 {
            registry.add(&dir.0).unwrap();
        }
        let mut sorted = registry.order().to_vec();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), 64);
        assert!(sorted.iter().all(|id| id.0 != 0));
    }

    #[test]
    fn removal_falls_back_to_first_remaining_account() {
        let dir = TestDir::new("remove");
        let mut registry = AccountRegistry::default();
        let first = registry.add(&dir.0).unwrap();
        let second = registry.add(&dir.0).unwrap();
        let third = registry.add(&dir.0).unwrap();
        registry.set_active(&dir.0, second).unwrap();

        assert!(registry.remove(&dir.0, second).unwrap());
        assert_eq!(registry.active(), Some(first));
        assert_eq!(registry.order(), &[first, third]);
        assert!(!registry.remove(&dir.0, second).unwrap());
        assert!(registry.paths(&dir.0, second).is_none());
        assert!(AccountPaths::new(&dir.0, second).directory().exists());
        assert_eq!(AccountRegistry::load(&dir.0).unwrap(), registry);
    }

    #[test]
    fn corrupted_registry_skips_bad_and_duplicate_ids() {
        let dir = TestDir::new("corrupt");
        fs::create_dir(dir.0.join("accounts")).unwrap();
        fs::write(
            dir.0.join("accounts").join("registry"),
            "0\nnot-a-number\n7\n7\n18446744073709551616\n8\n",
        )
        .unwrap();
        fs::write(dir.0.join("active-account"), "999\n").unwrap();
        let registry = AccountRegistry::load(&dir.0).unwrap();
        assert_eq!(registry.order(), &[AccountId(7), AccountId(8)]);
        assert_eq!(registry.active(), Some(AccountId(7)));
    }

    #[test]
    fn legacy_migration_preserves_all_files_and_runs_once() {
        let dir = TestDir::new("legacy");
        fs::write(dir.0.join(".tg.session"), "session").unwrap();
        fs::create_dir(dir.0.join("data")).unwrap();
        fs::write(dir.0.join("data/theme-mode"), "light").unwrap();
        fs::write(dir.0.join("last-chat"), "42").unwrap();
        fs::write(dir.0.join("notifications"), "off").unwrap();
        fs::write(dir.0.join("emoji-recents"), "🎉\n👍").unwrap();

        let registry = AccountRegistry::load(&dir.0).unwrap();
        let id = registry.active().unwrap();
        let paths = registry.paths(&dir.0, id).unwrap();
        assert_eq!(fs::read_to_string(paths.session()).unwrap(), "session");
        assert_eq!(fs::read_to_string(paths.data().join("theme-mode")).unwrap(), "light");
        assert_eq!(fs::read_to_string(paths.last_chat()).unwrap(), "42");
        assert_eq!(fs::read_to_string(paths.notifications()).unwrap(), "off");
        assert_eq!(fs::read_to_string(paths.emoji_recents()).unwrap(), "🎉\n👍");
        for name in LEGACY_FILES {
            assert!(!dir.0.join(name).exists());
        }

        let reloaded = AccountRegistry::load(&dir.0).unwrap();
        assert_eq!(reloaded, registry);
    }

    #[test]
    fn legacy_migration_never_overwrites_and_rolls_back() {
        let dir = TestDir::new("no-overwrite");
        let id = AccountId(1);
        let paths = AccountPaths::new(&dir.0, id);
        fs::create_dir_all(paths.data()).unwrap();
        fs::write(paths.data().join("keep"), "existing").unwrap();
        fs::write(dir.0.join(".tg.session"), "legacy session").unwrap();
        fs::create_dir(dir.0.join("data")).unwrap();
        fs::write(dir.0.join("data/new"), "legacy").unwrap();

        assert!(migrate_legacy_as(&dir.0, id).is_err());
        assert_eq!(fs::read_to_string(paths.data().join("keep")).unwrap(), "existing");
        assert_eq!(fs::read_to_string(dir.0.join(".tg.session")).unwrap(), "legacy session");
        assert_eq!(fs::read_to_string(dir.0.join("data/new")).unwrap(), "legacy");
        assert!(!dir.0.join("accounts").join("registry").exists());
        assert!(!dir.0.join("active-account").exists());
    }

    fn prepare_legacy_crash(dir: &TestDir, id: AccountId, moved: usize) -> AccountPaths {
        fs::write(dir.0.join(".tg.session"), "session").unwrap();
        fs::create_dir(dir.0.join("data")).unwrap();
        fs::write(dir.0.join("data/theme-mode"), "light").unwrap();
        fs::write(dir.0.join("last-chat"), "42").unwrap();
        fs::write(dir.0.join("notifications"), "off").unwrap();
        fs::write(dir.0.join("emoji-recents"), "🎉\n👍").unwrap();
        let paths = AccountPaths::new(&dir.0, id);
        fs::create_dir_all(paths.directory()).unwrap();
        write_atomic(&legacy_transaction_path(&dir.0), format!("{id}\n").as_bytes()).unwrap();
        let destinations = [
            paths.session(),
            paths.data(),
            paths.last_chat(),
            paths.notifications(),
            paths.emoji_recents(),
        ];
        for (name, destination) in LEGACY_FILES.iter().zip(destinations).take(moved) {
            fs::rename(dir.0.join(name), destination).unwrap();
        }
        paths
    }

    fn assert_migrated(dir: &TestDir, id: AccountId, paths: &AccountPaths) {
        let registry = AccountRegistry::load(&dir.0).unwrap();
        assert_eq!(registry.order(), &[id]);
        assert_eq!(registry.active(), Some(id));
        assert_eq!(fs::read_to_string(paths.session()).unwrap(), "session");
        assert_eq!(fs::read_to_string(paths.data().join("theme-mode")).unwrap(), "light");
        assert_eq!(fs::read_to_string(paths.last_chat()).unwrap(), "42");
        assert_eq!(fs::read_to_string(paths.notifications()).unwrap(), "off");
        assert_eq!(fs::read_to_string(paths.emoji_recents()).unwrap(), "🎉\n👍");
        assert!(!legacy_transaction_path(&dir.0).exists());
        assert_eq!(AccountRegistry::load(&dir.0).unwrap(), registry);
    }

    #[test]
    fn legacy_migration_resumes_at_every_rename_stage() {
        for moved in 0..=LEGACY_FILES.len() {
            let dir = TestDir::new("crash-rename");
            let id = AccountId(41);
            let paths = prepare_legacy_crash(&dir, id, moved);
            assert_migrated(&dir, id, &paths);
        }
    }

    #[test]
    fn legacy_migration_resumes_after_active_and_registry_commits() {
        let after_active = TestDir::new("crash-active");
        let id = AccountId(42);
        let paths = prepare_legacy_crash(&after_active, id, LEGACY_FILES.len());
        write_atomic(&after_active.0.join("active-account"), b"42\n").unwrap();
        assert_migrated(&after_active, id, &paths);

        let after_registry = TestDir::new("crash-registry");
        let paths = prepare_legacy_crash(&after_registry, id, LEGACY_FILES.len());
        AccountRegistry {
            active: Some(id),
            order: vec![id],
        }
        .persist(&after_registry.0)
        .unwrap();
        assert!(legacy_transaction_path(&after_registry.0).exists());
        assert_migrated(&after_registry, id, &paths);
    }

    #[test]
    fn failed_resume_rolls_back_and_can_be_retried_without_a_new_account() {
        let dir = TestDir::new("crash-rollback");
        let id = AccountId(43);
        let paths = prepare_legacy_crash(&dir, id, 2);
        // The transaction and the account directory exist, but the registry
        // path is a non-empty directory, so the final rename fails after the
        // legacy files were moved and must be rolled back.
        let registry_path = dir.0.join("accounts/registry");
        fs::create_dir_all(registry_path.join("blocked")).unwrap();

        assert!(finish_legacy_migration(&dir.0, id).is_err());
        assert_eq!(fs::read_to_string(dir.0.join(".tg.session")).unwrap(), "session");
        assert_eq!(fs::read_to_string(dir.0.join("data/theme-mode")).unwrap(), "light");
        assert_eq!(fs::read_to_string(dir.0.join("last-chat")).unwrap(), "42");
        assert_eq!(fs::read_to_string(dir.0.join("notifications")).unwrap(), "off");
        assert!(!dir.0.join("active-account").exists());
        assert!(paths.directory().is_dir());
        assert!(legacy_transaction_path(&dir.0).exists());

        fs::remove_dir_all(&registry_path).unwrap();
        assert_migrated(&dir, id, &paths);
    }
}
