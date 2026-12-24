//! Small filesystem helpers for private data and crash-safe file replacement.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use chacha20poly1305::aead::Generate;

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};

/// Creates `path` and any missing parents, restricting newly created directories
/// and `path` itself to the current user on Unix.
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true).mode(0o700).create(path)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
    }

    #[cfg(not(unix))]
    {
        // Windows access is governed by the user's profile ACLs.
        fs::create_dir_all(path)
    }
}

/// Creates a new file for streamed writes. Existing files are never truncated.
pub fn create_private_file(path: &Path) -> io::Result<File> {
    private_open_options().open(path)
}

/// Corrects an existing file's permissions to owner read/write only on Unix.
pub fn correct_private_file_permissions(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
    }

    #[cfg(not(unix))]
    {
        // Opening verifies that the path names a readable file; access control
        // itself remains with the Windows user-profile ACLs.
        File::open(path).map(|_| ())
    }
}

/// A private temporary sibling which atomically replaces its destination on
/// commit. Dropping it before commit removes the partial file.
pub struct AtomicFile {
    file: File,
    temp_path: PathBuf,
    destination: PathBuf,
    committed: bool,
}

impl AtomicFile {
    pub fn new(destination: &Path) -> io::Result<Self> {
        let file_name = destination.file_name().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "destination has no file name")
        })?;
        let parent = destination.parent().unwrap_or_else(|| Path::new("."));
        let mut last_collision = None;

        for _ in 0..128 {
            let mut temp_name = file_name.to_os_string();
            temp_name.push(format!(".{:032x}.tmp", random_suffix()?));
            let temp_path = parent.join(temp_name);
            match private_open_options().open(&temp_path) {
                Ok(file) => {
                    return Ok(Self {
                        file,
                        temp_path,
                        destination: destination.to_path_buf(),
                        committed: false,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    last_collision = Some(error);
                }
                Err(error) => return Err(error),
            }
        }

        Err(last_collision.unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "could not allocate a unique temporary file",
            )
        }))
    }

    pub fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.file.write_all(bytes)
    }

    /// Temporary sibling path, for external tools that must write by name.
    pub fn path(&self) -> &Path {
        &self.temp_path
    }

    pub fn commit(mut self) -> io::Result<()> {
        self.file.sync_all()?;
        replace_file(&self.temp_path, &self.destination)?;
        sync_parent(&self.destination)?;
        self.committed = true;
        Ok(())
    }

    /// Commits to a different path after the final name becomes known.
    pub fn commit_to(mut self, destination: &Path) -> io::Result<()> {
        self.file.sync_all()?;
        replace_file(&self.temp_path, destination)?;
        sync_parent(destination)?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for AtomicFile {
    fn drop(&mut self) {
        if !self.committed {
            let _ = fs::remove_file(&self.temp_path);
        }
    }
}

/// Replaces `path` atomically, leaving an existing destination untouched if
/// writing or renaming the temporary sibling fails. The parent must exist.
pub fn atomic_write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = AtomicFile::new(path)?;
    file.write_all(bytes)?;
    file.commit()
}

/// Reads no more than the four bytes needed for common file-format magic.
pub fn read_magic_bytes(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(4);
    File::open(path)?.take(4).read_to_end(&mut bytes)?;
    Ok(bytes)
}

#[cfg(not(windows))]
fn replace_file(source: &Path, destination: &Path) -> io::Result<()> {
    fs::rename(source, destination)
}

#[cfg(windows)]
fn replace_file(source: &Path, destination: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;

    #[link(name = "kernel32")]
    extern "system" {
        fn MoveFileExW(existing: *const u16, replacement: *const u16, flags: u32) -> i32;
    }
    const MOVEFILE_REPLACE_EXISTING: u32 = 0x1;
    const MOVEFILE_WRITE_THROUGH: u32 = 0x8;

    let source: Vec<u16> = source.as_os_str().encode_wide().chain(Some(0)).collect();
    let destination: Vec<u16> = destination
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();
    // SAFETY: both buffers are NUL-terminated and remain alive for the call;
    // MoveFileExW does not retain their pointers.
    let result = unsafe {
        MoveFileExW(
            source.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn sync_parent(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(parent)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn private_open_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    options
}

fn random_suffix() -> io::Result<u128> {
    <[u8; 16]>::try_generate()
        .map(u128::from_le_bytes)
        .map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "secure-fs-{label}-{}-{}",
                std::process::id(),
                random_suffix().unwrap()
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> u32 {
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn private_directories_are_created_and_corrected() {
        let root = TestDir::new("directories");
        let nested = root.path().join("one/two");
        ensure_private_dir(&nested).unwrap();

        #[cfg(unix)]
        {
            assert_eq!(mode(&root.path().join("one")), 0o700);
            assert_eq!(mode(&nested), 0o700);
            fs::set_permissions(&nested, fs::Permissions::from_mode(0o755)).unwrap();
            ensure_private_dir(&nested).unwrap();
            assert_eq!(mode(&nested), 0o700);
        }
    }

    #[test]
    fn private_creation_makes_distinct_files_and_never_clobbers() {
        let root = TestDir::new("new-files");
        let first = root.path().join("first");
        let second = root.path().join("second");
        create_private_file(&first).unwrap().write_all(b"first").unwrap();
        create_private_file(&second).unwrap().write_all(b"second").unwrap();

        assert_eq!(fs::read(&first).unwrap(), b"first");
        assert_eq!(fs::read(&second).unwrap(), b"second");
        assert_eq!(
            create_private_file(&first).unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        #[cfg(unix)]
        {
            assert_eq!(mode(&first), 0o600);
            assert_eq!(mode(&second), 0o600);
        }
    }

    #[test]
    fn atomic_write_replaces_contents_and_private_permissions() {
        let root = TestDir::new("overwrite");
        let destination = root.path().join("session");
        fs::write(&destination, b"old contents").unwrap();
        atomic_write(&destination, b"new contents").unwrap();

        assert_eq!(fs::read(&destination).unwrap(), b"new contents");
        #[cfg(unix)]
        assert_eq!(mode(&destination), 0o600);
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
    }

    #[test]
    fn failures_preserve_old_files_and_require_a_parent() {
        let root = TestDir::new("errors");
        assert_eq!(
            atomic_write(&root.path().join("missing/file"), b"data")
                .unwrap_err()
                .kind(),
            ErrorKind::NotFound
        );
        assert!(create_private_file(&root.path().join("missing/file")).is_err());
        assert!(ensure_private_dir(&root.path().join("missing")).is_ok());

        let file_as_parent = root.path().join("not-a-directory");
        fs::write(&file_as_parent, b"old").unwrap();
        atomic_write(&file_as_parent.join("child"), b"new").unwrap_err();
        assert_eq!(fs::read(&file_as_parent).unwrap(), b"old");
    }

    #[test]
    fn uncommitted_atomic_files_are_removed() {
        let root = TestDir::new("partial");
        let destination = root.path().join("download");
        {
            let mut partial = AtomicFile::new(&destination).unwrap();
            partial.write_all(b"partial").unwrap();
            assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
        }
        assert!(!destination.exists());
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn magic_reads_are_limited_to_four_bytes() {
        let root = TestDir::new("magic");
        let path = root.path().join("media");
        fs::write(&path, b"OggS and more").unwrap();
        assert_eq!(read_magic_bytes(&path).unwrap(), b"OggS");

        fs::write(&path, b"ID").unwrap();
        assert_eq!(read_magic_bytes(&path).unwrap(), b"ID");
        assert_eq!(
            read_magic_bytes(&root.path().join("absent"))
                .unwrap_err()
                .kind(),
            ErrorKind::NotFound
        );
    }
}
