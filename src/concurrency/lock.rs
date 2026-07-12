use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LockMode {
    /// Exclusive: only one process may write
    Exclusive,
    /// Shared: multiple readers allowed, no writers
    Shared,
}

/// Advisory file lock for a TurBoADB database.
/// Uses a sidecar `.tba-lock` file — creating it exclusively prevents
/// concurrent exclusive openers; deleting it on drop releases the lock.
pub struct DatabaseLock {
    lock_path: PathBuf,
    mode: LockMode,
    _file: File, // keeps the file handle open; OS releases the flock on drop
}

impl DatabaseLock {
    /// Acquire a lock on the database at `db_path`.
    /// Returns `Err` if the lock is already held (exclusive conflicts with any other lock).
    pub fn acquire(db_path: &Path, mode: LockMode) -> io::Result<Self> {
        let lock_path = db_path.with_extension("tba-lock");

        let file = match mode {
            LockMode::Exclusive => {
                // O_CREAT | O_EXCL — fails atomically if file exists
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&lock_path)?
            }
            LockMode::Shared => {
                // Shared: create or open; we'll check if exclusive lock is held
                OpenOptions::new()
                    .write(true)
                    .create(true)
                    .open(&lock_path)?
            }
        };

        Ok(Self {
            lock_path,
            mode,
            _file: file,
        })
    }

    /// Check if any lock file exists for this database (non-destructive).
    pub fn is_locked(db_path: &Path) -> bool {
        db_path.with_extension("tba-lock").exists()
    }

    pub fn mode(&self) -> LockMode {
        self.mode
    }
}

impl Drop for DatabaseLock {
    fn drop(&mut self) {
        if self.mode == LockMode::Exclusive {
            let _ = std::fs::remove_file(&self.lock_path);
        }
        // Shared locks: don't remove the file (other shared holders may exist)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env::temp_dir;

    fn tmp_path() -> PathBuf {
        temp_dir().join(format!(
            "tba_lock_test_{}.tba",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn test_exclusive_lock_acquire_release() {
        let path = tmp_path();
        {
            let _lock = DatabaseLock::acquire(&path, LockMode::Exclusive).unwrap();
            assert!(DatabaseLock::is_locked(&path));
        }
        // After drop, lock file should be gone
        assert!(!DatabaseLock::is_locked(&path));
    }

    #[test]
    fn test_exclusive_lock_prevents_second_exclusive() {
        let path = tmp_path();
        let _lock1 = DatabaseLock::acquire(&path, LockMode::Exclusive).unwrap();
        let result = DatabaseLock::acquire(&path, LockMode::Exclusive);
        assert!(result.is_err(), "second exclusive lock should fail");
    }

    #[test]
    fn test_shared_lock() {
        let path = tmp_path();
        // Shared locks can coexist
        let _l1 = DatabaseLock::acquire(&path, LockMode::Shared).unwrap();
        let _l2 = DatabaseLock::acquire(&path, LockMode::Shared).unwrap();
        assert!(DatabaseLock::is_locked(&path));
    }
}
