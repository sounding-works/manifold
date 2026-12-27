//! S3 source download spools live under DATA_DIR. The process that creates a
//! spool owns the bytes; Drop unlinks. A later process sweeps names whose pid
//! is dead.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static S3_SPOOL_SEQ: AtomicU64 = AtomicU64::new(0);

const LIVE_PREFIX: &str = "mfd-s3";
const LEGACY_PREFIX: &str = "skippr-s3";
const SPOOL_DIR_NAME: &str = "s3-spool";

/// Gzip (or decoded `.ungz`) object body under [`s3_spool_dir`].
#[derive(Debug)]
pub struct S3Spool {
    path: PathBuf,
}

impl S3Spool {
    pub fn create_for_key(dir: impl AsRef<Path>, key: &str) -> Self {
        Self {
            path: s3_spool_path(dir, key),
        }
    }

    pub fn from_path(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn set_decoded_path(&mut self, path: PathBuf) {
        self.path = path;
    }
}

impl Drop for S3Spool {
    fn drop(&mut self) {
        let ungz = self.path.with_extension("ungz");
        if ungz != self.path {
            let _ = fs::remove_file(&ungz);
        }
        let _ = fs::remove_file(&self.path);
    }
}

pub fn s3_spool_dir(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join(SPOOL_DIR_NAME)
}

pub fn ensure_s3_spool_dir(data_dir: impl AsRef<Path>) -> io::Result<PathBuf> {
    let dir = s3_spool_dir(data_dir);
    fs::create_dir_all(&dir)?;
    Ok(dir)
}

pub fn s3_spool_path(dir: impl AsRef<Path>, key: &str) -> PathBuf {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let seq = S3_SPOOL_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    dir.as_ref().join(format!(
        "{}-{}-{:x}-{}",
        LIVE_PREFIX,
        std::process::id(),
        hasher.finish(),
        seq
    ))
}

/// Pid in `mfd-s3-{pid}-{hash}-{seq}` or the leftover `skippr-s3-` name.
pub fn parse_s3_spool_pid(name: &str) -> Option<u32> {
    let stem = name.strip_suffix(".ungz").unwrap_or(name);
    if !stem.starts_with(LIVE_PREFIX) && !stem.starts_with(LEGACY_PREFIX) {
        return None;
    }
    let mut parts = stem.split('-');
    let _vendor = parts.next()?;
    if parts.next()? != "s3" {
        return None;
    }
    parts.next()?.parse().ok()
}

pub fn pid_is_live(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// Unlink `mfd-s3-*` / leftover `skippr-s3-*` whose pid is not a live process.
pub fn sweep_dead_s3_spools(dir: &Path) -> io::Result<u64> {
    let mut freed = 0u64;
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(pid) = parse_s3_spool_pid(name) else {
            continue;
        };
        if pid_is_live(pid) {
            continue;
        }
        let path = entry.path();
        let bytes = fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
        match fs::remove_file(&path) {
            Ok(()) => freed = freed.saturating_add(bytes),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    Ok(freed)
}

/// Live spools plus leftover `{DATA_DIR}/tmp` names from the discarded TMPDIR path.
pub fn sweep_data_dir_s3_spools(data_dir: impl AsRef<Path>) -> io::Result<u64> {
    let data_dir = data_dir.as_ref();
    let live = sweep_dead_s3_spools(&s3_spool_dir(data_dir))?;
    let leftover_tmp = sweep_dead_s3_spools(&data_dir.join("tmp"))?;
    Ok(live.saturating_add(leftover_tmp))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn unique_dir() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn spool_paths_are_under_data_dir_not_process_temp() {
        let data = unique_dir();
        let dir = s3_spool_dir(data.path());
        let path = s3_spool_path(&dir, "device.json.gz");
        assert_eq!(path.parent(), Some(dir.as_path()));
        assert!(path.starts_with(data.path()));
        let prod = include_str!("s3_spool.rs")
            .split("#[cfg(test)]")
            .next()
            .expect("production source");
        assert!(prod.contains("s3_spool_dir"));
        assert!(
            !prod.contains("std::env::temp_dir()"),
            "S3 spools must not use process temp (root /tmp)"
        );
    }

    #[test]
    fn spool_drop_unlinks_gzip_and_ungz() {
        let tmp = unique_dir();
        let gzip = tmp.path().join("mfd-s3-1-abc-0");
        let ungz = gzip.with_extension("ungz");
        fs::write(&gzip, b"gz").unwrap();
        fs::write(&ungz, b"json").unwrap();
        {
            let spool = S3Spool::from_path(gzip.clone());
            assert!(spool.path().exists());
            assert!(ungz.exists());
        }
        assert!(!gzip.exists(), "gzip leftover after Drop");
        assert!(!ungz.exists(), "ungz leftover after Drop");
    }

    #[test]
    fn parse_pid_from_live_and_legacy_names() {
        assert_eq!(parse_s3_spool_pid("mfd-s3-18865-deadbeef-3"), Some(18865));
        assert_eq!(
            parse_s3_spool_pid("mfd-s3-18865-deadbeef-3.ungz"),
            Some(18865)
        );
        assert_eq!(parse_s3_spool_pid("skippr-s3-4027-aa-1"), Some(4027));
        assert!(parse_s3_spool_pid("manifold-store-pin-1-2").is_none());
        assert!(parse_s3_spool_pid("mfd-s3-not-a-pid-1").is_none());
    }

    #[test]
    fn sweep_deletes_dead_pid_and_keeps_live() {
        let tmp = unique_dir();
        let dir = tmp.path();
        let live_pid = std::process::id();
        let dead_pid = {
            let child = Command::new("true").spawn().unwrap();
            let pid = child.id();
            let _ = child.wait_with_output();
            pid
        };
        let live = dir.join(format!("mfd-s3-{live_pid}-abc-0"));
        let dead_gz = dir.join(format!("mfd-s3-{dead_pid}-def-1"));
        let dead_ungz = dir.join(format!("mfd-s3-{dead_pid}-def-1.ungz"));
        let other = dir.join("unrelated.tmp");
        fs::write(&live, b"live").unwrap();
        fs::write(&dead_gz, b"dead-gz").unwrap();
        fs::write(&dead_ungz, vec![0u8; 32]).unwrap();
        fs::write(&other, b"keep").unwrap();

        let freed = sweep_dead_s3_spools(dir).unwrap();
        assert!(live.exists(), "live pid spool must stay");
        assert!(!dead_gz.exists(), "dead gzip must go");
        assert!(!dead_ungz.exists(), "dead ungz must go");
        assert!(other.exists(), "non-spool names stay");
        assert!(freed >= 7 + 32, "freed={freed}");
    }

    #[test]
    fn data_dir_sweep_covers_s3_spool_and_leftover_tmp() {
        let data = unique_dir();
        let dead_pid = {
            let child = Command::new("true").spawn().unwrap();
            let pid = child.id();
            let _ = child.wait_with_output();
            pid
        };
        let spool_dir = ensure_s3_spool_dir(data.path()).unwrap();
        let old_tmp = data.path().join("tmp");
        fs::create_dir_all(&old_tmp).unwrap();
        let live_spool = spool_dir.join("device.json");
        fs::write(&live_spool, b"new").unwrap();
        let dead_new = spool_dir.join(format!("mfd-s3-{dead_pid}-aa-0"));
        let dead_old = old_tmp.join(format!("mfd-s3-{dead_pid}-bb-1.ungz"));
        fs::write(&dead_new, b"dead-new").unwrap();
        fs::write(&dead_old, b"dead-old").unwrap();

        let freed = sweep_data_dir_s3_spools(data.path()).unwrap();
        assert!(live_spool.exists(), "non-spool names in s3-spool stay");
        assert!(!dead_new.exists());
        assert!(!dead_old.exists());
        assert!(freed >= 8 + 8, "freed={freed}");
    }
}
