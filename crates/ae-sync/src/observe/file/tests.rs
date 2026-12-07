use super::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-file-sync-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn rotation_sync_is_opt_in_and_precedes_history_mutation() {
    let dir = Directory::new();
    let default_path = dir.0.join("default.log");
    let mut default = RotatingFile::open(&default_path, 4, 2).unwrap();
    default.synchronizer = Some(Box::new(|_| {
        panic!("generic rotation must stay flush-only")
    }));
    default.write_all(b"abc").unwrap();
    default.write_all(b"de").unwrap();
    assert_eq!(fs::read(dir.0.join("default.log.1")).unwrap(), b"abc");
    assert_eq!(fs::read(&default_path).unwrap(), b"de");

    let path = dir.0.join("owned.log");
    let history = dir.0.join("owned.log.1");
    let events = Arc::new(Mutex::new(Vec::new()));
    let recorded = events.clone();
    let checked_path = path.clone();
    let checked_history = history.clone();
    let mut owned = RotatingFile::open(&path, 4, 2)
        .unwrap()
        .with_sync_on_rotation();
    owned.synchronizer = Some(Box::new(move |file| {
        assert!(
            !checked_history.exists(),
            "sync must precede the first rename"
        );
        let bytes = fs::read(&checked_path)?;
        assert_eq!(file.metadata()?.len(), bytes.len() as u64);
        file.sync_data()?;
        recorded.lock().unwrap().push(bytes);
        Ok(())
    }));
    owned.write_all(b"abc").unwrap();
    assert!(events.lock().unwrap().is_empty());
    owned.write_all(b"de").unwrap();
    assert_eq!(*events.lock().unwrap(), [b"abc".to_vec()]);
    assert_eq!(fs::read(history).unwrap(), b"abc");
    assert_eq!(fs::read(path).unwrap(), b"de");
}

#[test]
fn rotation_sync_failure_keeps_current_descriptor_and_unwritten_suffix() {
    let dir = Directory::new();
    let path = dir.0.join("owned.log");
    let history = dir.0.join("owned.log.1");
    let mut file = RotatingFile::open(&path, 4, 2)
        .unwrap()
        .with_sync_on_rotation();
    file.write_all(b"abc").unwrap();
    let mut fail = true;
    file.synchronizer = Some(Box::new(move |actual| {
        if std::mem::take(&mut fail) {
            Err(io::ErrorKind::Other.into())
        } else {
            actual.sync_data()
        }
    }));
    assert_eq!(
        file.write_all(b"de").unwrap_err().kind(),
        io::ErrorKind::Other
    );
    assert_eq!(fs::read(&path).unwrap(), b"abc");
    assert!(!history.exists());
    assert!(file.file.is_some());
    assert_eq!(file.bytes, 3);
    // The first attempt failed before writing any suffix or mutating history.
    // This direct writer can explicitly try that unwritten suffix again.
    file.write_all(b"de").unwrap();
    file.sync_data().unwrap();
    assert_eq!(fs::read(history).unwrap(), b"abc");
    assert_eq!(fs::read(path).unwrap(), b"de");
}

#[cfg(unix)]
#[test]
fn explicit_rotation_preserves_empty_history_sync_and_external_replacement() {
    let dir = Directory::new();
    let path = dir.0.join("daily.log");
    let retired = dir.0.join("external.log");
    let mut file = RotatingFile::open(&path, 8, 2)
        .unwrap()
        .with_sync_on_rotation();
    let synced = Arc::new(Mutex::new(Vec::new()));
    let observed = synced.clone();
    file.synchronizer = Some(Box::new(move |actual| {
        actual.sync_data()?;
        observed.lock().unwrap().push(actual.metadata()?.len());
        Ok(())
    }));
    file.rotate_now().unwrap();
    assert_eq!(fs::read(dir.0.join("daily.log.1")).unwrap(), b"");
    file.write_all(b"old").unwrap();
    fs::rename(&path, &retired).unwrap();
    fs::write(&path, b"operator").unwrap();
    file.rotate_now().unwrap();
    assert_eq!(fs::read(&retired).unwrap(), b"old");
    assert_eq!(fs::read(dir.0.join("daily.log.1")).unwrap(), b"operator");
    assert_eq!(fs::read(dir.0.join("daily.log.2")).unwrap(), b"");
    assert_eq!(fs::read(&path).unwrap(), b"");
    file.write_all(b"new").unwrap();
    file.rotate_now().unwrap();
    assert_eq!(fs::read(dir.0.join("daily.log.1")).unwrap(), b"new");
    assert_eq!(fs::read(dir.0.join("daily.log.2")).unwrap(), b"operator");
    assert!(!dir.0.join("daily.log.3").exists());
    assert_eq!(*synced.lock().unwrap(), [0, 3, 8, 3]);
}
