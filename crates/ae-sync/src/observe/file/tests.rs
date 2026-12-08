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

#[test]
fn native_numbering_preserves_order_counts_reopen_and_excess_archives() {
    for count in [3, 10] {
        let dir = Directory::new();
        let path = dir.0.join("native.log");
        let excess = dir.0.join(format!("native.log.{}", count + 2));
        fs::write(&excess, b"older configured count").unwrap();
        let mut file = RotatingFile::open_native(&path, 4, count)
            .unwrap()
            .with_sync_on_rotation();
        for generation in 0..=(count * 2) {
            file.write_all(&(generation as u32).to_be_bytes()).unwrap();
            file.flush().unwrap();
            assert_eq!(fs::read(&path).unwrap(), (generation as u32).to_be_bytes());
            for index in 0..generation.min(count) {
                assert_eq!(
                    fs::read(dir.0.join(format!("native.log.{index}"))).unwrap(),
                    ((generation - index - 1) as u32).to_be_bytes()
                );
            }
            assert!(!dir.0.join(format!("native.log.{count}")).exists());
        }
        drop(file);
        let mut reopened = RotatingFile::open_native(&path, 4, count)
            .unwrap()
            .with_sync_on_rotation();
        reopened.rotate_now().unwrap();
        assert!(fs::read(&path).unwrap().is_empty());
        for index in 0..count {
            assert_eq!(
                fs::read(dir.0.join(format!("native.log.{index}"))).unwrap(),
                ((count * 2 - index) as u32).to_be_bytes()
            );
        }
        let oldest = dir.0.join(format!("native.log.{}", count - 1));
        let retained = fs::read(&oldest).unwrap();
        fs::remove_file(dir.0.join(format!("native.log.{}", count - 2))).unwrap();
        reopened.rotate_now().unwrap();
        assert_eq!(
            fs::read(oldest).unwrap(),
            retained,
            "native missing-source rename keeps destination"
        );
        assert_eq!(fs::read(excess).unwrap(), b"older configured count");
    }
}
