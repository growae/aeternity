use std::{
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
pub struct Directory(PathBuf);
impl Directory {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        // macOS's per-user temporary path can exceed sockaddr_un.sun_path.
        let path = PathBuf::from("/tmp").join(format!(
            "ae-admin-{}-{:016x}-{}",
            std::process::id(),
            rand::random::<u64>(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .unwrap();
        Self(std::fs::canonicalize(path).unwrap())
    }
    pub fn path(&self) -> PathBuf {
        self.0.join("control.sock")
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[allow(dead_code)] // Also included by transport-only unit tests.
pub fn status_fields(text: &str) -> std::collections::BTreeMap<&str, &str> {
    assert!(text.ends_with("\r\n\n"));
    let rows: Vec<_> = text
        .strip_suffix('\n')
        .unwrap()
        .split_terminator("\r\n")
        .collect();
    assert_eq!(rows.len(), 15);
    rows.into_iter()
        .map(|line| {
            let (key, value) = line.split_at("Peer connections (outbound)".len() + 1);
            (key.trim_end(), value)
        })
        .collect()
}
