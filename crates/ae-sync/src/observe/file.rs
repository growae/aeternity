use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

// Rotation bounds newly written log files. Existing operator-provided files
// are preserved as backups even if they already exceed the configured limit.
pub struct RotatingFile {
    path: PathBuf,
    file: Option<File>,
    bytes: u64,
    maximum: u64,
    backups: usize,
    sync_on_rotation: bool,
    #[cfg(test)]
    synchronizer: Option<Synchronizer>,
}
impl RotatingFile {
    pub fn open(path: impl AsRef<Path>, maximum: u64, backups: usize) -> io::Result<Self> {
        if maximum == 0 || maximum > 1 << 40 || backups == 0 || backups > 32 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let path = path.as_ref().to_owned();
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let bytes = file.metadata()?.len();
        Ok(Self {
            path,
            file: Some(file),
            bytes,
            maximum,
            backups,
            sync_on_rotation: false,
            #[cfg(test)]
            synchronizer: None,
        })
    }
    // Opt in for owned operational logs. Generic observation writers retain
    // their original flush-only size-rotation policy.
    pub fn with_sync_on_rotation(mut self) -> Self {
        self.sync_on_rotation = true;
        self
    }
    pub fn sync_data(&mut self) -> io::Result<()> {
        let file = self.file.as_ref().ok_or(io::ErrorKind::BrokenPipe)?;
        #[cfg(test)]
        if let Some(sync) = &mut self.synchronizer {
            return sync(file);
        }
        file.sync_data()
    }
    // Explicitly opt in at the owner write boundary. Other consumers keep
    // their existing descriptor/rotation behavior until they call refresh.
    pub fn refresh(&mut self) -> io::Result<()> {
        let open = self
            .file
            .as_ref()
            .ok_or(io::ErrorKind::BrokenPipe)?
            .metadata()?;
        match fs::metadata(&self.path) {
            Ok(current) if same_file(&open, &current)? => {
                // Append-mode writes already follow an in-place truncation.
                // Reconcile both shrink and external growth before applying
                // this writer's existing strict size bound.
                self.bytes = current.len();
                return Ok(());
            }
            Ok(_) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
        self.flush()?;
        self.sync_data()?;
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        let bytes = file.metadata()?.len();
        self.file = Some(file);
        self.bytes = bytes;
        Ok(())
    }
    // Explicit caller-owned rotation, including empty files. Reconcile an
    // ordinary external replacement first, then use the same synchronization,
    // strict size-history policy and one-based backup names as size rotation.
    pub fn rotate_now(&mut self) -> io::Result<()> {
        self.refresh()?;
        self.rotate()
    }
    fn backup(&self, n: usize) -> PathBuf {
        let mut path = self.path.as_os_str().to_owned();
        path.push(format!(".{n}"));
        path.into()
    }
    fn rotate(&mut self) -> io::Result<()> {
        self.flush()?;
        if self.sync_on_rotation {
            self.sync_data()?;
        }
        self.file.take();
        match fs::remove_file(self.backup(self.backups)) {
            Ok(()) => (),
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
        for n in (1..self.backups).rev() {
            match fs::rename(self.backup(n), self.backup(n + 1)) {
                Ok(()) => (),
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e),
            }
        }
        fs::rename(&self.path, self.backup(1))?;
        self.bytes = 0;
        self.file = Some(
            OpenOptions::new()
                .create_new(true)
                .append(true)
                .open(&self.path)?,
        );
        Ok(())
    }
}
impl Write for RotatingFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.maximum {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if self.bytes > self.maximum - bytes.len() as u64 {
            self.rotate()?;
        }
        let file = self.file.as_mut().ok_or(io::ErrorKind::BrokenPipe)?;
        let written = file.write(bytes)?;
        self.bytes += written as u64;
        Ok(written)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.as_mut().ok_or(io::ErrorKind::BrokenPipe)?.flush()
    }
}

fn same_file(open: &fs::Metadata, path: &fs::Metadata) -> io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(open.dev() == path.dev() && open.ino() == path.ino())
    }
    #[cfg(not(unix))]
    {
        // Lager uses creation time where inode identity is unavailable.
        // Unsupported metadata is an explicit I/O failure, not a false match.
        Ok(open.created()? == path.created()?)
    }
}

#[cfg(test)]
type Synchronizer = Box<dyn FnMut(&File) -> io::Result<()> + Send>;
#[cfg(test)]
mod tests;
