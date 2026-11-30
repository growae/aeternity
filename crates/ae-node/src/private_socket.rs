use std::{
    fs, io,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};
use tokio::net::UnixListener;

pub(crate) fn peer_uid(socket: &tokio::net::UnixStream) -> io::Result<u32> {
    // Darwin retains the peer's uid after disconnect, but LOCAL_PEEREPID can
    // fail once it closes. Tokio asks for both; authorization only needs uid.
    #[cfg(target_vendor = "apple")]
    {
        nix::unistd::getpeereid(socket)
            .map(|(uid, _)| uid.as_raw())
            .map_err(|error| io::Error::from_raw_os_error(error as i32))
    }
    #[cfg(not(target_vendor = "apple"))]
    {
        socket.peer_cred().map(|cred| cred.uid())
    }
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
pub(crate) struct SocketPath {
    pub(crate) path: PathBuf,
    device: u64,
    inode: u64,
}
impl Drop for SocketPath {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path).is_ok_and(|m| {
            m.file_type().is_socket() && m.dev() == self.device && m.ino() == self.inode
        }) {
            let _ = fs::remove_file(&self.path);
        }
    }
}
pub(crate) struct Bound {
    pub(crate) listener: UnixListener,
    pub(crate) path: SocketPath,
}
impl Bound {
    pub(crate) fn bind(path: &Path) -> io::Result<Self> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = fs::canonicalize(parent)?;
        let metadata = fs::metadata(&parent)?;
        if !metadata.is_dir()
            || metadata.mode() & 0o077 != 0
            || metadata.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(invalid(
                "admin socket requires a private directory owned by the current user (mode 0700)",
            ));
        }
        let path = parent.join(
            path.file_name()
                .ok_or_else(|| invalid("invalid admin socket path"))?,
        );
        // Darwin bind follows a dangling filesystem symlink and creates its
        // target. Reject every existing directory entry before calling bind.
        match fs::symlink_metadata(&path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "admin socket path already exists",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        let metadata = fs::symlink_metadata(&path)?;
        if !metadata.file_type().is_socket()
            || metadata.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "admin socket path changed during bind",
            ));
        }
        let guard = SocketPath {
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        fs::set_permissions(&guard.path, fs::Permissions::from_mode(0o600))?;
        Ok(Self {
            listener,
            path: guard,
        })
    }
}
