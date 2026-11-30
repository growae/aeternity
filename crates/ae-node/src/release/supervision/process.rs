use super::*;
use crate::private_socket::Bound;
use std::{
    fs,
    os::unix::{
        fs::{DirBuilderExt, FileTypeExt, MetadataExt},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Child, Stdio},
};
use tokio::{sync::watch, task::JoinHandle};

struct Directory {
    path: PathBuf,
    device: u64,
    inode: u64,
}
impl Directory {
    fn create(parent: &Path) -> io::Result<Self> {
        let path = parent.join(format!(".sv-{:016x}", rand::random::<u64>()));
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        let m = fs::symlink_metadata(&path)?;
        Ok(Self {
            path,
            device: m.dev(),
            inode: m.ino(),
        })
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        if !fs::symlink_metadata(&self.path)
            .is_ok_and(|m| m.is_dir() && m.dev() == self.device && m.ino() == self.inode)
        {
            return;
        }
        // Only the reaped child used this exclusive namespace. Unknown files
        // are preserved; no recursive deletion or public socket reclamation.
        for name in ["h", "c", "a"] {
            let path = self.path.join(name);
            if fs::symlink_metadata(&path).is_ok_and(|m| {
                m.file_type().is_socket() && m.uid() == rustix::process::geteuid().as_raw()
            }) {
                let _ = fs::remove_file(path);
            }
        }
        let _ = fs::remove_dir(&self.path);
    }
}
pub(super) struct Process {
    child: Child,
    reaped: bool,
    monitor: Option<JoinHandle<io::Result<()>>>,
    pub state: watch::Receiver<monitor::Status>,
    directory: Directory,
}
impl Process {
    pub fn spawn(arguments: &Arguments, parent: &Path) -> io::Result<Self> {
        let directory = Directory::create(parent)?;
        let bound = Bound::bind(&directory.path.join("h"))?;
        let mut command = std::process::Command::new(std::env::current_exe()?);
        command
            .arg("__supervised-child")
            .arg("--notify")
            .arg(&bound.path.path);
        for pair in arguments.raw.chunks_exact(2) {
            if pair[0] != "--control-socket" && pair[0] != "--admin-socket" {
                command.args(pair);
            }
        }
        command
            .arg("--control-socket")
            .arg(directory.path.join("c"));
        if arguments.runtime.admin_socket.is_some() {
            command.arg("--admin-socket").arg(directory.path.join("a"));
        }
        command.stdin(Stdio::null()).process_group(0);
        let child = command.spawn()?;
        let (state, monitor) = monitor::observe(bound, child.id(), arguments.policy.startup);
        Ok(Self {
            child,
            reaped: false,
            monitor: Some(monitor),
            state,
            directory,
        })
    }
    pub fn id(&self) -> u32 {
        self.child.id()
    }
    pub fn control(&self) -> PathBuf {
        self.directory.path.join("c")
    }
    pub fn admin(&self) -> PathBuf {
        self.directory.path.join("a")
    }
    pub fn status(&mut self) -> io::Result<Option<bool>> {
        #[cfg(any(target_os = "linux", target_vendor = "apple"))]
        {
            use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};
            // Keep the root waitable until its private group is killed. Its
            // identifier cannot be reused while we still own the wait result.
            waitid(
                WaitId::Pid(Pid::from_raw(self.child.id() as i32).unwrap()),
                WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT | WaitIdOptions::EXITED,
            )
            .map(|value| {
                // Darwin can return CLD_STOPPED despite WEXITED. A stopped
                // child still owns its resources and is not an exit receipt.
                value
                    .filter(|status| status.exited() || status.killed() || status.dumped())
                    .map(|status| status.exit_status() == Some(0))
            })
            .map_err(Into::into)
        }
        #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
        {
            self.child.try_wait().map(|value| {
                if value.is_some() {
                    self.reaped = true;
                }
                value.map(|s| s.success())
            })
        }
    }
    pub async fn finish_monitor(&mut self) -> io::Result<()> {
        let Some(mut monitor) = self.monitor.take() else {
            return Ok(());
        };
        match tokio::time::timeout(Duration::from_secs(1), &mut monitor).await {
            Ok(result) => result.map_err(io::Error::other)?,
            Err(_) => {
                monitor.abort();
                let _ = monitor.await;
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "child monitor did not close",
                ))
            }
        }
    }
    pub async fn stop(&mut self, grace: Duration) -> io::Result<()> {
        if self.reaped {
            return Ok(());
        }
        if self.status()?.is_none() {
            let pid = rustix::process::Pid::from_raw(self.child.id() as i32).unwrap();
            let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
            let end = Instant::now() + grace;
            while self.status()?.is_none() && Instant::now() < end {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        self.kill();
        let _ = self.finish_monitor().await;
        Ok(())
    }
    fn kill(&mut self) {
        if self.reaped {
            return;
        }
        let pid = rustix::process::Pid::from_raw(self.child.id() as i32).unwrap();
        // Spawn explicitly created this group. The unreaped owned child pins
        // the identifier, including after a crash with surviving descendants.
        let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        let _ = self.child.kill();
        self.reaped = self.child.wait().is_ok();
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        if let Some(monitor) = self.monitor.take() {
            monitor.abort();
        }
        self.kill();
    }
}
#[cfg(test)]
mod tests;
