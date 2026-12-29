use super::*;
use std::path::Path;

fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "local admin sockets require Unix",
    )
}
pub struct Listener;
impl Listener {
    pub fn bind(_: &Path) -> io::Result<Self> {
        Err(unsupported())
    }
    pub fn path(&self) -> &Path {
        unreachable!("unsupported listener")
    }
    pub fn with_migrations(self) -> Self {
        self
    }
    pub fn with_rollbacks(self) -> Self {
        self
    }
    pub fn with_mode_changes(self) -> Self {
        self
    }
    pub fn with_logging(self, _: Option<crate::operational_log::Handle>) -> Self {
        self
    }
    pub fn start(self, _: crate::runtime::Handle) -> Server {
        unreachable!("unsupported listener")
    }
    pub fn start_with_plugins(
        self,
        _: crate::runtime::Handle,
        _: crate::configuration::updates::Client,
        _: crate::plugins::Handle,
    ) -> Server {
        unreachable!("unsupported listener")
    }
    pub fn start_configured(
        self,
        _: crate::runtime::Handle,
        _: crate::configuration::updates::Client,
    ) -> Server {
        unreachable!("unsupported listener")
    }
}
pub struct ModeChange {
    pub target: crate::configuration::resolution::ApplicationMode,
    _private: (),
}
impl ModeChange {
    pub fn finish(self, _: crate::configuration::resolution::ApplicationMode) -> Option<Self> {
        unreachable!("unsupported listener")
    }
}
pub enum TransitionRequest {
    Switch(ModeChange),
    Rollback(RollbackRequest),
    Migrate(MigrationRequest),
}
pub struct MigrationRequest {
    _private: (),
}
impl MigrationRequest {
    pub fn silent(&self) -> bool {
        unreachable!("unsupported listener")
    }
    pub fn mode(
        &self,
        _: crate::configuration::resolution::ApplicationMode,
        _: crate::configuration::resolution::ApplicationMode,
    ) {
        unreachable!("unsupported listener")
    }
    pub fn is_open(&self) -> bool {
        false
    }
    pub fn finish(self, _: std::result::Result<String, String>) {
        unreachable!("unsupported listener")
    }
}
pub struct RollbackRequest {
    _private: (),
}
impl RollbackRequest {
    pub fn arguments(&self) -> &RollbackArguments {
        unreachable!("unsupported listener")
    }
    pub fn is_open(&self) -> bool {
        false
    }
    pub fn finish(self, _: std::result::Result<String, String>) {
        unreachable!("unsupported listener")
    }
}

pub struct Server;
impl Server {
    pub async fn next_transition(&mut self) -> Option<TransitionRequest> {
        None
    }
    pub async fn next_mode_change(&mut self) -> Option<ModeChange> {
        None
    }
    pub fn suspend(&mut self) {}
    pub async fn drain(&mut self) {}
    pub fn resume(&mut self, _: &crate::application::Running) {}
    pub fn stop_accepting(&self) {}
    pub fn is_finished(&self) -> bool {
        true
    }
    pub async fn join(self) -> io::Result<()> {
        Err(unsupported())
    }
}
pub async fn execute(_: Arguments) -> io::Result<Response> {
    Err(unsupported())
}
