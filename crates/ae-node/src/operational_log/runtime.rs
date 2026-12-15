// aeu_logging_env:set_app_log_level/2 and aeu_lager_logger_handler:metadata/1.
// Rust lifecycle events retain the process and caller site in the JSON record.
use super::{Admission, Error, Handle, Level, Sink, lock};
use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    panic::Location,
    path::Path,
};

/// A component's debug opt-in is read from the launch snapshot. Other
/// environment values are never stored on the logging handle or queue.
#[derive(Debug, Clone, Copy)]
pub struct RuntimeSource {
    application: &'static str,
    debug: bool,
}

impl RuntimeSource {
    pub fn controller(environment: &BTreeMap<OsString, OsString>) -> Self {
        Self::from_environment(environment, "app_ctrl", "AE_APP_CTRL_DEBUG")
    }

    pub fn metrics(environment: &BTreeMap<OsString, OsString>) -> Self {
        Self::from_environment(environment, "exometer_core", "AE_EXOMETER_CORE_DEBUG")
    }

    fn from_environment(
        environment: &BTreeMap<OsString, OsString>,
        application: &'static str,
        key: &str,
    ) -> Self {
        Self {
            application,
            debug: environment
                .get(OsStr::new(key))
                .is_some_and(|v| v.as_os_str() == OsStr::new("true")),
        }
    }

    pub(super) fn allows(self, level: Level, configured: Option<Level>) -> bool {
        level != Level::Debug || (configured == Some(Level::Debug) && self.debug)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Origin {
    pub(super) source: RuntimeSource,
    location: &'static Location<'static>,
    truncated: bool,
}

impl Origin {
    pub(super) fn fields(self) -> serde_json::Value {
        let file = Path::new(self.location.file())
            .file_name()
            .and_then(OsStr::to_str);
        serde_json::json!({
            "application": self.source.application,
            "pid": std::process::id(),
            "file": file,
            "line": self.location.line(),
            "truncated": self.truncated
        })
    }
}

impl Handle {
    /// Avoid reading service status unless this component can emit debug events.
    /// Admission checks the active policy again under the queue lock.
    pub fn runtime_debug_enabled(&self, source: RuntimeSource) -> bool {
        let state = lock(&self.0.state);
        state.status.accepting && source.allows(Level::Debug, state.settings.level)
    }

    /// Emit one already-rendered node event. The 4096-byte frontend ceiling is
    /// specific to this bridge. The ordinary queue and JSONL limits still apply.
    #[track_caller]
    pub fn record_runtime(
        &self,
        source: RuntimeSource,
        level: Level,
        message: &str,
    ) -> Result<Admission, Error> {
        let length = message.floor_char_boundary(4096);
        let origin = Origin {
            source,
            location: Location::caller(),
            truncated: length != message.len(),
        };
        self.record_inner(Sink::General, level, &message[..length], Some(origin))
    }
}
