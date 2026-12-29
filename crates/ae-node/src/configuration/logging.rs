// aeu_logging_env.erl: explicit user fields and setup's fixed absolute log root.
use super::resolution::{self, Resolved};
use crate::operational_log::{HistoryLayout, Level, Settings};
use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
};
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Resolution(resolution::Error),
    Field(&'static str),
    Directory,
}
impl From<resolution::Error> for Error {
    fn from(e: resolution::Error) -> Self {
        Self::Resolution(e)
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "logging configuration: {self:?}")
    }
}
impl std::error::Error for Error {}

// aeu_logging_env:set_lager_log_root/0 runs after user file selection and
// before plugins and aecore. Later setup reads see the absolute log_dir.
// Keep the captured operator environment immutable for reload and inspection.
pub(crate) fn after_setup(
    mut context: Arc<resolution::Context>,
    cwd: &Path,
) -> Result<Arc<resolution::Context>, Error> {
    if !context.has_explicit_setting("setup", "log_dir") {
        return Ok(context);
    }
    let expanded = context.expand("setup", &serde_json::json!("$LOG_DIR"))?;
    let root = directory(&expanded)?;
    if Path::new(root).is_relative() {
        if !cwd.is_absolute() {
            return Err(Error::Directory);
        }
        // filename:absname removes duplicate separators and intermediate
        // dots, preserving parent components without consulting the disk.
        let mut absolute: PathBuf = cwd.join(root).components().collect();
        if root.rsplit(std::path::is_separator).next() == Some(".") {
            absolute.push(".");
        }
        let path = absolute
            .into_os_string()
            .into_string()
            .map_err(|_| Error::Directory)?;
        Arc::make_mut(&mut context).set("setup".into(), "log_dir".into(), path.into())?;
    }
    Ok(context)
}

fn directory(expanded: &serde_json::Value) -> Result<&str, Error> {
    expanded
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(Error::Directory)
}
pub fn resolve(resolved: &Resolved<'_>, cwd: &Path) -> Result<Settings, Error> {
    if !cwd.is_absolute() {
        return Err(Error::Directory);
    }
    let expanded = resolved.expand_value("setup", &serde_json::json!("$LOG_DIR"))?;
    let root = cwd.join(directory(&expanded)?);
    let level = resolved
        .get(&["logging", "level"])?
        .map(|v| {
            v.as_str()
                .and_then(Level::parse)
                .ok_or(Error::Field("level"))
        })
        .transpose()?;
    let hwm = resolved
        .get(&["logging", "hwm"])?
        .map(|v| v.as_u64().filter(|v| *v >= 50).ok_or(Error::Field("hwm")))
        .transpose()?;
    let history_layout = resolved
        .get(&["logging", "history_layout"])?
        .map(|value| match value.as_str() {
            Some("native") => Ok(HistoryLayout::Native),
            Some("legacy") => Ok(HistoryLayout::Legacy),
            _ => Err(Error::Field("history_layout")),
        })
        .transpose()?;
    Ok(Settings {
        root,
        level,
        hwm,
        history_layout,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::configuration::{
        Configuration,
        resolution::{Context, Directories},
    };
    #[test]
    fn embedded_log_dir_is_fixed_once_for_later_setup_reads() {
        let mut context = Context::new(Directories {
            home: "/release".into(),
            data: "/data".into(),
            log: "fallback".into(),
        })
        .unwrap();
        context
            .set(
                "setup".into(),
                "log_dir".into(),
                serde_json::json!("relative//./trace"),
            )
            .unwrap();
        let original = Arc::new(context);
        let config = Configuration::from_value(serde_json::json!({
            "sync": {"whitelist_file": "$LOG_DIR/blocks.json"}
        }))
        .unwrap();
        let path = ["sync", "whitelist_file"];
        let fixed = after_setup(original.clone(), Path::new("/vm")).unwrap();
        let repeated = after_setup(fixed.clone(), Path::new("/different")).unwrap();
        assert!(Arc::ptr_eq(&fixed, &repeated));
        let resolved = config.resolve(&repeated).unwrap();
        assert_eq!(
            resolve(&resolved, Path::new("/different")).unwrap().root,
            Path::new("/vm/relative/trace")
        );
        assert_eq!(
            resolved.get(&path).unwrap().unwrap(),
            "/vm/relative/trace/blocks.json"
        );
        assert_eq!(
            config
                .resolve(&original)
                .unwrap()
                .get(&path)
                .unwrap()
                .unwrap(),
            "relative//./trace/blocks.json"
        );
        assert!(matches!(
            after_setup(original, Path::new("relative")),
            Err(Error::Directory)
        ));
    }
    #[test]
    fn explicit_level_and_rate_preserve_native_absent_handler_defaults_and_fixed_setup_root() {
        let mut context = Context::new(Directories {
            home: "/release".into(),
            data: "/data".into(),
            log: "logs".into(),
        })
        .unwrap();
        let empty = Configuration::empty();
        let defaults = resolve(&empty.resolve(&context).unwrap(), Path::new("/initial")).unwrap();
        assert_eq!(defaults.root, Path::new("/initial/logs"));
        assert_eq!(defaults.level, None);
        assert_eq!(defaults.hwm, None);
        context
            .set(
                "setup".into(),
                "log_dir".into(),
                serde_json::json!("$HOME/operational"),
            )
            .unwrap();
        let configured =
            Configuration::from_value(serde_json::json!({"logging":{"level":"warning","hwm":73}}))
                .unwrap();
        let policy = resolve(
            &configured.resolve(&context).unwrap(),
            Path::new("/initial"),
        )
        .unwrap();
        assert_eq!(policy.root, Path::new("/release/operational"));
        assert_eq!(policy.level, Some(Level::Warning));
        assert_eq!(policy.hwm, Some(73));
        assert_eq!(
            resolve(&empty.resolve(&context).unwrap(), Path::new("relative")),
            Err(Error::Directory)
        );
        for level in ["debug", "info", "warning", "error", "none"] {
            let c =
                Configuration::from_value(serde_json::json!({"logging":{"level":level}})).unwrap();
            assert_eq!(
                resolve(&c.resolve(&context).unwrap(), Path::new("/initial"))
                    .unwrap()
                    .level,
                Level::parse(level)
            );
        }
    }
    #[test]
    fn history_layout_is_explicit_optional_and_schema_validated() {
        let context = Context::new(Directories {
            home: "/release".into(),
            data: "/data".into(),
            log: "/logs".into(),
        })
        .unwrap();
        for (value, expected) in [
            (serde_json::json!({}), None),
            (
                serde_json::json!({"history_layout":"native"}),
                Some(HistoryLayout::Native),
            ),
            (
                serde_json::json!({"history_layout":"legacy"}),
                Some(HistoryLayout::Legacy),
            ),
        ] {
            let configuration =
                Configuration::from_value(serde_json::json!({"logging":value})).unwrap();
            assert_eq!(
                resolve(
                    &configuration.resolve(&context).unwrap(),
                    Path::new("/initial")
                )
                .unwrap()
                .history_layout,
                expected
            );
        }
        for value in [
            serde_json::json!("guess"),
            serde_json::json!(1),
            serde_json::json!(null),
        ] {
            assert!(
                Configuration::from_value(serde_json::json!({"logging":{"history_layout":value}}))
                    .is_err()
            );
        }
    }
}
