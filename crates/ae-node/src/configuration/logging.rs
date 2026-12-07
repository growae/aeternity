// aeu_logging_env.erl: explicit user fields and setup's fixed absolute log root.
use super::resolution::{self, Resolved};
use crate::operational_log::{Level, Settings};
use std::{
    fmt,
    path::{Path, PathBuf},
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
pub fn resolve(resolved: &Resolved<'_>, cwd: &Path) -> Result<Settings, Error> {
    if !cwd.is_absolute() {
        return Err(Error::Directory);
    }
    let expanded = resolved.expand_value("setup", &serde_json::json!("$LOG_DIR"))?;
    let root = expanded
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(Error::Directory)?;
    let root = cwd.join(PathBuf::from(root));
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
    Ok(Settings { root, level, hwm })
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::configuration::{
        Configuration,
        resolution::{Context, Directories},
    };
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
}
