use super::{Environment, Error, Term, parse};
use crate::configuration::MAX_BYTES;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

const MAX_FILES: usize = 64;
pub(super) fn select(
    explicit: &[PathBuf],
    cwd: &Path,
    release: &Path,
    env: &BTreeMap<OsString, OsString>,
) -> Result<Vec<PathBuf>, Error> {
    if explicit.len() > MAX_FILES {
        return Err(Error::Limit);
    }
    if !explicit.is_empty() {
        return Ok(explicit.iter().map(|p| cwd.join(p)).collect());
    }
    let configured = env
        .get(&OsString::from("RELX_CONFIG_PATH"))
        .filter(|s| !s.is_empty());
    let path = if let Some(path) = configured {
        let path = PathBuf::from(path);
        // The native script preprocesses relative paths before changing cwd,
        // then passes them to the VM afterward. Do not silently choose one of
        // these different anchors in the Rust standalone entrypoint.
        if !path.is_absolute() {
            return Err(Error::Unsupported("relative RELX_CONFIG_PATH"));
        }
        path
    } else {
        release.join("sys.config")
    };
    let append = |suffix: &str| {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        PathBuf::from(name)
    };
    let src = append(".src");
    let orig = append(".orig");
    if src.try_exists()? || orig.try_exists()? {
        return Err(Error::Unsupported("release config preprocessing"));
    }
    if configured.is_none() && !path.try_exists()? {
        return Ok(Vec::new());
    }
    if [
        "RELX_REPLACE_OS_VARS",
        "RELX_OUT_FILE_PATH",
        "RELX_MULTI_NODE",
    ]
    .iter()
    .any(|name| {
        env.get(&OsString::from(name))
            .is_some_and(|s| !s.is_empty())
    }) {
        return Err(Error::Unsupported("release config preprocessing"));
    }
    Ok(vec![path])
}
fn normalized(path: &Path) -> Result<PathBuf, Error> {
    let file = path.file_name().ok_or(Error::Shape)?;
    let mut name = file.to_os_string();
    if path.extension() != Some(std::ffi::OsStr::new("config")) {
        name.push(".config");
    }
    Ok(path.with_file_name(name))
}
pub(super) fn load(paths: &[PathBuf], cwd: &Path) -> Result<Environment, Error> {
    let mut reader = Reader {
        bytes: 0,
        files: 0,
        work: 0,
        budget: parse::Budget::default(),
    };
    let mut rows = Vec::new();
    for path in paths {
        let path = normalized(path)?;
        let input = reader.file(&path)?;
        let next = if path.file_name() == Some(std::ffi::OsStr::new("sys.config")) {
            let mut merged = Vec::new();
            for row in input {
                let next = if let Some(name) = row.text() {
                    let name = normalized(Path::new(&name))?;
                    let sibling = path.parent().unwrap_or(cwd).join(&name);
                    let target = if name.is_absolute() {
                        name
                    } else if sibling.try_exists().unwrap_or(false) {
                        sibling
                    } else {
                        cwd.join(name)
                    };
                    // Includes are loaded as terms, never recursively expanded.
                    reader.file(&target)?
                } else {
                    vec![row]
                };
                merged = reader.merge(merged, next, true)?;
            }
            merged
        } else {
            input
        };
        rows = reader.merge(rows, next, true)?;
    }
    let mut applications = BTreeMap::new();
    let mut ordered = BTreeMap::new();
    for row in rows {
        let (app, value) = pair(row)?;
        let app = app.atom().ok_or(Error::Shape)?.to_owned();
        let Term::List(params) = value else {
            return Err(Error::Shape);
        };
        let mut values = BTreeMap::new();
        let mut order = Vec::new();
        for row in params {
            let (key, value) = pair(row)?;
            let key = key.atom().ok_or(Error::Shape)?.to_owned();
            if app == "kernel" && key == "distributed" {
                return Err(Error::Unsupported("kernel.distributed"));
            }
            if values.insert(key.clone(), value.clone()).is_some() {
                return Err(Error::DuplicateParameter);
            }
            order.push((key, value));
        }
        ordered.insert(app.clone(), order);
        if applications.insert(app, values).is_some() {
            return Err(Error::DuplicateApplication);
        }
    }
    Ok(Environment {
        applications,
        ordered,
        source_bytes: reader.bytes,
        budget: reader.budget,
    })
}
fn pair(row: Term) -> Result<(Term, Term), Error> {
    let Term::Tuple(mut fields) = row else {
        return Err(Error::Shape);
    };
    if fields.len() != 2 {
        return Err(Error::Shape);
    }
    let value = fields.pop().unwrap();
    Ok((fields.pop().unwrap(), value))
}
struct Reader {
    bytes: usize,
    files: usize,
    work: usize,
    budget: parse::Budget,
}
impl Reader {
    fn file(&mut self, path: &Path) -> Result<Vec<Term>, Error> {
        self.files += 1;
        if self.files > MAX_FILES {
            return Err(Error::Limit);
        }
        let mut options = File::options();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
        }
        let file = options.open(path)?;
        if !file.metadata()?.is_file() {
            return Err(Error::Io(std::io::ErrorKind::InvalidInput));
        }
        let mut bytes = Vec::new();
        file.take((MAX_BYTES - self.bytes + 1) as u64)
            .read_to_end(&mut bytes)?;
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|n| *n <= MAX_BYTES)
            .ok_or(Error::Limit)?;
        let text = decode(&bytes)?;
        let Term::List(rows) = parse::parse(&text, &mut self.budget)? else {
            return Err(Error::Shape);
        };
        Ok(rows)
    }
    fn charge(&mut self) -> Result<(), Error> {
        self.work += 1;
        if self.work > crate::configuration::MAX_NODES {
            Err(Error::Limit)
        } else {
            Ok(())
        }
    }
    fn merge(
        &mut self,
        old: Vec<Term>,
        mut new: Vec<Term>,
        applications: bool,
    ) -> Result<Vec<Term>, Error> {
        let mut result = Vec::new();
        for row in old {
            self.charge()?;
            let (key, mut value) = pair(row)?;
            let mut found = None;
            for (i, row) in new.iter().enumerate() {
                self.charge()?;
                if let Some(p) = row.tuple()
                    && p.len() == 2
                    && self.budget.equal(&p[0], &key)?
                {
                    found = Some(i);
                    break;
                }
            }
            if let Some(i) = found {
                // get_env_key returns the suffix followed by the reversed
                // prefix. Duplicate checking happens only after all merges.
                let suffix = new.split_off(i + 1);
                let (_, replacement) = pair(new.pop().unwrap())?;
                new.reverse();
                let prefix = new;
                new = suffix;
                new.extend(prefix);
                value = if applications {
                    let (Term::List(a), Term::List(b)) = (value, replacement) else {
                        return Err(Error::Shape);
                    };
                    Term::List(self.merge(a, b, false)?)
                } else {
                    replacement
                };
            }
            result.push(Term::Tuple(vec![key, value]));
        }
        result.reverse();
        new.extend(result);
        Ok(new)
    }
}
fn decode(bytes: &[u8]) -> Result<String, Error> {
    // epp:read_encoding_from_binary scans comment text in the first two
    // lines. Only ordinary space separates `coding`, its delimiter and name;
    // the first recognized declaration ends the search, even if unknown.
    let mut latin1 = false;
    'lines: for line in bytes.split(|b| *b == b'\n').take(2) {
        let Some(comment) = line.iter().position(|b| *b == b'%') else {
            continue;
        };
        let mut at = comment + 1;
        while at + 6 <= line.len() {
            if &line[at..at + 6] != b"coding" {
                at += 1;
                continue;
            }
            let mut next = at + 6;
            while line.get(next) == Some(&b' ') {
                next += 1;
            }
            if !line.get(next).is_some_and(|b| matches!(b, b':' | b'=')) {
                at += 6;
                continue;
            }
            next += 1;
            while line.get(next) == Some(&b' ') {
                next += 1;
            }
            let begin = next;
            while line
                .get(next)
                .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'-')
            {
                next += 1;
            }
            let name = line[begin..next].to_ascii_lowercase();
            let parts: Vec<_> = name.split(|b| *b == b'-').collect();
            latin1 = parts.starts_with(&[b"latin".as_slice(), b"1".as_slice()]);
            break 'lines;
        }
    }
    if latin1 {
        Ok(bytes.iter().map(|b| char::from(*b)).collect())
    } else {
        String::from_utf8(bytes.to_vec()).map_err(|_| Error::Encoding)
    }
}

pub(super) fn overlay(
    environment: &Environment,
    application: &str,
    groups: &[Vec<String>],
) -> Result<Environment, Error> {
    if application.chars().count() > 255 || groups.len() > MAX_FILES {
        return Err(Error::Limit);
    }
    let mut reader = Reader {
        bytes: environment.source_bytes,
        files: 0,
        work: 0,
        budget: environment.budget.clone(),
    };
    reader.budget.charge(1, application.len())?;
    let mut parameters = Vec::new();
    for group in groups {
        let mut values = Vec::new();
        for pair in group.chunks_exact(2) {
            let mut parsed = Vec::new();
            for text in pair {
                reader.bytes = reader
                    .bytes
                    .checked_add(text.len())
                    .and_then(|n| n.checked_add(1))
                    .filter(|n| *n <= MAX_BYTES)
                    .ok_or(Error::Limit)?;
                parsed.push(parse::argument(text, &mut reader.budget)?);
            }
            if parsed[0].atom().is_none() {
                return Err(Error::Unsupported("application argument key"));
            }
            values.push(Term::Tuple(parsed));
        }
        values.append(&mut parameters);
        parameters = values;
    }
    let current = environment
        .ordered
        .get(application)
        .into_iter()
        .flat_map(|v| v.iter())
        .map(|(k, v)| Term::Tuple(vec![Term::Atom(k.clone()), v.clone()]))
        .collect();
    let parameters = reader.merge(current, parameters, false)?;
    let mut values = BTreeMap::new();
    let mut order = Vec::new();
    for row in parameters {
        let (key, value) = pair(row)?;
        let key = key.atom().ok_or(Error::Shape)?.to_owned();
        values.insert(key.clone(), value.clone());
        order.push((key, value));
    }
    let mut result = environment.clone();
    result.applications.insert(application.into(), values);
    result.ordered.insert(application.into(), order);
    result.source_bytes = reader.bytes;
    result.budget = reader.budget;
    Ok(result)
}
