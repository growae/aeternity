use super::{Error, Sink};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryLayout {
    Native,
    Legacy,
}
impl HistoryLayout {
    fn record(self) -> &'static [u8] {
        match self {
            Self::Native => b"ae-history-native-v1\n",
            Self::Legacy => b"ae-history-legacy-v1\n",
        }
    }
}
fn record_path(root: &Path, sink: Sink) -> PathBuf {
    root.join(format!("{}.history-layout", sink.filename()))
}
fn recorded(root: &Path, sink: Sink) -> Result<Option<HistoryLayout>, Error> {
    let file = match File::open(record_path(root, sink)) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::with_capacity(33);
    file.take(33).read_to_end(&mut bytes)?;
    match bytes.as_slice() {
        b"ae-history-native-v1\n" => Ok(Some(HistoryLayout::Native)),
        b"ae-history-legacy-v1\n" => Ok(Some(HistoryLayout::Legacy)),
        _ => Err(Error::HistoryRecord(sink)),
    }
}
// No archive is changed here. Positive .0 evidence is native even if an old
// configured count left higher suffixes; rotation retains those excess files.
fn discover(root: &Path, sink: Sink) -> Result<HistoryLayout, Error> {
    if root.join(format!("{}.0", sink.filename())).try_exists()? {
        return Ok(HistoryLayout::Native);
    }
    let prefix = format!("{}.", sink.filename());
    // Only ambiguous, unrecorded histories need directory inspection. Bound
    // work independently of file sizes; filesystem latency is not preempted.
    for (index, entry) in fs::read_dir(root)?.enumerate() {
        if index == 4096 {
            return Err(Error::Limits);
        }
        let entry = entry?;
        let name = entry.file_name();
        if let Some(suffix) = name.to_str().and_then(|name| name.strip_prefix(&prefix))
            && !suffix.is_empty()
            && suffix.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(Error::HistoryAmbiguous(sink));
        }
    }
    Ok(HistoryLayout::Native)
}

pub(super) fn select(
    root: &Path,
    requested: Option<HistoryLayout>,
) -> Result<BTreeMap<Sink, HistoryLayout>, Error> {
    let mut selected = BTreeMap::new();
    let mut missing = Vec::new();
    // Resolve every basename before creating any layout record or output file.
    for sink in Sink::ALL {
        let native_zero = root.join(format!("{}.0", sink.filename())).try_exists()?;
        let layout = match recorded(root, sink)? {
            Some(layout) => {
                if (native_zero && layout == HistoryLayout::Legacy)
                    || requested.is_some_and(|requested| requested != layout)
                {
                    return Err(Error::HistoryLayoutChanged);
                }
                layout
            }
            None => {
                missing.push(sink);
                match requested {
                    Some(HistoryLayout::Legacy) if native_zero => {
                        return Err(Error::HistoryLayoutChanged);
                    }
                    Some(layout) => layout,
                    None => discover(root, sink)?,
                }
            }
        };
        selected.insert(sink, layout);
    }
    for sink in missing {
        let layout = selected[&sink];
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(record_path(root, sink))
        {
            Ok(mut file) => {
                file.write_all(layout.record())?;
                file.sync_data()?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                if recorded(root, sink)? != Some(layout) {
                    return Err(Error::HistoryLayoutChanged);
                }
            }
            Err(error) => return Err(error.into()),
        }
    }
    // An I/O failure may leave newly created records, but never changes an
    // existing record or archive. There is no transactional migration claim.
    Ok(selected)
}
