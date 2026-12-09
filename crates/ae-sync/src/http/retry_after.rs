use super::Error;

fn spaces(mut value: &[u8]) -> &[u8] {
    while value.first() == Some(&b' ') {
        value = &value[1..];
    }
    while value.last() == Some(&b' ') {
        value = &value[..value.len() - 1];
    }
    value
}

// The existing framing parser has already validated these header lines.
// Read the raw first occurrence: parsed values have normalized whitespace,
// whereas the native getter strips literal spaces and retains byte values.
// Existing framing restrictions, including folded-header handling, remain.
pub(super) fn native(raw: &[u8]) -> Result<Option<String>, Error> {
    for line in raw.split(|byte| *byte == b'\n').skip(1) {
        let line = line.strip_suffix(b"\r").ok_or(Error::Http)?;
        if line.is_empty() {
            break;
        }
        let colon = line
            .iter()
            .position(|byte| *byte == b':')
            .ok_or(Error::Http)?;
        if spaces(&line[..colon]).eq_ignore_ascii_case(b"retry-after") {
            // One scalar per byte keeps byte-list length distinct from UTF-8
            // string length; the total header already has a configured bound.
            return Ok(Some(
                spaces(&line[colon + 1..])
                    .iter()
                    .map(|b| char::from(*b))
                    .collect(),
            ));
        }
    }
    Ok(None)
}
