use ae_p2p::message::{Error, Kind, Limits, Message, Value};
use ae_types::Unsigned;
use std::collections::BTreeMap;

// aeu_info trims the trailing whitespace in REVISION once, before
// sharing the value with status, peer metadata and other consumers.
const fn revision(value: &str) -> &str {
    let mut end = value.len();
    while end != 0 && matches!(value.as_bytes()[end - 1], b'\t'..=b'\r' | b' ') {
        end -= 1;
    }
    value.split_at(end).0
}

// A source archive may lack a revision, like an Erlang release without REVISION.
pub const REVISION: &str = match option_env!("AETERNITY_REVISION") {
    Some(value) => revision(value),
    None => "",
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Metadata {
    pub version: Vec<u8>,
    pub revision: Vec<u8>,
    pub vendor: Vec<u8>,
    pub os: Vec<u8>,
}
impl Metadata {
    pub fn current() -> Self {
        Self {
            version: env!("CARGO_PKG_VERSION").as_bytes().to_vec(),
            revision: REVISION.as_bytes().to_vec(),
            vendor: b"GrowAE Rust node".to_vec(),
            os: format!("{}:{}", std::env::consts::FAMILY, std::env::consts::OS).into_bytes(),
        }
    }
    pub(super) fn validate(&self) -> Result<(), Error> {
        if [&self.version, &self.revision, &self.vendor, &self.os]
            .iter()
            .any(|value| value.len() > 1024)
        {
            return Err(Error::ResourceLimit);
        }
        Ok(())
    }
}
// Disabled sharing intentionally has no response, including no error envelope.
// The runtime must skip its live count query in this case as well.
pub fn response(
    metadata: Option<&Metadata>,
    network_id: &[u8],
    verified: &Unsigned,
    unverified: &Unsigned,
    limits: Limits,
) -> Result<Option<Message>, Error> {
    let Some(metadata) = metadata else {
        return Ok(None);
    };
    let body = Message::new(
        Kind::NodeInfo,
        1,
        BTreeMap::from([
            ("version".into(), Value::Binary(metadata.version.clone())),
            ("revision".into(), Value::Binary(metadata.revision.clone())),
            ("vendor".into(), Value::Binary(metadata.vendor.clone())),
            ("os".into(), Value::Binary(metadata.os.clone())),
            ("network_id".into(), Value::Binary(network_id.to_vec())),
            ("verified_peers".into(), Value::Integer(verified.clone())),
            (
                "unverified_peers".into(),
                Value::Integer(unverified.clone()),
            ),
        ]),
        limits,
    )?;
    Message::response_ok(&body, limits).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_revision_uses_the_original_byte_whitespace_set() {
        const SAMPLE: &str = revision("  build\r\nrev\t 42\t\n\x0b\x0c\r ");
        assert_eq!(SAMPLE, "  build\r\nrev\t 42");
        assert_eq!(revision(""), "");
        assert_eq!(revision(" \r\n"), "");
        assert_eq!(revision("α\u{a0} \t"), "α\u{a0}");
        for b in 0..=127u8 {
            let s = format!("rev{}", char::from(b));
            let expected = if matches!(b, 9..=13 | 32) { "rev" } else { &s };
            assert_eq!(revision(&s), expected);
        }
        assert_eq!(Metadata::current().revision, REVISION.as_bytes());
    }
}
