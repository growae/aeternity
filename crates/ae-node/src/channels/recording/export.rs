use super::*;
use ae_channels::{
    diagnostics::{logical_message, recording::Event},
    options::Value as Term,
};
use std::io::Write;

const MAX_BYTES: usize = 64 << 20;
struct Bounded<W> {
    inner: W,
    bytes: usize,
}
impl<W: Write> Write for Bounded<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_BYTES.saturating_sub(self.bytes) {
            return Err(io::Error::other("channel trace export byte limit"));
        }
        let count = self.inner.write(bytes)?;
        self.bytes += count;
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
fn term(value: Term) -> Value {
    match value {
        Term::Atom(s) => json!({"atom":s}),
        Term::Integer(n) => json!({"integer":n.to_string()}),
        Term::Binary(b) => json!({"binary":hex::encode(b)}),
        Term::List(values) => json!({"list":values.into_iter().map(term).collect::<Vec<_>>()}),
        Term::Tuple(values) => json!({"tuple":values.into_iter().map(term).collect::<Vec<_>>()}),
        Term::Map(values) => {
            json!({"map":values.into_iter().map(|(k,v)| [term(k),term(v)]).collect::<Vec<_>>()})
        }
    }
}
pub(super) fn write(
    recording: &Recording,
    generation: u64,
    output: impl Write,
) -> io::Result<usize> {
    let mut output = Bounded {
        inner: io::BufWriter::new(output),
        bytes: 0,
    };
    let line = |out: &mut Bounded<io::BufWriter<_>>, value: Value| -> io::Result<()> {
        serde_json::to_writer(&mut *out, &value)?;
        out.write_all(b"\n")
    };
    line(
        &mut output,
        json!({"format":"ae-channel-recording","version":2,"generation":generation,
        "records":recording.records.len(),"retained_bytes":recording.retained_bytes,
        "stop":stop_name(recording.stop),"clock":"monotonic_elapsed_ns",
        "source_scope":"observer_within_runtime","marker_source":0}),
    )?;
    for record in &recording.records {
        let event = match &record.event {
            Event::Observation {
                component,
                event,
                fields,
            } => json!({"component":component,"name":event,"fields":fields}),
            Event::Marker(text) => json!({"marker":text}),
            Event::Message { direction, message } => json!({"direction":direction.name(),
                "message":term(logical_message(&message.message()))}),
        };
        line(
            &mut output,
            json!({"sequence":record.sequence,"elapsed_ns":record.elapsed.as_nanos().to_string(),
            "source":record.source,"event":event}),
        )?;
    }
    line(
        &mut output,
        json!({"complete":true,"records":recording.records.len()}),
    )?;
    output.flush()?;
    Ok(output.bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn typed_export_retains_signed_large_integers_and_enforces_its_total_byte_limit() {
        let n: num_bigint::BigInt = -(num_bigint::BigInt::from(1u8) << 300usize);
        assert_eq!(
            term(Term::Integer(n.clone())),
            json!({"integer":n.to_string()})
        );
        let mut writer = Bounded {
            inner: Vec::new(),
            bytes: MAX_BYTES - 3,
        };
        writer.write_all(b"abc").unwrap();
        assert!(writer.write_all(b"d").is_err());
        assert_eq!(writer.inner, b"abc");
        assert_eq!(writer.bytes, MAX_BYTES);
    }
}
