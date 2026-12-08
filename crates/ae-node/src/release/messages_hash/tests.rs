use super::*;
use std::{ffi::OsString, io::Cursor};

struct Pattern {
    left: usize,
    position: usize,
    short: usize,
    largest_buffer: usize,
    eof_reads: usize,
}
impl Read for Pattern {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.largest_buffer = self.largest_buffer.max(out.len());
        let n = self.left.min(self.short).min(out.len());
        for (index, byte) in out[..n].iter_mut().enumerate() {
            *byte = ((self.position + index) % 251) as u8;
        }
        self.position += n;
        self.left -= n;
        if n == 0 {
            self.eof_reads += 1;
        }
        Ok(n)
    }
}

#[test]
fn raw_hash_streams_short_reads_across_native_chunk_boundaries() {
    for length in [0, READ_CHUNK_SIZE - 1, READ_CHUNK_SIZE, READ_CHUNK_SIZE + 1] {
        let expected: Vec<u8> = (0..length).map(|i| (i % 251) as u8).collect();
        for short in [7919, READ_CHUNK_SIZE] {
            let mut input = Pattern {
                left: length,
                position: 0,
                short,
                largest_buffer: 0,
                eof_reads: 0,
            };
            assert_eq!(
                hash_reader(&mut input).unwrap(),
                ae_crypto::blake2b_256(&expected)
            );
            assert_eq!(input.position, length);
            assert_eq!(input.eof_reads, 1);
            assert_eq!(input.largest_buffer, READ_CHUNK_SIZE);
        }
    }
}

#[test]
fn raw_hash_preserves_json_whitespace_newlines_and_non_json_bytes() {
    let inputs: [&[u8]; 5] = [b"{}", b"{}\n", b"{ }", b"{}\r\n", &[0, 255, 128, 10]];
    let mut hashes = vec![];
    for bytes in inputs {
        let actual = hash_reader(&mut Cursor::new(bytes)).unwrap();
        assert_eq!(actual, ae_crypto::blake2b_256(bytes));
        assert!(!hashes.contains(&actual));
        hashes.push(actual);
    }
}

struct ReadFailure(bool);
impl Read for ReadFailure {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if std::mem::replace(&mut self.0, false) {
            out[0] = 42;
            Ok(1)
        } else {
            Err(io::Error::other("ordinary read failure"))
        }
    }
}
struct WriteFailure;
impl Write for WriteFailure {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed output"))
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn input_completion_precedes_success_and_io_failure_never_reports_success() {
    let mut output = vec![];
    let error = execute(Ok(ReadFailure(true)), &mut output).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Other);
    assert!(output.is_empty());
    let error = execute(Ok(Cursor::new(b"abc")), &mut WriteFailure).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    let error = execute(
        Err::<Cursor<&[u8]>, _>(io::Error::other("unmapped open error")),
        &mut output,
    )
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Other);
    assert!(output.is_empty());
}

#[test]
fn command_recognizes_native_spelling_and_ignores_all_trailing_arguments() {
    use crate::application::command::Command;
    assert!(tokio::runtime::Handle::try_current().is_err());
    for tail in [
        vec![],
        vec!["--help"],
        vec![
            "--resource-dir",
            "elsewhere",
            "--release-home",
            "other",
            "--config",
            "missing",
        ],
    ] {
        let words = std::iter::once(OsString::from("messages_hash"))
            .chain(tail.into_iter().map(OsString::from));
        assert!(matches!(
            Command::parse(words).unwrap(),
            Command::MessagesHash
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        assert!(matches!(
            Command::parse([
                OsString::from("messages_hash"),
                OsString::from_vec(vec![255])
            ])
            .unwrap(),
            Command::MessagesHash
        ));
    }
    assert!(Command::parse([OsString::from("messages-hash")]).is_err());
    assert!(matches!(
        Command::parse([OsString::from("version")]).unwrap(),
        Command::Version
    ));
}

#[test]
fn missing_relative_file_uses_stdout_failure_without_starting_a_runtime() {
    assert!(tokio::runtime::Handle::try_current().is_err());
    let mut output = vec![];
    let status = execute(
        Err::<Cursor<&[u8]>, _>(io::Error::from(io::ErrorKind::NotFound)),
        &mut output,
    )
    .unwrap();
    assert_eq!(status, 1);
    let expected = captured("missing");
    assert_eq!(status, expected.0);
    assert_eq!(output, expected.1);
    assert!(expected.2.is_empty());
}

fn observations() -> serde_json::Value {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/messages_hash/observations.json"
    )))
    .unwrap()
}

fn captured(id: &str) -> (u8, Vec<u8>, Vec<u8>) {
    let fixture = observations();
    let sets = fixture["cases"].as_array().unwrap();
    assert_eq!(sets.len(), 2);
    let rows: Vec<_> = sets
        .iter()
        .map(|set| {
            let rows = set.as_array().unwrap();
            assert_eq!(rows.len(), 7);
            rows.iter().find(|row| row["id"] == id).unwrap()
        })
        .collect();
    for field in ["id", "args", "exit_code", "stdout_hex", "stderr_hex"] {
        assert_eq!(rows[0][field], rows[1][field]);
    }
    (
        u8::try_from(rows[0]["exit_code"].as_u64().unwrap()).unwrap(),
        hex::decode(rows[0]["stdout_hex"].as_str().unwrap()).unwrap(),
        hex::decode(rows[0]["stderr_hex"].as_str().unwrap()).unwrap(),
    )
}

#[test]
fn original_command_seven_outputs_match_accepted_native_capture() {
    let fixture = observations();
    for row in fixture["cases"][0].as_array().unwrap() {
        let id = row["id"].as_str().unwrap();
        let input = match id {
            "empty" => Some(vec![]),
            "short" | "ignored-arguments" => Some(br#"{"message":"ordinary"}"#.to_vec()),
            "trailing-whitespace" => Some(b"{\"message\":\"ordinary\"} \n".to_vec()),
            // Exact accepted native input, generated rather than stored as a
            // megabyte fixture. Its final newline crosses the native chunk.
            "chunk-boundary" => Some(
                (0..READ_CHUNK_SIZE)
                    .map(|i| (i % 256) as u8)
                    .chain(std::iter::once(b'\n'))
                    .collect(),
            ),
            "missing" => None,
            "reference-genesis" => Some(
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/messages_hash/reference-messages.json"
                ))
                .to_vec(),
            ),
            other => panic!("unexpected fixed native row: {other}"),
        };
        let words = std::iter::once(OsString::from("messages_hash")).chain(
            row["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| OsString::from(v.as_str().unwrap())),
        );
        assert!(matches!(
            crate::application::command::Command::parse(words).unwrap(),
            crate::application::command::Command::MessagesHash
        ));
        let opened = match input {
            Some(bytes) => {
                assert_eq!(bytes.len() as u64, row["input"]["bytes"].as_u64().unwrap());
                Ok(Cursor::new(bytes))
            }
            None => Err(io::Error::from(io::ErrorKind::NotFound)),
        };
        let mut output = vec![];
        let actual = execute(opened, &mut output).unwrap();
        let expected = captured(id);
        assert_eq!(actual, expected.0, "{id}");
        assert_eq!(output, expected.1, "{id}");
        assert!(expected.2.is_empty(), "{id}");
    }
}

#[test]
fn separate_otp_formatter_controls_match_exact_captured_bytes() {
    let fixture = observations();
    let controls = fixture["separate_probe"][0]["controls"].as_array().unwrap();
    assert_eq!(
        controls
            .iter()
            .map(|r| r["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["printable-ascii", "escaped-controls", "numeric-high-bytes"]
    );
    let mut output = vec![];
    for control in controls {
        let id = control["id"].as_str().unwrap();
        let bytes = hex::decode(control["binary_hex"].as_str().unwrap()).unwrap();
        assert_eq!(bytes.len(), 32);
        writeln!(output, "CONTROL {id}\nMessages hash:").unwrap();
        output.extend(term(&Term::Binary(Cow::Borrowed(&bytes)), 1).unwrap());
        output.push(b'\n');
    }
    // These fixed binary values are formatter controls, not claimed hashes.
    assert_eq!(
        output.as_slice(),
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/messages_hash/formatter.stdout"
        ))
    );
}
