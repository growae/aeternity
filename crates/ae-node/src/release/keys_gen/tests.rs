use super::*;
use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

type Trace = Rc<RefCell<Vec<&'static str>>>;
#[derive(Default)]
struct Memory {
    directory: bool,
    create_error: Option<io::ErrorKind>,
    metadata_error: Option<io::ErrorKind>,
    write_error: Option<&'static str>,
    files: BTreeMap<&'static str, Vec<u8>>,
    trace: Trace,
}
impl Files for Memory {
    fn is_dir(&mut self) -> bool {
        self.trace.borrow_mut().push("is_dir");
        self.directory
    }
    fn create_dir(&mut self) -> io::Result<()> {
        self.trace.borrow_mut().push("create_dir");
        if let Some(e) = self.create_error {
            return Err(e.into());
        }
        self.directory = true;
        Ok(())
    }
    fn metadata(&mut self, path: &'static str) -> io::Result<()> {
        self.trace.borrow_mut().push(if path == PUBLIC {
            "metadata_public"
        } else {
            "metadata_secret"
        });
        if let Some(e) = self.metadata_error {
            return Err(e.into());
        }
        if self.files.contains_key(path) {
            Ok(())
        } else {
            Err(io::ErrorKind::NotFound.into())
        }
    }
    fn write(&mut self, path: &'static str, bytes: &[u8]) -> io::Result<()> {
        self.trace.borrow_mut().push(if path == PUBLIC {
            "write_public"
        } else {
            "write_secret"
        });
        if self.write_error == Some(path) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.files.insert(path, bytes.to_vec());
        Ok(())
    }
}
fn arguments(args: &[&str]) -> Arguments {
    Arguments::parse(args.iter().map(OsString::from))
}
fn fixed(trace: Trace, seed: [u8; 32]) -> impl FnMut() -> io::Result<Zeroizing<[u8; 32]>> {
    move || {
        trace.borrow_mut().push("entropy");
        Ok(Zeroizing::new(seed))
    }
}
fn run_memory(args: &[&str], memory: &mut Memory) -> Result<(u8, Vec<u8>), Error> {
    let mut output = vec![];
    let mut entropy = fixed(memory.trace.clone(), [7; 32]);
    execute(arguments(args), memory, &mut entropy, &mut output).map(|code| (code, output))
}

#[test]
fn keys_gen_disposable_native_pairs_match_files_and_account_output() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/keys_gen/observations.json"
    ))
    .unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 2);
    for cases in fixture["cases"].as_array().unwrap() {
        assert_eq!(cases.as_array().unwrap().len(), 11);
        for row in cases.as_array().unwrap() {
            let mut memory = Memory::default();
            for (path, bytes) in row["before_files"].as_object().unwrap() {
                let path = match path.as_str() {
                    PUBLIC => PUBLIC,
                    SECRET => SECRET,
                    other => panic!("unexpected {other}"),
                };
                memory
                    .files
                    .insert(path, hex::decode(bytes.as_str().unwrap()).unwrap());
                memory.directory = true;
            }
            let seed: [u8; 32] = if row["pair"].is_object() {
                hex::decode(row["pair"]["seed_hex"].as_str().unwrap())
                    .unwrap()
                    .try_into()
                    .unwrap()
            } else {
                [0; 32]
            };
            let args = row["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| OsString::from(v.as_str().unwrap()));
            let mut output = vec![];
            let mut entropy = fixed(memory.trace.clone(), seed);
            let code = execute(
                Arguments::parse(args),
                &mut memory,
                &mut entropy,
                &mut output,
            )
            .unwrap();
            assert_eq!(
                u64::from(code),
                row["exit_code"].as_u64().unwrap(),
                "{}",
                row["id"]
            );
            assert_eq!(
                output,
                hex::decode(row["stdout_hex"].as_str().unwrap()).unwrap()
            );
            assert_eq!(row["stderr_hex"], "");
            let actual: BTreeMap<_, _> = memory
                .files
                .iter()
                .map(|(p, b)| ((*p).to_owned(), hex::encode(b)))
                .collect();
            let expected: BTreeMap<_, _> = row["after_files"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(p, b)| (p.clone(), b.as_str().unwrap().to_owned()))
                .collect();
            assert_eq!(actual, expected);
            let entropy_calls = memory
                .trace
                .borrow()
                .iter()
                .filter(|v| **v == "entropy")
                .count();
            assert_eq!(entropy_calls, usize::from(row["pair"].is_object()));
            if row["pair"].is_object() {
                let key = ae_crypto::Ed25519SecretKey::from_seed(&seed);
                assert_eq!(hex::encode(key.public_key().0), row["pair"]["public_hex"]);
                assert_eq!(
                    hex::encode(key.sign(b"random message").0),
                    row["pair"]["signature_hex"]
                );
                let mut secret = seed.to_vec();
                secret.extend_from_slice(&key.public_key().0);
                assert_eq!(hex::encode(secret), row["pair"]["secret_hex"]);
                assert_eq!(
                    ae_codec::api::encode(
                        ae_codec::api::ApiType::AccountPubkey,
                        &key.public_key().0
                    ),
                    row["pair"]["encoded_public"]
                );
            }
        }
    }
}

#[test]
fn keys_gen_unicode_native_rows_and_hash_controls_match() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/keys_gen/observations.json"
    ))
    .unwrap();
    assert_eq!(fixture["unicode_cases"].as_array().unwrap().len(), 2);
    for cases in fixture["unicode_cases"].as_array().unwrap() {
        assert_eq!(cases.as_array().unwrap().len(), 4);
        for row in cases.as_array().unwrap() {
            let args: Vec<_> = row["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            let points: Vec<Vec<u32>> = args
                .iter()
                .map(|s| s.chars().map(u32::from).collect())
                .collect();
            assert_eq!(
                serde_json::to_value(points).unwrap(),
                row["argv_codepoints"]
            );
            let mut memory = Memory::default();
            let seed: [u8; 32] = if row["pair"].is_object() {
                hex::decode(row["pair"]["seed_hex"].as_str().unwrap())
                    .unwrap()
                    .try_into()
                    .unwrap()
            } else {
                [0; 32]
            };
            let mut entropy = fixed(memory.trace.clone(), seed);
            let mut output = vec![];
            let result = execute(arguments(&args), &mut memory, &mut entropy, &mut output);
            let code = match result {
                Ok(code) => {
                    assert_eq!(row["stderr_kind"], "empty");
                    code
                }
                Err(error) => {
                    assert_eq!(row["stderr_kind"], "native_exception");
                    match row["id"].as_str().unwrap() {
                        "above-byte" => assert!(matches!(error, Error::PasswordCharacter)),
                        "extra-argument" => assert!(matches!(error, Error::Arguments)),
                        id => panic!("unexpected failed row {id}"),
                    }
                    error.exit_code()
                }
            };
            assert_eq!(u64::from(code), row["exit_code"].as_u64().unwrap());
            assert_eq!(
                output,
                hex::decode(row["stdout_hex"].as_str().unwrap()).unwrap()
            );
            let mut entries: Vec<_> = memory.files.keys().map(|p| (*p).to_owned()).collect();
            if memory.directory {
                entries.push(DIRECTORY.to_owned());
            }
            entries.sort();
            assert_eq!(serde_json::to_value(entries).unwrap(), row["entries"]);
            let files: BTreeMap<_, _> = memory
                .files
                .iter()
                .map(|(p, b)| ((*p).to_owned(), hex::encode(b)))
                .collect();
            assert_eq!(serde_json::to_value(files).unwrap(), row["files"]);
            let count = memory
                .trace
                .borrow()
                .iter()
                .filter(|x| **x == "entropy")
                .count();
            assert_eq!(count, usize::from(row["id"] != "extra-argument"));
            if row["pair"].is_object() {
                let key = ae_crypto::Ed25519SecretKey::from_seed(&seed);
                assert_eq!(hex::encode(key.public_key().0), row["pair"]["public_hex"]);
                assert_eq!(
                    hex::encode(key.sign(b"random message").0),
                    row["pair"]["signature_hex"]
                );
                let mut secret = seed.to_vec();
                secret.extend_from_slice(&key.public_key().0);
                assert_eq!(hex::encode(secret), row["pair"]["secret_hex"]);
                assert_eq!(
                    ae_codec::api::encode(
                        ae_codec::api::ApiType::AccountPubkey,
                        &key.public_key().0
                    ),
                    row["pair"]["encoded_public"]
                );
            }
        }
    }
    assert_eq!(fixture["unicode_controls"].as_array().unwrap().len(), 2);
    for run in fixture["unicode_controls"].as_array().unwrap() {
        assert_eq!(
            run["whitespace"],
            serde_json::json!([[13, 10], 9, 10, 11, 12, 13, 32, 133, 8206, 8207, 8232, 8233])
        );
        assert_eq!(run["controls"].as_array().unwrap().len(), 5);
        for control in run["controls"].as_array().unwrap() {
            let points: Vec<u32> =
                serde_json::from_value(control["argv_codepoints"].clone()).unwrap();
            let trimmed = trim(&points);
            assert_eq!(
                serde_json::to_value(trimmed).unwrap(),
                control["trimmed_codepoints"]
            );
            for (input, name) in [
                (points.as_slice(), "raw_charlist_hash"),
                (trimmed, "trimmed_charlist_hash"),
            ] {
                let expected = &control[name];
                match password_bytes(input) {
                    Ok(bytes) => {
                        assert_eq!(expected["kind"], "return");
                        assert_eq!(hex::encode(&*bytes), expected["input_bytes_hex"]);
                        assert_eq!(
                            hex::encode(ae_crypto::sha256(&bytes).0),
                            expected["sha256_hex"]
                        );
                    }
                    Err(Error::PasswordCharacter) => {
                        assert_eq!(expected["kind"], "error");
                        assert_eq!(expected["class"], "error");
                        assert_eq!(expected["reason_text"], "badarg");
                    }
                    other => panic!("unexpected conversion {other:?}"),
                }
            }
            let utf8: String = trimmed
                .iter()
                .map(|p| char::from_u32(*p).unwrap())
                .collect();
            assert_eq!(
                hex::encode(ae_crypto::sha256(utf8.as_bytes()).0),
                control["trimmed_utf8_hash"]
            );
        }
    }
}

#[test]
fn keys_gen_argument_routes_are_pure_and_preserve_raw_empty_distinction() {
    for (args, expected) in [(vec![], USAGE), (vec![""], EMPTY)] {
        let mut memory = Memory::default();
        assert_eq!(
            run_memory(&args, &mut memory).unwrap(),
            (1, expected.to_vec())
        );
        assert!(memory.trace.borrow().is_empty());
    }
    let mut memory = Memory::default();
    assert!(matches!(
        run_memory(&["", "extra"], &mut memory),
        Err(Error::Arguments)
    ));
    assert!(memory.trace.borrow().is_empty());
    assert_eq!(run_memory(&["   "], &mut memory).unwrap().0, 0);
    assert!(memory.files.contains_key(SECRET));
    for text in ["--help", "--execution-profile", "", "foo"] {
        let command =
            crate::application::command::Command::parse(["keys_gen", text].map(OsString::from))
                .unwrap();
        assert!(matches!(
            command,
            crate::application::command::Command::KeysGen(_)
        ));
    }
    let command = crate::application::command::Command::parse(
        ["messages_hash", "keys_gen", "--help"].map(OsString::from),
    )
    .unwrap();
    assert!(matches!(
        command,
        crate::application::command::Command::MessagesHash
    ));
    assert_eq!(
        format!("{:?}", arguments(&["disposable-password"])),
        "KeysGenArguments"
    );
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let mut memory = Memory::default();
        let mut entropy = fixed(memory.trace.clone(), [0; 32]);
        assert!(matches!(
            execute(
                Arguments::parse([OsString::from_vec(vec![0xff])]),
                &mut memory,
                &mut entropy,
                &mut vec![]
            ),
            Err(Error::ArgumentEncoding)
        ));
        assert!(memory.trace.borrow().is_empty());
    }
}

#[test]
fn keys_gen_native_trim_and_charlist_hashing_preserve_error_order() {
    let points = |text: &str| text.chars().map(u32::from).collect::<Vec<_>>();
    let all = "\r\n\t\n\u{b}\u{c}\r \u{85}\u{200e}\u{200f}\u{2028}\u{2029}";
    assert_eq!(trim(&points(&format!("{all}café{all}"))), points("café"));
    assert_eq!(&*password_bytes(trim(&points("café"))).unwrap(), b"caf\xe9");
    for text in [
        "\u{a0}foo\u{a0}",
        "\u{2000}foo",
        " \u{301}foo",
        "foo \u{301}",
    ] {
        assert_eq!(trim(&points(text)), points(text));
    }
    assert_eq!(trim(&points("\u{600} ")), points("\u{600}"));
    let mut memory = Memory::default();
    assert!(matches!(
        run_memory(&["aλb"], &mut memory),
        Err(Error::PasswordCharacter)
    ));
    assert!(memory.directory && memory.files.is_empty());
    assert_eq!(
        *memory.trace.borrow(),
        [
            "is_dir",
            "create_dir",
            "metadata_public",
            "metadata_secret",
            "entropy"
        ]
    );
    let mut memory = Memory {
        directory: true,
        files: [(PUBLIC, b"existing".to_vec())].into(),
        ..Memory::default()
    };
    assert_eq!(
        run_memory(&["aλb"], &mut memory).unwrap(),
        (1, PRESENT.to_vec())
    );
    assert_eq!(
        *memory.trace.borrow(),
        ["is_dir", "metadata_public", "metadata_secret"]
    );
}

#[test]
fn keys_gen_refusal_and_generation_failures_preserve_native_io_sequence() {
    for files in [
        [PUBLIC].as_slice(),
        [SECRET].as_slice(),
        [PUBLIC, SECRET].as_slice(),
    ] {
        let mut memory = Memory {
            directory: true,
            files: files.iter().map(|p| (*p, b"sentinel".to_vec())).collect(),
            ..Memory::default()
        };
        let before = memory.files.clone();
        assert_eq!(
            run_memory(&["foo"], &mut memory).unwrap(),
            (1, PRESENT.to_vec())
        );
        assert_eq!(memory.files, before);
        assert_eq!(
            *memory.trace.borrow(),
            ["is_dir", "metadata_public", "metadata_secret"]
        );
    }
    let mut memory = Memory {
        metadata_error: Some(io::ErrorKind::PermissionDenied),
        ..Memory::default()
    };
    assert_eq!(
        run_memory(&["foo"], &mut memory).unwrap(),
        (1, PRESENT.to_vec())
    );
    assert_eq!(
        *memory.trace.borrow(),
        ["is_dir", "create_dir", "metadata_public", "metadata_secret"]
    );
    let mut memory = Memory {
        create_error: Some(io::ErrorKind::AlreadyExists),
        ..Memory::default()
    };
    assert!(matches!(
        run_memory(&["foo"], &mut memory),
        Err(Error::Io("create generated_keys", _))
    ));
    assert_eq!(*memory.trace.borrow(), ["is_dir", "create_dir"]);
    let mut memory = Memory::default();
    let mut output = vec![];
    let mut calls = 0;
    let mut entropy = || {
        calls += 1;
        Err(io::ErrorKind::Other.into())
    };
    assert!(matches!(
        execute(arguments(&["foo"]), &mut memory, &mut entropy, &mut output),
        Err(Error::Io("key generation", _))
    ));
    assert_eq!(calls, 1);
    assert!(memory.files.is_empty() && output.is_empty());
}

#[test]
fn keys_gen_partial_writes_and_output_failure_keep_completed_files() {
    for failed in [PUBLIC, SECRET] {
        let mut memory = Memory {
            write_error: Some(failed),
            ..Memory::default()
        };
        let mut output = vec![];
        let mut entropy = fixed(memory.trace.clone(), [7; 32]);
        let error =
            execute(arguments(&["foo"]), &mut memory, &mut entropy, &mut output).unwrap_err();
        assert!(matches!(error, Error::Io(_, _)));
        assert!(output.is_empty());
        assert_eq!(memory.files.contains_key(PUBLIC), failed == SECRET);
        assert!(!memory.files.contains_key(SECRET));
        let trace = memory.trace.borrow();
        let writes: Vec<_> = trace
            .iter()
            .filter(|v| v.starts_with("write_"))
            .copied()
            .collect();
        assert_eq!(
            writes,
            if failed == PUBLIC {
                vec!["write_public"]
            } else {
                vec!["write_public", "write_secret"]
            }
        );
    }
    struct Closed;
    impl Write for Closed {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut memory = Memory::default();
    let mut entropy = fixed(memory.trace.clone(), [7; 32]);
    assert!(matches!(
        execute(arguments(&["foo"]), &mut memory, &mut entropy, &mut Closed),
        Err(Error::Io("stdout", _))
    ));
    assert_eq!(memory.files[PUBLIC].len(), 32);
    assert_eq!(memory.files[SECRET].len(), 64);
}
