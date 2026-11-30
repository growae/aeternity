use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-schema-trust-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/schema_http/trust.json"
    ))
    .unwrap()
}
fn hashes(roots: &[CertificateDer<'_>]) -> Vec<String> {
    let mut hashes: Vec<_> = roots
        .iter()
        .map(|r| hex::encode(ae_crypto::sha256(r).0))
        .collect();
    hashes.sort();
    hashes
}
#[test]
fn native_certificate_files_directories_and_fallback() {
    for row in fixture()["cases"].as_array().unwrap() {
        let directory = Directory::new();
        for (name, value) in row["files"].as_object().unwrap() {
            let path = directory.0.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, STANDARD.decode(value.as_str().unwrap()).unwrap()).unwrap();
        }
        let paths: Vec<_> = row["paths"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| directory.0.join(p.as_str().unwrap()))
            .collect();
        let result = from_paths(&paths);
        assert_eq!(
            result.is_ok(),
            row["result"]["ok"].as_bool().unwrap(),
            "{}: {result:?}",
            row["name"]
        );
        if let Ok(roots) = result {
            assert_eq!(
                serde_json::json!(hashes(&roots)),
                row["result"]["roots"],
                "{}",
                row["name"]
            );
        }
    }
}
#[test]
fn native_pem_mime_decoding() {
    for row in fixture()["mime"].as_array().unwrap() {
        let bytes = STANDARD.decode(row["input"].as_str().unwrap()).unwrap();
        let result = mime(&bytes);
        if row["error"] == true {
            assert!(result.is_err(), "{bytes:?}");
        } else {
            assert_eq!(
                STANDARD.encode(result.unwrap()),
                row["output"].as_str().unwrap(),
                "{bytes:?}"
            );
        }
    }
}

#[test]
fn native_encrypted_pkcs8_metadata_and_bundle_loading() {
    let rows: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/schema_http/pkcs8.json"
    ))
    .unwrap();
    let directory = Directory::new();
    let path = directory.0.join("bundle.pem");
    let ca = STANDARD
        .decode(
            fixture()["cases"][0]["files"]["bundle/roots.pem"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
    let mut differences = Vec::new();
    for row in rows.as_array().unwrap() {
        if let Some(der) = row["der"].as_str() {
            let result = encrypted::validate(&STANDARD.decode(der).unwrap());
            if result.is_ok() != row["result"]["decode_ok"].as_bool().unwrap() {
                differences.push(format!("{} metadata: {result:?}", row["name"]));
            }
        }
        let mut bundle = ca.clone();
        bundle.extend(STANDARD.decode(row["pem"].as_str().unwrap()).unwrap());
        fs::write(&path, &bundle).unwrap();
        for (source, expected) in [(&path, "file_ok"), (&directory.0, "directory_ok")] {
            let result = from_paths(std::slice::from_ref(source));
            if result.is_ok() != row["result"][expected].as_bool().unwrap() {
                differences.push(format!("{} {expected}: {}", row["name"], result.is_ok()));
            }
        }
    }
    assert!(
        differences.is_empty(),
        "{} mismatches: {:?}",
        differences.len(),
        &differences[..differences.len().min(30)]
    );
}

#[test]
fn encrypted_metadata_limits_do_not_fall_back() {
    assert!(matches!(
        encrypted::validate(&vec![0; (1 << 20) + 1]),
        Err(Error::Limit)
    ));
    let mut deep = [0x30, 0x80].repeat(34);
    deep.extend_from_slice(&[5, 0]);
    deep.extend(vec![0; 68]);
    assert!(matches!(encrypted::validate(&deep), Err(Error::Limit)));
    let mut many = vec![0x30, 0x80];
    many.extend([5, 0].repeat(8192));
    many.extend_from_slice(&[0, 0]);
    assert!(matches!(encrypted::validate(&many), Err(Error::Limit)));
    let directory = Directory::new();
    let bad = directory.0.join("limited.pem");
    fs::write(
        &bad,
        format!(
            "-----BEGIN ENCRYPTED PRIVATE KEY-----\n{}\n-----END ENCRYPTED PRIVATE KEY-----\n",
            STANDARD.encode(deep)
        ),
    )
    .unwrap();
    assert!(matches!(
        from_paths(&[directory.0.clone(), directory.0.join("missing")]),
        Err(Error::Limit)
    ));
}
#[test]
fn certificate_limits_do_not_fall_back_to_other_sources() {
    let directory = Directory::new();
    let huge = directory.0.join("huge.pem");
    fs::File::create(&huge)
        .unwrap()
        .set_len((BYTES + 1) as u64)
        .unwrap();
    assert!(matches!(
        from_paths(&[huge, directory.0.join("missing")]),
        Err(Error::Limit)
    ));
    let mut budget = Budget {
        files: ENTRIES,
        ..Budget::default()
    };
    assert!(matches!(budget.read(b"".as_slice()), Err(Error::Limit)));
    let bytes = STANDARD
        .decode(
            fixture()["cases"][0]["files"]["bundle/roots.pem"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
    assert!(matches!(
        decode(
            &bytes,
            false,
            &mut Budget {
                entries: ENTRIES,
                ..Budget::default()
            }
        ),
        Err(Error::Limit)
    ));
}
#[cfg(target_os = "macos")]
#[test]
fn native_system_certificate_snapshot() {
    let roots = load(None).unwrap();
    assert!(!roots.is_empty());
    println!(
        "SCHEMA_SYSTEM_ROOTS={}",
        serde_json::to_string(&hashes(&roots)).unwrap()
    );
}
#[cfg(unix)]
#[test]
fn export_reaps_failed_and_oversized_children() {
    let directory = Directory::new();
    let pidfile = directory.0.join("pid");
    let mut command = std::process::Command::new("/bin/sh");
    command
        .args(["-c", "echo $$ > \"$1\"; exit 1", "fixture"])
        .arg(&pidfile);
    assert!(matches!(export(command), Err(Error::Invalid)));
    assert_reaped(&pidfile);
    let path = directory.0.join("huge");
    fs::File::create(&path)
        .unwrap()
        .set_len((BYTES + 1) as u64)
        .unwrap();
    let mut command = std::process::Command::new("/bin/sh");
    command
        .args(["-c", "echo $$ > \"$1\"; exec /bin/cat \"$2\"", "fixture"])
        .arg(&pidfile)
        .arg(path);
    assert!(matches!(export(command), Err(Error::Limit)));
    assert_reaped(&pidfile);
}
#[cfg(unix)]
fn assert_reaped(pidfile: &std::path::Path) {
    let pid = fs::read_to_string(pidfile).unwrap();
    let result = std::process::Command::new("/bin/ps")
        .args(["-p", pid.trim(), "-o", "pid="])
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stderr.is_empty(), "process inspection failed");
    assert!(
        result.stdout.iter().all(u8::is_ascii_whitespace),
        "export child still exists: {}",
        pid.trim()
    );
}
