//! Two bounded offline CLI calls: generate in cwd, then refuse the same files.
use aes::{
    Aes256,
    cipher::{BlockDecrypt, KeyInit},
};
use std::{
    fs,
    io::Read,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};
use zeroize::Zeroizing;

struct Lab(PathBuf);
impl Drop for Lab {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
struct OwnedChild(Child);
impl Drop for OwnedChild {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}
fn call(lab: &Lab) -> (i32, Vec<u8>, Vec<u8>) {
    let mut child = OwnedChild(
        Command::new(env!("CARGO_BIN_EXE_ae-node"))
            .current_dir(&lab.0)
            .env_clear()
            .args(["keys_gen", "café"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "offline keys_gen did not finish");
        thread::sleep(Duration::from_millis(5));
    };
    let mut output = vec![];
    let mut error = vec![];
    child
        .0
        .stdout
        .take()
        .unwrap()
        .take(2049)
        .read_to_end(&mut output)
        .unwrap();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .take(2049)
        .read_to_end(&mut error)
        .unwrap();
    assert!(output.len() <= 2048 && error.len() <= 2048);
    (status.code().unwrap(), output, error)
}

#[test]
fn keys_gen_cli_creates_native_pair_then_refuses_without_starting_node() {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let lab = Lab(std::env::temp_dir().join(format!(
        "ae-keys-gen-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir(&lab.0).unwrap();
    let (status, output, error) = call(&lab);
    assert_eq!(status, 0);
    assert!(error.is_empty());
    let names = |path: &std::path::Path| {
        let mut names: Vec<_> = fs::read_dir(path)
            .unwrap()
            .map(|r| r.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    assert_eq!(names(&lab.0), [std::ffi::OsString::from("generated_keys")]);
    let dir = lab.0.join("generated_keys");
    assert_eq!(
        names(&dir),
        [
            std::ffi::OsString::from("key"),
            std::ffi::OsString::from("key.pub")
        ]
    );
    let public = fs::read(dir.join("key.pub")).unwrap();
    let secret = fs::read(dir.join("key")).unwrap();
    assert_eq!(public.len(), 32);
    assert_eq!(secret.len(), 64);
    let key = Zeroizing::new(ae_crypto::sha256(b"caf\xe9").0);
    let cipher = Aes256::new((&*key).into());
    let decrypt = |bytes: &[u8]| {
        let mut bytes = Zeroizing::new(bytes.to_vec());
        for block in bytes.chunks_exact_mut(16) {
            cipher.decrypt_block(block.into());
        }
        bytes
    };
    let plain_public = decrypt(&public);
    let plain_secret = decrypt(&secret);
    assert_eq!(&plain_secret[32..], &*plain_public);
    let seed = Zeroizing::new(<[u8; 32]>::try_from(&plain_secret[..32]).unwrap());
    let signing = ae_crypto::Ed25519SecretKey::from_seed(&seed);
    assert_eq!(signing.public_key().as_ref(), &*plain_public);
    assert!(ae_crypto::verify_ed25519(
        &signing.public_key(),
        b"random message",
        &signing.sign(b"random message")
    ));
    let account = ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &plain_public);
    assert_eq!(
        output,
        format!("Generated keypair with encoded pubkey: {account}\n").as_bytes()
    );
    assert_eq!(
        ae_codec::api::decode(&account).unwrap(),
        (ae_codec::api::ApiType::AccountPubkey, plain_public.to_vec())
    );
    let (status, output, error) = call(&lab);
    assert_eq!(status, 1);
    assert!(error.is_empty());
    assert_eq!(
        output,
        b"Keys generation directory generated_keys already contains keys\n"
    );
    assert_eq!(fs::read(dir.join("key.pub")).unwrap(), public);
    assert_eq!(fs::read(dir.join("key")).unwrap(), secret);
    assert_eq!(names(&lab.0), [std::ffi::OsString::from("generated_keys")]);
}
