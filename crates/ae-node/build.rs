use sha2::{Digest, Sha256};
use std::{env, fs, io::Read, path::Path, process::Command};

fn field(hash: &mut Sha256, bytes: &[u8]) {
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
}
fn tree(root: &Path, path: &Path, hash: &mut Sha256) {
    let metadata = fs::symlink_metadata(path).expect("runtime source metadata");
    assert!(
        !metadata.file_type().is_symlink(),
        "symlink in runtime source"
    );
    if metadata.is_dir() {
        let mut children = fs::read_dir(path)
            .expect("runtime source directory")
            .map(|e| e.expect("runtime source entry").path())
            .collect::<Vec<_>>();
        children.sort();
        for child in children {
            tree(root, &child, hash);
        }
    } else {
        assert!(metadata.is_file(), "non-file in runtime source");
        let name = path
            .strip_prefix(root)
            .unwrap()
            .to_str()
            .unwrap()
            .replace('\\', "/");
        field(hash, name.as_bytes());
        hash.update(metadata.len().to_be_bytes());
        let mut file = fs::File::open(path).expect("runtime source file");
        let mut buffer = [0; 32768];
        loop {
            let n = file.read(&mut buffer).expect("runtime source read");
            if n == 0 {
                break;
            }
            hash.update(&buffer[..n]);
        }
    }
}
fn main() {
    let manifest = env::var_os("CARGO_MANIFEST_DIR").unwrap();
    let root = Path::new(&manifest).parent().unwrap().parent().unwrap();
    let mut source = Sha256::new();
    field(&mut source, b"aeternity-runtime-source-v1");
    for name in ["Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "crates"] {
        let path = root.join(name);
        // Cargo interprets relative paths from the package directory.
        // A reused target directory must track the current workspace.
        println!("cargo:rerun-if-changed=../../{name}");
        tree(root, &path, &mut source);
    }
    let source = format!("{:x}", source.finalize());
    let mut build = Sha256::new();
    field(&mut build, b"aeternity-runtime-build-v1");
    field(&mut build, source.as_bytes());
    let compiler = Command::new(env::var_os("RUSTC").unwrap())
        .arg("--version")
        .arg("--verbose")
        .output()
        .expect("rustc identity");
    assert!(compiler.status.success(), "rustc identity failed");
    field(&mut build, &compiler.stdout);
    for key in [
        "TARGET",
        "HOST",
        "PROFILE",
        "OPT_LEVEL",
        "DEBUG",
        "CARGO_ENCODED_RUSTFLAGS",
        "CARGO_CFG_TARGET_FEATURE",
    ] {
        let value = env::var(key).unwrap_or_default();
        field(&mut build, key.as_bytes());
        field(&mut build, value.as_bytes());
    }
    let mut features: Vec<_> = env::vars()
        .filter(|(k, _)| k.starts_with("CARGO_FEATURE_"))
        .collect();
    features.sort();
    for (key, value) in features {
        field(&mut build, key.as_bytes());
        field(&mut build, value.as_bytes());
    }
    println!("cargo:rerun-if-env-changed=AETERNITY_REVISION");
    if let Ok(revision) = env::var("AETERNITY_REVISION")
        && !revision.is_empty()
    {
        field(&mut build, b"AETERNITY_REVISION");
        field(&mut build, revision.as_bytes());
    }
    println!("cargo:rustc-env=AE_RUNTIME_SOURCE={source}");
    println!("cargo:rustc-env=AE_RUNTIME_BUILD={:x}", build.finalize());
    println!(
        "cargo:rustc-env=AE_RUNTIME_TARGET={}",
        env::var("TARGET").unwrap()
    );
}
