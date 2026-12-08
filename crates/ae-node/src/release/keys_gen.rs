//! Offline counterpart of aeutils/priv/keys_gen. Paths are relative to cwd,
//! as they are after the original release wrapper changes to its release root.
use aes::{
    Aes256,
    cipher::{BlockEncrypt, KeyInit},
};
use rand::RngCore;
use std::{
    ffi::OsString,
    fmt, fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};
use zeroize::Zeroizing;

const DIRECTORY: &str = "generated_keys";
const PUBLIC: &str = "generated_keys/key.pub";
const SECRET: &str = "generated_keys/key";
const USAGE: &[u8] = b"Usage: keys_gen PASSWORD\n";
const EMPTY: &[u8] = b"Error: Password cannot be empty!\n\nUsage: keys_gen PASSWORD\n";
const PRESENT: &[u8] = b"Keys generation directory generated_keys already contains keys\n";

pub struct Arguments(Input);
enum Input {
    Missing,
    Empty,
    Password(Zeroizing<String>),
    Extra,
    Encoding,
}
impl fmt::Debug for Arguments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("KeysGenArguments")
    }
}
impl Arguments {
    pub(crate) fn parse(args: impl IntoIterator<Item = OsString>) -> Self {
        let mut args = args.into_iter();
        let first = args.next();
        // Native main has no clause for two or more arguments. Do not treat
        // password text such as --help as a node option.
        if args.next().is_some() {
            return Self(Input::Extra);
        }
        Self(match first {
            None => Input::Missing,
            Some(value) if value.is_empty() => Input::Empty,
            Some(value) => match value.into_string() {
                Ok(value) => Input::Password(Zeroizing::new(value)),
                Err(_) => Input::Encoding,
            },
        })
    }
}

#[derive(Debug)]
enum Error {
    Arguments,
    ArgumentEncoding,
    PasswordCharacter,
    KeyCheck,
    Io(&'static str, io::Error),
}
impl Error {
    fn exit_code(&self) -> u8 {
        127
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Arguments => f.write_str("expected exactly one password argument"),
            Self::ArgumentEncoding => f.write_str("password argument is not valid Unicode"),
            Self::PasswordCharacter => {
                f.write_str("trimmed password contains a non-byte codepoint")
            }
            Self::KeyCheck => f.write_str("generated keypair check failed"),
            Self::Io(phase, error) => write!(f, "{phase}: {error}"),
        }
    }
}

trait Files {
    fn is_dir(&mut self) -> bool;
    fn create_dir(&mut self) -> io::Result<()>;
    fn metadata(&mut self, path: &'static str) -> io::Result<()>;
    fn write(&mut self, path: &'static str, bytes: &[u8]) -> io::Result<()>;
}
struct Disk(PathBuf);
impl Files for Disk {
    fn is_dir(&mut self) -> bool {
        self.0.join(DIRECTORY).is_dir()
    }
    fn create_dir(&mut self) -> io::Result<()> {
        fs::create_dir(self.0.join(DIRECTORY))
    }
    fn metadata(&mut self, path: &'static str) -> io::Result<()> {
        // Native read_file_info follows links; only two enoent results permit
        // generation. Other metadata failures are the ordinary refusal.
        fs::metadata(self.0.join(path)).map(|_| ())
    }
    fn write(&mut self, path: &'static str, bytes: &[u8]) -> io::Result<()> {
        fs::write(self.0.join(path), bytes)
    }
}

fn whitespace(cluster: &[u32]) -> bool {
    matches!(
        cluster,
        [13, 10] | [9..=13 | 32 | 133 | 8206 | 8207 | 8232 | 8233]
    )
}
fn trim(points: &[u32]) -> &[u32] {
    use ae_codec::unicode::Profile::Otp26Unicode15;
    let mut start = 0;
    while start < points.len() {
        let n = Otp26Unicode15.first_grapheme_len(&points[start..]);
        if !whitespace(&points[start..start + n]) {
            break;
        }
        start += n;
    }
    // Mirror string:trim_t's charlist traversal: non-separator codepoints
    // advance singly, while a separator starts a native grapheme check.
    let mut index = start;
    let mut end = start;
    while index < points.len() {
        if whitespace(&points[index..index + 1]) {
            let n = Otp26Unicode15.first_grapheme_len(&points[index..]);
            if !whitespace(&points[index..index + n]) {
                end = index + n;
            }
            index += n;
        } else {
            index += 1;
            end = index;
        }
    }
    &points[start..end]
}
fn password_bytes(points: &[u32]) -> Result<Zeroizing<Vec<u8>>, Error> {
    // crypto:hash first converts the original charlist with iolist_to_binary:
    // Latin-1 codepoints become single bytes, never their UTF-8 encoding.
    let mut bytes = Zeroizing::new(Vec::with_capacity(points.len()));
    for &point in points {
        bytes.push(u8::try_from(point).map_err(|_| Error::PasswordCharacter)?);
    }
    Ok(bytes)
}
fn encrypt<const N: usize>(cipher: &Aes256, plain: &[u8; N]) -> Zeroizing<[u8; N]> {
    let mut bytes = Zeroizing::new(*plain);
    for block in bytes.chunks_exact_mut(16) {
        cipher.encrypt_block(block.into());
    }
    bytes
}
fn emit(output: &mut impl Write, bytes: &[u8], code: u8) -> Result<u8, Error> {
    output
        .write_all(bytes)
        .and_then(|()| output.flush())
        .map_err(|e| Error::Io("stdout", e))?;
    Ok(code)
}
fn execute(
    args: Arguments,
    files: &mut impl Files,
    entropy: &mut impl FnMut() -> io::Result<Zeroizing<[u8; 32]>>,
    output: &mut impl Write,
) -> Result<u8, Error> {
    let password = match args.0 {
        Input::Missing => return emit(output, USAGE, 1),
        Input::Empty => return emit(output, EMPTY, 1),
        Input::Extra => return Err(Error::Arguments),
        Input::Encoding => return Err(Error::ArgumentEncoding),
        Input::Password(password) => password,
    };
    let points = Zeroizing::new(password.chars().map(u32::from).collect::<Vec<_>>());
    let trimmed = trim(&points);
    if !files.is_dir() {
        files
            .create_dir()
            .map_err(|e| Error::Io("create generated_keys", e))?;
    }
    // Evaluate both metadata operations before deciding, as the native tuple
    // expression does. No entropy is requested on refusal.
    let present = (files.metadata(PUBLIC), files.metadata(SECRET));
    let absent =
        |result: &io::Result<()>| matches!(result, Err(e) if e.kind() == io::ErrorKind::NotFound);
    if !absent(&present.0) || !absent(&present.1) {
        return emit(output, PRESENT, 1);
    }
    let seed = entropy().map_err(|e| Error::Io("key generation", e))?;
    let signing = ae_crypto::Ed25519SecretKey::from_seed(&seed);
    let public = signing.public_key();
    let signature = signing.sign(b"random message");
    if !ae_crypto::verify_ed25519(&public, b"random message", &signature) {
        return Err(Error::KeyCheck);
    }
    let mut secret = Zeroizing::new([0; 64]);
    secret[..32].copy_from_slice(&*seed);
    secret[32..].copy_from_slice(&public.0);
    // This conversion must stay after directory/refusal/generation/check:
    // native invalid charlist hashing fails here, before either file write.
    let bytes = password_bytes(trimmed)?;
    let key = Zeroizing::new(ae_crypto::sha256(&bytes).0);
    let cipher = Aes256::new((&*key).into());
    let encrypted_public = encrypt(&cipher, &public.0);
    let encrypted_secret = encrypt(&cipher, &secret);
    // Preserve native public-then-secret write order and partial failure. Both
    // encryptions finish first; a failed second write leaves the public file.
    files
        .write(PUBLIC, &*encrypted_public)
        .map_err(|e| Error::Io("write key.pub", e))?;
    files
        .write(SECRET, &*encrypted_secret)
        .map_err(|e| Error::Io("write key", e))?;
    let encoded = ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &public.0);
    emit(
        output,
        format!("Generated keypair with encoded pubkey: {encoded}\n").as_bytes(),
        0,
    )
}
pub fn run(arguments: Arguments) -> ExitCode {
    let mut entropy = || {
        let mut seed = Zeroizing::new([0; 32]);
        rand::rngs::OsRng
            .try_fill_bytes(&mut *seed)
            .map_err(io::Error::other)?;
        Ok(seed)
    };
    match execute(
        arguments,
        &mut Disk(Path::new(".").to_path_buf()),
        &mut entropy,
        &mut io::stdout().lock(),
    ) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            // Native uncaught exceptions carry OTP stack paths. Keep their
            // failure disposition/order with a bounded local Rust diagnostic.
            let _ = writeln!(io::stderr().lock(), "keys_gen failed: {error}");
            ExitCode::from(error.exit_code())
        }
    }
}

#[cfg(test)]
mod tests;
