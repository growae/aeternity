// ecli:format and format_table, d9f871e3 (2019 Sean Hinde).
// Modified for Aeternity values, fixed peer columns and bounded UTF-8 output.
// Apache-2.0: repository LICENSE-APACHE-2.0.
use super::Error;
use ae_types::{Hash256, PeerPublicKey, Unsigned};
use std::{borrow::Cow, collections::BTreeMap};
pub const RESPONSE_BYTES: usize = 2 << 20;
const VALUE_BYTES: usize = 8192;
pub struct Status<'a> {
    pub genesis: Hash256,
    pub key: Hash256,
    pub peer: PeerPublicKey,
    pub height: u64,
    pub difficulty: &'a Unsigned,
    pub syncing: bool,
    pub progress: f64,
    pub version: &'a [u8],
    pub revision: &'a [u8],
    pub network: &'a [u8],
    pub peers: u64,
    pub inbound: u64,
    pub outbound: u64,
    pub pending: u64,
}
pub fn status(s: Status<'_>) -> Result<String, Error> {
    use ae_codec::api::{self, ApiType};
    let genesis = api::encode(ApiType::KeyBlockHash, s.genesis.as_ref());
    let key = api::encode(ApiType::KeyBlockHash, s.key.as_ref());
    let peer = api::encode(ApiType::PeerPubkey, s.peer.as_ref());
    fields(&[
        ("Genesis block Hash", Value::Binary(genesis.as_bytes())),
        ("Difficulty", Value::Integer(s.difficulty)),
        ("Syncing", Value::Boolean(s.syncing)),
        ("Sync progress", Value::Float(s.progress)),
        ("Node version", Value::Binary(s.version)),
        ("Node revision", Value::Binary(s.revision)),
        ("Peer count", Value::Count(s.peers)),
        ("Peer connections (inbound)", Value::Count(s.inbound)),
        ("Peer connections (outbound)", Value::Count(s.outbound)),
        ("Pending transactions count", Value::Count(s.pending)),
        ("Network id", Value::Binary(s.network)),
        ("Peer pubkey", Value::Binary(peer.as_bytes())),
        ("Top key block hash", Value::Binary(key.as_bytes())),
        ("Top block height", Value::Count(s.height)),
    ])
}
pub fn pool_summary(active: u64, visited: u64) -> Result<String, Error> {
    fields(&[
        (
            "All",
            Value::Count(active.checked_add(visited).ok_or(Error::Limit)?),
        ),
        ("Visited", Value::Count(visited)),
        ("Not visited", Value::Count(active)),
    ])
}
pub fn pool_size(size: u64) -> Result<String, Error> {
    fields(&[("All", Value::Count(size))])
}
pub fn gas_price(price: &Unsigned) -> Result<String, Error> {
    fields(&[("Expected minumum gas_price", Value::Integer(price))])
}
pub fn inspection(failures: u64, visited: bool, ttl: &num_bigint::BigInt) -> Result<String, Error> {
    fields(&[
        ("Failures", Value::Count(failures)),
        ("Visited", Value::Boolean(visited)),
        ("TTL", Value::Signed(ttl)),
    ])
}
#[derive(Clone, Copy)]
pub enum PoolError {
    NotFound,
    Accepted,
}
pub fn pool_error(error: PoolError) -> &'static str {
    match error {
        PoolError::NotFound => "Transaction not present in the TX Pool",
        PoolError::Accepted => "Transaction already accepted, no longer in TX Pool",
    }
}
#[derive(Clone, Copy)]
pub enum Value<'a> {
    Binary(&'a [u8]),
    Integer(&'a Unsigned),
    Count(u64),
    Signed(&'a num_bigint::BigInt),
    Boolean(bool),
    Float(f64),
    Undefined,
}
impl<'a> Value<'a> {
    fn text(self) -> Result<Cow<'a, str>, Error> {
        Ok(match self {
            Self::Binary(bytes) => {
                if bytes.len() > VALUE_BYTES {
                    return Err(Error::Limit);
                }
                Cow::Borrowed(std::str::from_utf8(bytes).map_err(|_| Error::UnsupportedOutput)?)
            }
            Self::Integer(n) => {
                if n.as_bytes().len() > 1024 {
                    return Err(Error::Limit);
                }
                Cow::Owned(num_bigint::BigUint::from_bytes_be(n.as_bytes()).to_string())
            }
            Self::Count(n) => Cow::Owned(n.to_string()),
            Self::Signed(n) => {
                if n.bits() > ((VALUE_BYTES - 1) * 3) as u64 {
                    return Err(Error::Limit);
                }
                Cow::Owned(n.to_string())
            }
            Self::Boolean(b) => Cow::Borrowed(if b { "true" } else { "false" }),
            Self::Float(n) => Cow::Owned(
                ae_vm_fate::diagnostic::float(n.to_bits()).map_err(|_| Error::UnsupportedOutput)?,
            ),
            Self::Undefined => Cow::Borrowed("undefined"),
        })
    }
}
fn padding(out: &mut String, width: usize, bytes: usize) {
    out.extend(std::iter::repeat_n(' ', width.saturating_sub(bytes)));
}
pub fn fields(fields: &[(&str, Value<'_>)]) -> Result<String, Error> {
    if fields.is_empty() {
        return Err(Error::UnsupportedOutput);
    }
    if fields.len() > 32 || fields.iter().any(|(k, _)| k.len() > 128) {
        return Err(Error::Limit);
    }
    let fields: BTreeMap<_, _> = fields.iter().copied().collect();
    let width = fields.keys().map(|k| k.len()).max().unwrap();
    let rows: Vec<_> = fields
        .into_iter()
        .map(|(k, v)| Ok((k, v.text()?)))
        .collect::<Result<_, Error>>()?;
    let size = rows
        .iter()
        .try_fold(0usize, |n, (_, v)| {
            n.checked_add(width + 5)?.checked_add(v.len())
        })
        .ok_or(Error::Limit)?;
    if size > RESPONSE_BYTES {
        return Err(Error::Limit);
    }
    let mut out = String::with_capacity(size);
    for (key, value) in rows {
        out.push_str(key);
        padding(&mut out, width, key.len());
        out.push_str(" : ");
        out.push_str(&value);
        out.push_str("\r\n");
    }
    Ok(out)
}
pub struct Peer<'a> {
    pub host: &'a [u8],
    pub port: Option<&'a ae_p2p::address::Port>,
    pub key: PeerPublicKey,
}
pub fn peers(peers: &[Peer<'_>]) -> Result<String, Error> {
    use ae_codec::api::{self, ApiType};
    if peers.is_empty() {
        return Ok("No peers found\r\n".into());
    }
    if peers.len() > 1024 {
        return Err(Error::Limit);
    }
    // Captured OTP 26 atom-map order is port, host, pubkey. Native maps do not
    // promise this order across VMs; the Rust interface makes it deterministic.
    let mut widths = [4, 4, 6];
    let mut rows = Vec::with_capacity(peers.len());
    let mut retained = 0usize;
    for peer in peers {
        // Address ports retain bounded canonical signed decimal, including
        // values unsuitable for an actual transport endpoint.
        let port = Cow::Borrowed(peer.port.map_or("undefined", |p| p.as_decimal()));
        let host = Value::Binary(peer.host).text()?;
        let public = api::encode(ApiType::PeerPubkey, peer.key.as_ref());
        retained = retained
            .checked_add(port.len() + host.len() + public.len())
            .ok_or(Error::Limit)?;
        if retained > 1 << 20 {
            return Err(Error::Limit);
        }
        let values = [port, host, Cow::Owned(public)];
        for (w, v) in widths.iter_mut().zip(&values) {
            *w = (*w).max(v.len());
        }
        rows.push(values);
    }
    let row_size = widths.iter().sum::<usize>() + 4;
    let bytes = row_size.checked_mul(rows.len() + 2).ok_or(Error::Limit)?;
    if bytes > RESPONSE_BYTES {
        return Err(Error::Limit);
    }
    let mut out = String::with_capacity(bytes);
    for row in [
        vec!["port", "host", "pubkey"],
        vec!["----", "----", "------"],
    ] {
        write_row(&mut out, row.into_iter(), &widths);
    }
    for row in rows {
        write_row(&mut out, row.iter().map(|s| s.as_ref()), &widths);
    }
    Ok(out)
}
fn write_row<'a>(out: &mut String, values: impl Iterator<Item = &'a str>, widths: &[usize; 3]) {
    for (i, value) in values.enumerate() {
        out.push_str(value);
        if i < 2 {
            padding(out, widths[i] + 1, value.len());
        }
    }
    out.push_str("\r\n");
}
