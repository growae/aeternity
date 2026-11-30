// OTP26 pubkey_pem, pubkey_pbe and PKCS-FRAME parsing behavior.
// Copyright Ericsson AB 2008-2022. Apache-2.0: LICENSE-APACHE-2.0.
// Modified: bounded borrowed BER parsing; inspect metadata without decryption.
use super::{Error, Result};

const PKCS5: &[u8] = b"\x2a\x86\x48\x86\xf7\x0d\x01\x05";
const HMAC_SHA1: &[u8] = b"\x2a\x86\x48\x86\xf7\x0d\x02\x07";
const AES: &[u8] = b"\x60\x86\x48\x01\x65\x03\x04\x01";
const DES: &[u8] = b"\x2b\x0e\x03\x02\x07";
const DES3: &[u8] = b"\x2a\x86\x48\x86\xf7\x0d\x03\x07";
const RC2: &[u8] = b"\x2a\x86\x48\x86\xf7\x0d\x03\x02";

pub(super) fn validate(bytes: &[u8]) -> Result<()> {
    if bytes.len() > 1 << 20 {
        return Err(Error::Limit);
    }
    let mut input = bytes;
    let value = parse(&mut input, 0, &mut 8192)?;
    let [algorithm, data] = value.sequence()? else {
        return Err(Error::Invalid);
    };
    data.octets()?;
    let (oid, parameters) = algorithm.algorithm()?;
    let parameters = parameters.ok_or(Error::Invalid)?;
    match oid.strip_prefix(PKCS5) {
        Some([3 | 6 | 10 | 11]) => {
            let [salt, count] = parameters.sequence()? else {
                return Err(Error::Invalid);
            };
            if salt.octets()? != 8 {
                return Err(Error::Invalid);
            }
            count.primitive(2)?;
        }
        Some([13]) => {
            let [kdf, cipher] = parameters.sequence()? else {
                return Err(Error::Invalid);
            };
            let (oid, parameters) = kdf.algorithm()?;
            if oid.strip_prefix(PKCS5) == Some(&[12])
                && let Some(parameters) = parameters
            {
                pbkdf2(parameters)?;
            }
            let (oid, _) = cipher.algorithm()?;
            if !matches!(oid.strip_prefix(AES), Some([2 | 22 | 42]))
                && oid != DES
                && oid != DES3
                && oid != RC2
            {
                return Err(Error::Invalid);
            }
        }
        _ => return Err(Error::Invalid),
    }
    Ok(())
}

fn pbkdf2(value: &Value<'_>) -> Result<()> {
    let [salt, iterations, rest @ ..] = value.sequence()? else {
        return Err(Error::Invalid);
    };
    if salt.tag == 4 {
        salt.octets()?;
    } else {
        salt.algorithm()?;
    }
    iterations.positive()?;
    let mut rest = rest;
    if let [length, remaining @ ..] = rest
        && length.tag == 2
    {
        length.positive()?;
        rest = remaining;
    }
    if let [prf, remaining @ ..] = rest
        && prf.tag == 16
    {
        let (oid, parameters) = prf.algorithm()?;
        if oid == HMAC_SHA1
            && let Some(parameters) = parameters
            && !parameters.primitive(5)?.is_empty()
        {
            return Err(Error::Invalid);
        }
        rest = remaining;
    }
    if !rest.is_empty() {
        return Err(Error::Invalid);
    }
    Ok(())
}

struct Value<'a> {
    tag: u32,
    body: Body<'a>,
}
enum Body<'a> {
    Primitive(&'a [u8]),
    Constructed(Vec<Value<'a>>),
}
impl<'a> Value<'a> {
    fn primitive(&self, tag: u32) -> Result<&'a [u8]> {
        match self.body {
            Body::Primitive(bytes) if self.tag == tag => Ok(bytes),
            _ => Err(Error::Invalid),
        }
    }
    fn sequence(&self) -> Result<&[Value<'a>]> {
        match &self.body {
            Body::Constructed(values) if self.tag == 16 => Ok(values),
            _ => Err(Error::Invalid),
        }
    }
    fn positive(&self) -> Result<()> {
        let bytes = self.primitive(2)?;
        if bytes.first().is_some_and(|b| b & 128 == 0) && bytes.iter().any(|b| *b != 0) {
            Ok(())
        } else {
            Err(Error::Invalid)
        }
    }
    fn algorithm(&self) -> Result<(Vec<u8>, Option<&Value<'a>>)> {
        let [oid, remaining @ ..] = self.sequence()? else {
            return Err(Error::Invalid);
        };
        if remaining.len() > 1 {
            return Err(Error::Invalid);
        }
        // Normalize base-128 subidentifiers without building large integers.
        // OTP ignores an unfinished final subidentifier after complete ones.
        let bytes = oid.primitive(6)?;
        let mut canonical = Vec::new();
        let mut start = 0;
        for (index, &byte) in bytes.iter().enumerate() {
            if byte & 128 == 0 {
                while start < index && bytes[start] == 128 {
                    start += 1;
                }
                canonical.extend_from_slice(&bytes[start..=index]);
                start = index + 1;
            }
        }
        if canonical.is_empty() {
            return Err(Error::Invalid);
        }
        Ok((canonical, remaining.first()))
    }
    fn octets(&self) -> Result<usize> {
        if self.tag != 4 {
            return Err(Error::Invalid);
        }
        match &self.body {
            Body::Primitive(bytes) => Ok(bytes.len()),
            Body::Constructed(values) if !values.is_empty() => collected(values),
            Body::Constructed(_) => Err(Error::Invalid),
        }
    }
}

fn collected(values: &[Value<'_>]) -> Result<usize> {
    let mut length = 0;
    for (index, value) in values.iter().enumerate() {
        match &value.body {
            Body::Constructed(values) => length += collected(values)?,
            Body::Primitive(bytes) if value.tag == 3 && !bytes.is_empty() => {
                // Preserve OTP collect_parts' bit-string branch, including its
                // reset of bytes accumulated before the first bit-string part.
                let mut unused = 0usize;
                let mut bits = 1;
                for value in &values[index..] {
                    let bytes = value.primitive(3)?;
                    unused += usize::from(*bytes.first().ok_or(Error::Invalid)?);
                    bits += bytes.len() - 1;
                }
                return if unused <= 255 {
                    Ok(bits)
                } else {
                    Err(Error::Invalid)
                };
            }
            Body::Primitive(bytes) => length += bytes.len(),
        }
    }
    Ok(length)
}

fn take<'a>(input: &mut &'a [u8], length: usize) -> Result<&'a [u8]> {
    let (head, tail) = input.split_at_checked(length).ok_or(Error::Invalid)?;
    *input = tail;
    Ok(head)
}
fn byte(input: &mut &[u8]) -> Result<u8> {
    Ok(take(input, 1)?[0])
}

fn parse<'a>(input: &mut &'a [u8], depth: usize, remaining: &mut usize) -> Result<Value<'a>> {
    if depth > 32 || *remaining == 0 {
        return Err(Error::Limit);
    }
    *remaining -= 1;
    let first = byte(input)?;
    let constructed = first & 32 != 0;
    let mut tag = u32::from(first & 31);
    if tag == 31 {
        tag = 0;
        loop {
            let next = byte(input)?;
            tag = tag
                .checked_mul(128)
                .and_then(|v| v.checked_add(u32::from(next & 127)))
                .ok_or(Error::Limit)?;
            if next & 128 == 0 {
                break;
            }
        }
    }
    // Keep class information distinct from the universal tags used above.
    if first & 192 != 0 {
        tag = u32::MAX;
    }
    let first_length = byte(input)?;
    let indefinite = first_length == 128;
    let length = if first_length < 128 {
        usize::from(first_length)
    } else if indefinite {
        0
    } else {
        let count = usize::from(first_length & 127);
        if count > std::mem::size_of::<usize>() {
            return Err(Error::Limit);
        }
        let mut length = 0usize;
        for &byte in take(input, count)? {
            length = length
                .checked_mul(256)
                .and_then(|v| v.checked_add(byte.into()))
                .ok_or(Error::Limit)?;
        }
        length
    };
    let body = if constructed {
        let mut values = Vec::new();
        if indefinite {
            while !input.starts_with(&[0, 0]) {
                values.push(parse(input, depth + 1, remaining)?);
            }
            take(input, 2)?;
        } else {
            let mut content = take(input, length)?;
            while !content.is_empty() {
                values.push(parse(&mut content, depth + 1, remaining)?);
            }
        }
        Body::Constructed(values)
    } else {
        if indefinite {
            return Err(Error::Invalid);
        }
        Body::Primitive(take(input, length)?)
    };
    Ok(Value { tag, body })
}
