// OTP26 httpc_response/http_response/http_chunk behavior.
// Copyright Ericsson AB 2004-2023. Apache-2.0: LICENSE-APACHE-2.0.
// Modified: bounded owned Rust parsing for the schema-fetch worker.
use ae_sync::http::{Error, Limits, Received, Response};
use std::{future::poll_fn, pin::Pin};
use tokio::io::{AsyncRead, ReadBuf};

#[cfg(test)]
mod tests;

type Result<T> = std::result::Result<T, Error>;

#[derive(Clone)]
struct Fields {
    length: Vec<u8>,
    transfer: Option<Vec<u8>>,
    location: Option<String>,
    retry: Option<String>,
}
impl Default for Fields {
    fn default() -> Self {
        Self {
            length: b"-1".to_vec(),
            transfer: None,
            location: None,
            retry: None,
        }
    }
}
fn spaces(mut value: &[u8]) -> &[u8] {
    while value.first() == Some(&b' ') {
        value = &value[1..];
    }
    while value.last() == Some(&b' ') {
        value = &value[..value.len() - 1];
    }
    value
}
fn lines(mut raw: &[u8]) -> Result<Vec<&[u8]>> {
    let mut result = Vec::new();
    if raw.is_empty() {
        return Ok(result);
    }
    loop {
        if result.len() == 64 {
            return Err(Error::Limit);
        }
        if let Some(end) = raw.windows(2).position(|w| w == b"\r\n") {
            result.push(&raw[..end]);
            raw = &raw[end + 2..];
        } else {
            result.push(raw);
            return Ok(result);
        }
    }
}
fn fields(raw: &[u8], mut result: Fields) -> Result<Fields> {
    let mut folded = Vec::new();
    // OTP unfolds reversed lines and overwrites its header record: the first
    // occurrence on the wire wins, including when a later value is invalid.
    for line in lines(raw)?.into_iter().rev() {
        if matches!(line.first(), Some(b' ' | b'\t')) {
            folded.push(&line[1..]);
            continue;
        }
        let mut unfolded = line.to_vec();
        for part in folded.drain(..).rev() {
            unfolded.push(b' ');
            unfolded.extend_from_slice(part);
        }
        let colon = unfolded
            .iter()
            .position(|b| *b == b':')
            .ok_or(Error::Http)?;
        let name = spaces(&unfolded[..colon]);
        let value = spaces(&unfolded[colon + 1..]);
        if name.eq_ignore_ascii_case(b"content-length") {
            result.length = value.to_vec();
        } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
            result.transfer = Some(value.to_vec());
        } else if name.eq_ignore_ascii_case(b"location") {
            result.location = Some(text(value)?);
        } else if name.eq_ignore_ascii_case(b"retry-after") {
            result.retry = Some(text(value)?);
        }
    }
    Ok(result)
}
fn text(bytes: &[u8]) -> Result<String> {
    if bytes.len() > 4096 {
        return Err(Error::Limit);
    }
    // Native HTTP header values are byte lists, not UTF-8 strings.
    Ok(bytes.iter().map(|b| char::from(*b)).collect())
}
fn integer(bytes: &[u8], radix: u32) -> Result<(bool, usize)> {
    let (negative, digits) = match bytes.first() {
        Some(b'-') => (true, &bytes[1..]),
        Some(b'+') => (false, &bytes[1..]),
        _ => (false, bytes),
    };
    if digits.is_empty() || !digits.iter().all(|b| char::from(*b).is_digit(radix)) {
        return Err(Error::Http);
    }
    let mut number = 0usize;
    for digit in digits {
        number = number
            .checked_mul(radix as usize)
            .and_then(|n| n.checked_add(char::from(*digit).to_digit(radix).unwrap() as usize))
            .ok_or(Error::Limit)?;
    }
    Ok((negative && number != 0, number))
}
fn length(bytes: &[u8]) -> Result<Option<usize>> {
    match integer(bytes, 10)? {
        (true, 1) => Ok(None),
        (false, n) => Ok(Some(n)),
        _ => Err(Error::Http),
    }
}
fn ending(raw: &[u8], loose: bool) -> Option<(usize, usize)> {
    for i in 0..raw.len() {
        if raw[i..].starts_with(b"\r\n\r\n") {
            return Some((i, i + 4));
        }
        if loose && raw[i..].starts_with(b"\r\n\n") {
            return Some((i, i + 3));
        }
        if loose && raw[i..].starts_with(b"\n\n") {
            return Some((i, i + 2));
        }
    }
    None
}
struct Head {
    status: u16,
    end: usize,
    fields: Fields,
}
fn header(raw: &[u8], maximum: usize) -> Result<Option<Head>> {
    let Some(version) = raw.iter().position(|b| *b == b' ') else {
        return Ok(None);
    };
    if !raw[..version].starts_with(b"HTTP/") {
        return Err(Error::Http);
    }
    let rest = &raw[version + 1..];
    let Some(code) = rest.iter().position(|b| *b == b' ') else {
        return Ok(None);
    };
    let (negative, number) = integer(&rest[..code], 10).map_err(|_| Error::Http)?;
    let status = if negative {
        0
    } else {
        u16::try_from(number).unwrap_or(0)
    };
    let reason = version + 1 + code + 1;
    let Some(lf) = raw[reason..].iter().position(|b| *b == b'\n') else {
        return Ok(None);
    };
    let start = reason + lf + 1;
    let tail = &raw[start..];
    let (header_end, end) = if tail.starts_with(b"\r\n") {
        (0, 2)
    } else if tail.starts_with(b"\n") {
        (0, 1)
    } else if let Some(end) = ending(tail, true) {
        end
    } else {
        return Ok(None);
    };
    if start + end > maximum {
        return Err(Error::Limit);
    }
    let fields = fields(&tail[..header_end], Fields::default())?;
    if fields
        .transfer
        .as_ref()
        .is_some_and(|v| v.eq_ignore_ascii_case(b"chunked"))
        && fields.length != b"-1"
    {
        return Err(Error::Http);
    }
    Ok(Some(Head {
        status,
        end: start + end,
        fields,
    }))
}
enum Framing {
    Length(usize),
    Close,
    Chunked(Chunks),
}
fn framing(fields: &Fields, limits: &Limits) -> Result<Framing> {
    match fields.transfer.as_deref() {
        Some(v) if v.eq_ignore_ascii_case(b"chunked") => Ok(Framing::Chunked(Chunks::default())),
        None => unchunked(fields, limits),
        Some(v) if v.eq_ignore_ascii_case(b"identity") => unchunked(fields, limits),
        _ => Err(Error::Http),
    }
}
fn unchunked(fields: &Fields, limits: &Limits) -> Result<Framing> {
    match length(&fields.length)? {
        None => Ok(Framing::Close),
        Some(n) if n <= limits.body_bytes => Ok(Framing::Length(n)),
        _ => Err(Error::Limit),
    }
}
#[derive(Default)]
struct Chunks {
    offset: usize,
    next: Option<usize>,
    trailers: bool,
    body: Vec<u8>,
}
impl Chunks {
    fn advance(
        &mut self,
        raw: &[u8],
        limits: &Limits,
        fields: &mut Fields,
    ) -> Result<Option<usize>> {
        loop {
            let tail = &raw[self.offset..];
            if self.trailers {
                let (end, consumed) = if tail.starts_with(b"\r\n") {
                    (0, 2)
                } else if let Some(end) = ending(tail, false) {
                    end
                } else {
                    if tail.len() > limits.header_bytes {
                        return Err(Error::Limit);
                    }
                    return Ok(None);
                };
                if consumed > limits.header_bytes {
                    return Err(Error::Limit);
                }
                fields.length = self.body.len().to_string().into_bytes();
                *fields = self::fields(&tail[..end], fields.clone())?;
                return Ok(Some(self.offset + consumed));
            }
            if let Some(n) = self.next {
                if tail.len() < n + 2 {
                    return Ok(None);
                }
                if &tail[n..n + 2] != b"\r\n" {
                    return Err(Error::Http);
                }
                self.body.extend_from_slice(&tail[..n]);
                self.offset += n + 2;
                self.next = None;
            } else {
                let end = match tail.windows(2).position(|w| w == b"\r\n") {
                    Some(n) if n <= 1024 => n,
                    None if tail.len() <= 1024 => return Ok(None),
                    _ => return Err(Error::Limit),
                };
                let prefix = tail[..end].split(|b| *b == b';').next().unwrap();
                // OTP strips trailing spaces only, before base-16 conversion.
                let size = &prefix
                    [..prefix.len() - prefix.iter().rev().take_while(|b| **b == b' ').count()];
                let (negative, n) = integer(size, 16)?;
                if negative {
                    return Err(Error::Http);
                }
                if n > limits.body_bytes.saturating_sub(self.body.len()) {
                    return Err(Error::Limit);
                }
                self.offset += end + 2;
                if n == 0 {
                    self.trailers = true;
                } else {
                    self.next = Some(n);
                }
            }
        }
    }
}
pub(super) async fn read<S: AsyncRead + Unpin>(
    stream: &mut S,
    limits: &Limits,
) -> Result<Received> {
    let wire_limit = limits
        .body_bytes
        .checked_add(limits.header_bytes)
        .and_then(|n| n.checked_mul(2))
        .ok_or(Error::Limit)?;
    let mut wire_bytes = 0usize;
    let mut header_bytes = 0usize;
    let mut interim = 0usize;
    let mut raw = Vec::new();
    let mut parsed: Option<(Head, Framing)> = None;
    let mut eof = false;
    loop {
        if parsed.is_none() {
            if let Some(head) = header(&raw, limits.header_bytes.saturating_sub(header_bytes))? {
                header_bytes = header_bytes.checked_add(head.end).ok_or(Error::Limit)?;
                if header_bytes > limits.header_bytes {
                    return Err(Error::Limit);
                }
                let informational = (100..200).contains(&head.status);
                if informational {
                    interim += 1;
                    if interim > 16 {
                        return Err(Error::Limit);
                    }
                }
                if (informational || matches!(head.status, 204 | 304))
                    && head.fields.transfer.as_deref() != Some(b"chunked")
                {
                    if informational {
                        raw.drain(..head.end);
                        continue;
                    }
                    return Ok(Received {
                        response: Response {
                            status: head.status,
                            body: Vec::new(),
                        },
                        location: head.fields.location,
                        retry_after: head.fields.retry,
                    });
                }
                let framing = framing(&head.fields, limits)?;
                parsed = Some((head, framing));
            } else if raw.len() > limits.header_bytes.saturating_sub(header_bytes) {
                return Err(Error::Limit);
            }
        }
        if let Some((head, framing)) = &mut parsed {
            let body = &raw[head.end..];
            let complete = match framing {
                Framing::Length(n) if body.len() >= *n => Some(body[..*n].to_vec()),
                Framing::Length(_) => None,
                Framing::Close => {
                    if body.len() > limits.body_bytes {
                        return Err(Error::Limit);
                    }
                    eof.then(|| body.to_vec())
                }
                Framing::Chunked(chunks) => {
                    if let Some(end) = chunks.advance(body, limits, &mut head.fields)? {
                        let surplus = &body[end..];
                        if (100..200).contains(&head.status) {
                            let mut next = std::mem::take(&mut chunks.body);
                            next.extend_from_slice(surplus);
                            raw = next;
                            parsed = None;
                            continue;
                        }
                        let available = chunks
                            .body
                            .len()
                            .checked_add(surplus.len())
                            .ok_or(Error::Limit)?;
                        let n =
                            length(&head.fields.length)?.map_or(available, |n| n.min(available));
                        if n > limits.body_bytes {
                            return Err(Error::Limit);
                        }
                        let mut result = Vec::with_capacity(n);
                        result.extend_from_slice(&chunks.body[..n.min(chunks.body.len())]);
                        if n > chunks.body.len() {
                            result.extend_from_slice(&surplus[..n - chunks.body.len()]);
                        }
                        Some(result)
                    } else {
                        None
                    }
                }
            };
            if let Some(mut body) = complete {
                if matches!(head.status, 204 | 304) {
                    body.clear();
                }
                return Ok(Received {
                    response: Response {
                        status: head.status,
                        body,
                    },
                    location: head.fields.location.clone(),
                    retry_after: head.fields.retry.clone(),
                });
            }
        }
        if eof {
            return Err(Error::Http);
        }
        let mut buffer = [0; 4096];
        let mut target = ReadBuf::new(&mut buffer);
        poll_fn(|cx| Pin::new(&mut *stream).poll_read(cx, &mut target)).await?;
        let n = target.filled().len();
        if n > wire_limit.saturating_sub(wire_bytes) {
            return Err(Error::Limit);
        }
        wire_bytes += n;
        raw.extend_from_slice(&buffer[..n]);
        eof = n == 0;
    }
}
