use crate::{Error, Limit, Ticks};
use std::io::{self, BufRead};

// Original cpu_sup.c uses fgets with BUFFERSIZE=256. Reject a longer logical
// line explicitly rather than treating its suffix as another CPU record.
const LINE_BYTES: usize = 255;

#[cfg(target_os = "linux")]
pub(super) fn read(limit: Limit) -> Result<Vec<Ticks>, Error> {
    let online = crate::linux_os::online()?;
    check_online(online, limit)?;
    let file = std::fs::File::open("/proc/stat").map_err(io_error)?;
    let mut reader = io::BufReader::with_capacity(LINE_BYTES + 1, file);
    parse(&mut reader, online, limit)
}

fn io_error(error: io::Error) -> Error {
    // Preserve actual OS codes. An injected/non-OS reader error is a local
    // shape failure, without fabricating a native errno.
    error
        .raw_os_error()
        .map(Error::Acquisition)
        .unwrap_or(Error::Shape)
}

fn check_online(online: usize, limit: Limit) -> Result<(), Error> {
    if online > limit.get() {
        Err(Error::Limit)
    } else if online == 0 {
        Err(Error::Shape)
    } else {
        Ok(())
    }
}

fn line(reader: &mut impl BufRead, buffer: &mut [u8; LINE_BYTES]) -> Result<Option<usize>, Error> {
    let mut used = 0;
    loop {
        let input = reader.fill_buf().map_err(io_error)?;
        if input.is_empty() {
            return Ok(if used == 0 { None } else { Some(used) });
        }
        if used == buffer.len() {
            return Err(Error::Limit);
        }
        let newline = input.iter().position(|byte| *byte == b'\n');
        let available = newline.map_or(input.len(), |index| index + 1);
        let copied = available.min(buffer.len() - used);
        buffer[used..used + copied].copy_from_slice(&input[..copied]);
        used += copied;
        reader.consume(copied);
        if newline.is_some() && copied == available {
            return Ok(Some(used));
        }
    }
}

fn unsigned(bytes: &[u8]) -> Result<u64, Error> {
    if bytes.is_empty() {
        return Err(Error::Shape);
    }
    bytes.iter().try_fold(0_u64, |value, byte| {
        if !byte.is_ascii_digit() {
            return Err(Error::Shape);
        }
        value
            .checked_mul(10)
            .and_then(|value| value.checked_add(u64::from(byte - b'0')))
            .ok_or(Error::Shape)
    })
}

fn row(bytes: &[u8]) -> Result<Ticks, Error> {
    let mut fields = bytes
        .split(|byte| byte.is_ascii_whitespace())
        .filter(|field| !field.is_empty());
    let id = fields
        .next()
        .and_then(|field| field.strip_prefix(b"cpu"))
        .ok_or(Error::Shape)?;
    let cpu = u32::try_from(unsigned(id)?).map_err(|_| Error::Shape)?;
    let mut next = || {
        fields
            .next()
            .ok_or(Error::Shape)
            .and_then(unsigned)
            .map(|value| value as u32)
    };
    // C reads unsigned long long then sends unsigned-int words; preserve low
    // 32 bits. Later guest/guest_nice fields are not separately charged.
    Ok(Ticks {
        cpu,
        user: next()?,
        nice: next()?,
        system: next()?,
        idle: next()?,
        wait: next()?,
        hard_irq: next()?,
        soft_irq: next()?,
        steal: next()?,
    })
}

fn parse(reader: &mut impl BufRead, online: usize, limit: Limit) -> Result<Vec<Ticks>, Error> {
    check_online(online, limit)?;
    let mut buffer = [0_u8; LINE_BYTES];
    // Original ignores the aggregate row and consumes exactly online CPU rows.
    line(reader, &mut buffer)?.ok_or(Error::Shape)?;
    let mut rows = Vec::with_capacity(online);
    for _ in 0..online {
        let length = line(reader, &mut buffer)?.ok_or(Error::Shape)?;
        rows.push(row(&buffer[..length])?);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests;
