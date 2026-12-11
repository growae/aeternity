use super::{Cpu, Error};

fn microseconds(seconds: impl TryInto<u64>, fraction: impl TryInto<u64>) -> Result<u64, Error> {
    let seconds = seconds.try_into().map_err(|_| Error::Shape)?;
    let fraction = fraction.try_into().map_err(|_| Error::Shape)?;
    if !(0..1_000_000).contains(&fraction) {
        return Err(Error::Shape);
    }
    seconds
        .checked_mul(1_000_000)
        .and_then(|n| n.checked_add(fraction))
        .ok_or(Error::Limit)
}

pub(super) fn cpu() -> Result<Cpu, Error> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: a correctly aligned, writable rusage is supplied. RUSAGE_SELF
    // includes all this process's threads and excludes waited-for children.
    let code = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if code != 0 {
        return Err(Error::Io(std::io::Error::last_os_error().kind()));
    }
    // SAFETY: a successful getrusage initialized the complete output structure.
    let usage = unsafe { usage.assume_init() };
    Ok(Cpu {
        user_us: microseconds(usage.ru_utime.tv_sec, usage.ru_utime.tv_usec)?,
        system_us: microseconds(usage.ru_stime.tv_sec, usage.ru_stime.tv_usec)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cpu_time_units_and_invalid_kernel_values_are_explicit() {
        assert_eq!(microseconds(3, 123_456), Ok(3_123_456));
        assert_eq!(microseconds(0, 0), Ok(0));
        assert_eq!(microseconds(-1, 0), Err(Error::Shape));
        assert_eq!(microseconds(1, -1), Err(Error::Shape));
        assert_eq!(microseconds(1, 1_000_000), Err(Error::Shape));
        assert_eq!(microseconds(i64::MAX, 0), Err(Error::Limit));
    }
}
