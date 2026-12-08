//! Owned Darwin CPU tick snapshots. Construction performs no OS acquisition.
//! This caps copied rows, not the kernel allocation or synchronous syscall time.

#[cfg(any(target_os = "macos", test))]
mod acquisition;
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
mod darwin;

pub const MAX_CPUS: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limit(usize);
impl Limit {
    pub fn new(rows: usize) -> Result<Self, Error> {
        if rows == 0 || rows > MAX_CPUS {
            Err(Error::Limit)
        } else {
            Ok(Self(rows))
        }
    }
    pub fn get(self) -> usize {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ticks {
    pub cpu: u32,
    pub user: u32,
    pub nice: u32,
    pub system: u32,
    pub idle: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Unsupported,
    HostUnavailable,
    Limit,
    Shape,
    Acquisition(i32),
    Cleanup(i32),
}

/// No task or shared baseline is created. Returned rows own their counters and
/// contain no borrowed Mach memory or port rights.
pub fn read(limit: Limit) -> Result<Vec<Ticks>, Error> {
    #[cfg(target_os = "macos")]
    {
        darwin::read(limit)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = limit;
        Err(Error::Unsupported)
    }
}
