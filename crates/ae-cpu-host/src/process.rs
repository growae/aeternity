//! Measurements from this OS process's accounting interfaces. These are
//! not BEAM process counts, allocator categories, or language-runtime I/O.
//! Groups are sampled separately, so the result is not an atomic snapshot.
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
mod darwin;
#[cfg(any(target_os = "linux", test))]
mod linux;
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[allow(unsafe_code)]
mod unix;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Unsupported,
    Io(std::io::ErrorKind),
    Shape,
    Limit,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Memory {
    /// OS resident bytes, including shared pages; Linux VmRSS is approximate.
    pub resident_bytes: u64,
    pub virtual_bytes: u64,
    pub threads: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cpu {
    /// Cumulative getrusage(RUSAGE_SELF) time, in microseconds.
    pub user_us: u64,
    pub system_us: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskIo {
    /// Kernel-accounted storage I/O. This excludes socket traffic and is not
    /// the byte count returned by read/write calls satisfied from page cache.
    /// Linux /proc/self/io also includes waited-for children's I/O and does
    /// not subtract cancelled writes; platform accounting rules differ.
    pub read_bytes: u64,
    pub write_bytes: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Snapshot {
    pub memory: Result<Memory, Error>,
    pub cpu: Result<Cpu, Error>,
    pub disk_io: Result<DiskIo, Error>,
}

/// Each unavailable group carries its error; missing measurements are never
/// represented by zero. Reads allocate at most 16 KiB + 1 per Linux proc file.
/// Kernel calls are synchronous and have no user-space cancellation deadline.
pub fn read() -> Snapshot {
    #[cfg(target_os = "macos")]
    {
        Snapshot {
            memory: darwin::memory(),
            cpu: unix::cpu(),
            disk_io: darwin::disk_io(),
        }
    }
    #[cfg(target_os = "linux")]
    {
        Snapshot {
            memory: linux::memory(),
            cpu: unix::cpu(),
            disk_io: linux::disk_io(),
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        Snapshot {
            memory: Err(Error::Unsupported),
            cpu: Err(Error::Unsupported),
            disk_io: Err(Error::Unsupported),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn current_process_has_memory_threads_and_monotonic_cpu() {
        let before = read();
        let memory = before.memory.unwrap();
        assert!(memory.resident_bytes > 0 && memory.virtual_bytes >= memory.resident_bytes);
        assert!(memory.threads > 0);
        let mut work = std::hint::black_box(1_u64);
        for i in 0..100_000 {
            work = std::hint::black_box(work.wrapping_mul(31).wrapping_add(i));
        }
        std::hint::black_box(work);
        let after = read();
        let a = before.cpu.unwrap();
        let b = after.cpu.unwrap();
        assert!(b.user_us >= a.user_us && b.system_us >= a.system_us);
        // I/O may be unavailable on Linux without CONFIG_TASK_IO_ACCOUNTING.
        if let (Ok(a), Ok(b)) = (before.disk_io, after.disk_io) {
            assert!(b.read_bytes >= a.read_bytes && b.write_bytes >= a.write_bytes);
        }
        #[cfg(target_os = "macos")]
        assert!(after.disk_io.is_ok());
    }
}
