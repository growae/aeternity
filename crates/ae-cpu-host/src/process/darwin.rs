use super::{DiskIo, Error, Memory};
use std::mem::{MaybeUninit, size_of};

pub(super) fn memory() -> Result<Memory, Error> {
    let mut task = MaybeUninit::<libc::proc_taskinfo>::uninit();
    let bytes = size_of::<libc::proc_taskinfo>() as i32;
    // SAFETY: getpid selects this process. PROC_PIDTASKINFO writes the supplied
    // aligned task-info buffer and returns its initialized byte count.
    let count = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDTASKINFO,
            0,
            task.as_mut_ptr().cast(),
            bytes,
        )
    };
    if count <= 0 {
        return Err(Error::Io(std::io::Error::last_os_error().kind()));
    }
    if count != bytes {
        return Err(Error::Shape);
    }
    // SAFETY: proc_pidinfo returned the exact complete structure size.
    let task = unsafe { task.assume_init() };
    let threads = u64::try_from(task.pti_threadnum).map_err(|_| Error::Shape)?;
    if threads == 0 {
        return Err(Error::Shape);
    }
    Ok(Memory {
        resident_bytes: task.pti_resident_size,
        virtual_bytes: task.pti_virtual_size,
        threads,
    })
}

pub(super) fn disk_io() -> Result<DiskIo, Error> {
    let mut usage = MaybeUninit::<libc::rusage_info_v2>::uninit();
    // SAFETY: libproc's buffer parameter is historically typed as void **;
    // the SDK contract requires the address of the flavor-specific structure,
    // not a pointer to a pointer. V2 selects exactly this initialized extent.
    let code = unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V2,
            usage.as_mut_ptr().cast(),
        )
    };
    if code != 0 {
        return Err(Error::Io(std::io::Error::last_os_error().kind()));
    }
    // SAFETY: successful V2 acquisition initialized rusage_info_v2.
    let usage = unsafe { usage.assume_init() };
    Ok(DiskIo {
        read_bytes: usage.ri_diskio_bytesread,
        write_bytes: usage.ri_diskio_byteswritten,
    })
}
