use crate::Error;

pub(super) fn online() -> Result<usize, Error> {
    // SAFETY: sysconf has no pointer arguments. This native selector reports
    // online CPUs, not process affinity/cgroup parallelism.
    let count = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
    if count <= 0 {
        Err(Error::HostUnavailable)
    } else {
        usize::try_from(count).map_err(|_| Error::Limit)
    }
}
