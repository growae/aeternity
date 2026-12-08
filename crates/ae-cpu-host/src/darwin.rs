use crate::{
    Error, Limit, Ticks,
    acquisition::{self, Backend},
};
use std::{mem::size_of, ptr, slice};

// Pinned libc lacks this function. SDK ipc_space_t aliases mach_port_t and
// mach_port_name_t aliases natural_t; libSystem supplies the symbol.
// SAFETY: this declaration matches the SDK C ABI and underlying libc types.
unsafe extern "C" {
    fn mach_port_deallocate(task: libc::mach_port_t, name: libc::natural_t) -> libc::kern_return_t;
}

struct Buffer {
    pointer: libc::processor_info_array_t,
    words: u32,
    cpus: u32,
}
struct System;
#[expect(
    deprecated,
    reason = "Use the reviewed Mach helpers from pinned libc without another platform dependency"
)]
impl Backend for System {
    type Buffer = Buffer;
    fn host(&mut self) -> u32 {
        // SAFETY: no arguments; returns a send right for this call to own.
        unsafe { libc::mach_host_self() }
    }
    fn query(&mut self, host: u32) -> Result<Buffer, Error> {
        let mut cpus = 0;
        let mut pointer = ptr::null_mut();
        let mut words = 0;
        // SAFETY: the right is live and all output pointers are initialized
        // stack locals. Success transfers the VM allocation to Capture.
        let result = unsafe {
            libc::host_processor_info(
                host,
                libc::PROCESSOR_CPU_LOAD_INFO,
                &mut cpus,
                &mut pointer,
                &mut words,
            )
        };
        if result != libc::KERN_SUCCESS {
            return Err(Error::Acquisition(result));
        }
        Ok(Buffer {
            pointer,
            words,
            cpus,
        })
    }
    fn copy(&mut self, buffer: &Buffer, limit: Limit) -> Result<Vec<Ticks>, Error> {
        // Check before forming a slice or allocating any per-row Rust storage.
        acquisition::layout(buffer.cpus, buffer.words, !buffer.pointer.is_null(), limit)?;
        // SAFETY: successful host_processor_info owns this integer_t array;
        // layout checked the bounded exact four-word count and nonnull pointer.
        // Mach supplies alignment and Capture retains ownership during copy.
        let words = unsafe { slice::from_raw_parts(buffer.pointer, buffer.words as usize) };
        acquisition::copy_words(words, buffer.cpus, limit)
    }
    fn release_buffer(&mut self, buffer: Buffer) -> Result<(), Error> {
        // A null/zero allocation carries no known VM extent. Shape validation
        // rejects it; do not call vm_deallocate on an invented address/length.
        if buffer.pointer.is_null() || buffer.words == 0 {
            return Ok(());
        }
        // macOS vm_size_t/usize is 64-bit; u32 word count * four cannot overflow.
        let bytes = buffer.words as libc::vm_size_t * size_of::<libc::integer_t>();
        // SAFETY: these are the original successful kernel allocation and count,
        // including when copy was refused by a local bound. No reference remains.
        let result = unsafe {
            libc::vm_deallocate(
                libc::mach_task_self(),
                buffer.pointer as libc::vm_address_t,
                bytes,
            )
        };
        if result == libc::KERN_SUCCESS {
            Ok(())
        } else {
            Err(Error::Cleanup(result))
        }
    }
    fn release_host(&mut self, host: u32) -> Result<(), Error> {
        // SAFETY: Capture holds this one valid send right and takes it exactly
        // once before release, including during unwinding.
        let result = unsafe { mach_port_deallocate(libc::mach_task_self(), host) };
        if result == libc::KERN_SUCCESS {
            Ok(())
        } else {
            Err(Error::Cleanup(result))
        }
    }
}

pub(super) fn read(limit: Limit) -> Result<Vec<Ticks>, Error> {
    acquisition::read(&mut System, limit)
}
