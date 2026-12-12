//! Shared process termination; callers retain their exact failure status.
// Windows std::process::exit bypasses the CRT atexit profile writer. Separate
// non-inlined symbols keep the training-only flush out of ordinary/profile-use
// images without changing a shared function's instrumented control-flow hash.
#[cfg(souffle_profile_generate)]
pub(crate) use training::exit;
#[cfg(not(souffle_profile_generate))]
pub(crate) use ordinary::exit;

#[cfg(souffle_profile_generate)]
mod training {
    #[inline(never)]
    pub(crate) fn exit(code: i32) -> ! {
        unsafe {
            unsafe extern "C" {
                fn __llvm_profile_write_file() -> std::ffi::c_int;
            }
            if __llvm_profile_write_file() != 0 {
                eprintln!("[FATAL] instrumented profile flush failed");
            }
        }
        std::process::exit(code)
    }
}

#[cfg(not(souffle_profile_generate))]
mod ordinary {
    #[inline(never)]
    pub(crate) fn exit(code: i32) -> ! {
        std::process::exit(code)
    }
}
