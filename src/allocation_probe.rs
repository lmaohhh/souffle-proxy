//! Test-image-only scoped allocation accounting. Absent from every product build.
use std::{
    alloc::{GlobalAlloc, Layout},
    cell::Cell,
};
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Counts {
    pub allocations: u64,
    pub requested_bytes: u64,
}
thread_local! { static COUNTS: Cell<Option<Counts>> = const { Cell::new(None) }; }
pub(crate) struct Counting;
fn record(bytes: usize) {
    let _ = COUNTS.try_with(|slot| {
        if let Some(mut counts) = slot.get() {
            counts.allocations += 1;
            counts.requested_bytes += bytes as u64;
            slot.set(Some(counts));
        }
    });
}
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { mimalloc::MiMalloc.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { mimalloc::MiMalloc.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { mimalloc::MiMalloc.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        unsafe { mimalloc::MiMalloc.realloc(ptr, layout, size) }
    }
}
pub(crate) fn measure<T>(f: impl FnOnce() -> T) -> (T, Counts, u128) {
    COUNTS.with(|slot| {
        assert!(slot.get().is_none());
        slot.set(Some(Counts::default()));
    });
    let started = std::time::Instant::now();
    let result = f();
    let nanos = started.elapsed().as_nanos();
    let counts = COUNTS.with(|slot| slot.replace(None).unwrap());
    (result, counts, nanos)
}
