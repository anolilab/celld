// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A per-isolate ceiling on `ArrayBuffer` backing-store memory.
//!
//! V8's default ArrayBuffer allocator is `malloc`, so `new ArrayBuffer(n)` in a
//! guest was an unbounded allocation inside the shared process:
//! `near_heap_limit` extends the V8 heap and never fails the allocation, and
//! backing stores are external memory, not heap. A loop of
//! `new Uint8Array(8 << 20)` therefore grew the node without limit while the
//! isolate's heap stayed near empty.
//!
//! Each isolate now gets an allocator of its own
//! (`CreateParams::array_buffer_allocator`) that charges every backing store to
//! a [`BackingStoreBudget`] and returns null past the cap. V8 turns that null
//! into `RangeError: Array buffer allocation failed` at the allocation site, so
//! the guest sees a catchable failure rather than the process growing. Freeing
//! a store (garbage collection) releases its bytes, so an isolate that churns
//! buffers is never refused for memory it no longer holds.
//!
//! Two facts about V8 152 shape the coverage:
//!
//! - `v8::ArrayBuffer::New` on the **embedder** API aborts the process when the
//!   allocator returns null (`FatalProcessOutOfMemory: v8::ArrayBuffer::New`),
//!   so the host may not allocate backing stores that way once a cap exists.
//!   [`host_store`] hands V8 a store built from the host's own `Vec`, charged
//!   to the same budget and refused in Rust with a `RangeError` instead.
//! - Resizable `ArrayBuffer`s, growable `SharedArrayBuffer`s and
//!   `WebAssembly.Memory` do **not** reach the embedder allocator: V8 backs them
//!   with the platform page allocator, by design. No allocator hook can refuse a
//!   `resize` or `grow`, so this budget does not cover them. They are the
//!   documented gap (`docs/limitations.md`); a page-allocator hook in rusty_v8
//!   is the change that would cover them.
//!
//! The invariants this module keeps:
//!
//! - one isolate's accounting never charges another's: the budget travels with
//!   the allocator V8 holds for that isolate, and every store is freed by the
//!   deleter that charged it;
//! - an allocation past the cap fails closed: the reservation is refused before
//!   memory is taken;
//! - the process never aborts: every host-created store is charged in Rust
//!   before it exists, and the only null return V8 can see is from a JS
//!   allocation, which V8 handles by throwing.

use std::ffi::c_void;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Backing-store ceiling as a multiple of the isolate's V8 heap limit, used when
/// `CELLD_V8_EXTERNAL_LIMIT_MB` is unset.
///
/// Four times the heap leaves room for everything one request legitimately holds
/// at once (a 64 MiB request body or `/tmp` read, a 32 MiB WebSocket message, a
/// decompression output, and a copy of any of them) and still bounds one
/// isolate to five heap limits in total. The Cloudflare Workers isolate limit is
/// 128 MB for heap and buffers together.
pub(super) const EXTERNAL_LIMIT_HEAP_MULTIPLE: usize = 4;

/// The backing-store ceiling for an isolate whose V8 heap limit is `heap_limit`
/// bytes.
///
/// `CELLD_V8_EXTERNAL_LIMIT_MB` overrides the multiple. It is validated at
/// startup like `CELLD_V8_HEAP_LIMIT_MB`, so the multiplication cannot overflow.
pub(super) fn external_limit_bytes(heap_limit: usize) -> usize {
    crate::env_vars::positive::<usize>("CELLD_V8_EXTERNAL_LIMIT_MB")
        .expect("validated CELLD_V8_EXTERNAL_LIMIT_MB")
        .map(|megabytes| {
            megabytes
                .checked_mul(1024 * 1024)
                .expect("validated CELLD_V8_EXTERNAL_LIMIT_MB range")
        })
        .unwrap_or_else(|| heap_limit.saturating_mul(EXTERNAL_LIMIT_HEAP_MULTIPLE))
}

/// One isolate's backing-store accounting: what it may hold and what it holds.
///
/// Shared by the allocator V8 calls and by the host's own stores, so both draw
/// on the same budget. Atomics rather than locks: V8 may free a store from a
/// collection on another thread, and an allocator callback may not block or call
/// back into V8.
pub(super) struct BackingStoreBudget {
    /// The ceiling, in bytes. Atomic only so a test can lower it for one isolate
    /// without a second constructor; production never writes it.
    cap: AtomicUsize,
    used: AtomicUsize,
}

impl BackingStoreBudget {
    pub(super) fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            cap: AtomicUsize::new(cap),
            used: AtomicUsize::new(0),
        })
    }

    pub(super) fn cap(&self) -> usize {
        self.cap.load(Ordering::Relaxed)
    }

    /// Lower (or raise) the ceiling. Test-only: a guest test that filled four
    /// heap limits of buffers would hold half a gigabyte per test in parallel.
    #[cfg(test)]
    pub(super) fn set_cap(&self, cap: usize) {
        self.cap.store(cap, Ordering::Relaxed);
    }

    pub(super) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    /// The bytes held as a share of the cap.
    pub(super) fn used_share(&self) -> f64 {
        let cap = self.cap();
        if cap == 0 {
            return 1.0;
        }
        self.used() as f64 / cap as f64
    }

    /// Whether `len` more bytes would fit under the cap now.
    pub(super) fn fits(&self, len: usize) -> bool {
        self.used()
            .checked_add(len)
            .is_some_and(|next| next <= self.cap())
    }

    /// Reserve `len` bytes, or refuse.
    ///
    /// A compare-exchange loop, not a fetch-add followed by a check: two
    /// concurrent allocations must not both see room for the last bytes.
    pub(super) fn try_reserve(&self, len: usize) -> bool {
        let mut used = self.used.load(Ordering::Relaxed);
        loop {
            let Some(next) = used.checked_add(len) else {
                return false;
            };
            if next > self.cap() {
                return false;
            }
            match self
                .used
                .compare_exchange_weak(used, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => return true,
                Err(actual) => used = actual,
            }
        }
    }

    pub(super) fn release(&self, len: usize) {
        let _ = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |used| {
                Some(used.saturating_sub(len))
            });
    }
}

/// A host-owned store this isolate's budget refused.
///
/// Deliberately a value, not a scheduled V8 exception: V8 forbids running
/// JavaScript operations once an exception is pending, and a conversion may have
/// to abandon a half-built row, batch or argument list. The caller decides how
/// the guest learns about it (a rejected promise, a throw at the op boundary, or
/// an error on an internal reply channel) and stops touching V8 until it has.
#[derive(Clone, Copy, Debug)]
pub(super) struct HostStoreRefusal {
    /// The ceiling the bytes would have crossed, for the guest-facing message.
    pub(super) cap: usize,
    /// The bytes the refused store would have held.
    pub(super) requested: usize,
}

impl std::fmt::Display for HostStoreRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "Array buffer allocation failed: the isolate's ArrayBuffer memory \
             budget is exhausted ({} MiB, see CELLD_V8_EXTERNAL_LIMIT_MB); free \
             buffers before allocating more",
            self.cap / (1024 * 1024)
        )
    }
}

impl std::error::Error for HostStoreRefusal {}

/// Backing-store alignment. V8 asks for at least 8-byte alignment (a
/// `Float64Array` view over the store); the system allocator provides more.
const ALIGN: usize = 8;

fn layout(len: usize) -> Option<std::alloc::Layout> {
    std::alloc::Layout::from_size_align(len, ALIGN).ok()
}

/// What a zero-length store's `free` sees. V8 does not call the allocator for an
/// empty `ArrayBuffer` in 152, but the vtable must still answer one, and the
/// pointer must be non-null and freeable: `free` ignores it and `dealloc` is
/// never reached with a zero-size layout.
fn empty_pointer() -> *mut c_void {
    std::ptr::NonNull::<u8>::dangling().as_ptr().cast()
}

fn allocate(budget: &BackingStoreBudget, len: usize, zeroed: bool) -> *mut c_void {
    if len == 0 {
        return empty_pointer();
    }
    if !budget.try_reserve(len) {
        return std::ptr::null_mut();
    }
    let Some(layout) = layout(len) else {
        // Unreachable for a valid `usize` length the budget admitted, but must
        // not abort: a null return is the allocator's only failure.
        budget.release(len);
        return std::ptr::null_mut();
    };
    // SAFETY: `len` is non-zero, so the layout has a non-zero size.
    let pointer = unsafe {
        if zeroed {
            std::alloc::alloc_zeroed(layout)
        } else {
            std::alloc::alloc(layout)
        }
    };
    if pointer.is_null() {
        budget.release(len);
        return std::ptr::null_mut();
    }
    pointer.cast()
}

unsafe extern "C" fn allocate_zeroed(budget: &BackingStoreBudget, len: usize) -> *mut c_void {
    allocate(budget, len, true)
}

unsafe extern "C" fn allocate_uninitialized(
    budget: &BackingStoreBudget,
    len: usize,
) -> *mut c_void {
    allocate(budget, len, false)
}

unsafe extern "C" fn free(budget: &BackingStoreBudget, data: *mut c_void, len: usize) {
    if data.is_null() || len == 0 {
        return;
    }
    // SAFETY: `data` and `len` are exactly what `allocate` returned and
    // charged; `layout` succeeds for anything `allocate` accepted.
    if let Some(layout) = layout(len) {
        unsafe { std::alloc::dealloc(data.cast(), layout) };
        budget.release(len);
    }
}

unsafe extern "C" fn drop_budget(handle: *const BackingStoreBudget) {
    if handle.is_null() {
        return;
    }
    // SAFETY: `allocator` leaked exactly one `Arc::into_raw` of this budget, and
    // V8 calls the vtable's `drop` once, after the isolate is gone.
    unsafe { drop(Arc::from_raw(handle)) };
}

static VTABLE: v8::RustAllocatorVtable<BackingStoreBudget> = v8::RustAllocatorVtable {
    allocate: allocate_zeroed,
    allocate_uninitialized,
    free,
    drop: drop_budget,
};

/// The isolate's allocator: V8 holds a `shared_ptr` to it for the isolate's
/// lifetime, and it holds one `Arc` reference to `budget`.
pub(super) fn allocator(budget: &Arc<BackingStoreBudget>) -> v8::UniqueRef<v8::Allocator> {
    // SAFETY: the handle is an `Arc<BackingStoreBudget>` kept alive by the
    // allocator, and `VTABLE` matches that type for all four entries.
    unsafe { v8::new_rust_allocator(Arc::into_raw(budget.clone()), &VTABLE) }
}

/// What the deleter of a host-owned store releases when V8 frees the store.
struct HostCharge {
    budget: Arc<BackingStoreBudget>,
    /// The bytes the store's allocation was charged for: its `capacity`, not its
    /// length.
    charged: usize,
    /// The store's memory, kept only for its destructor: dropping this `Vec`
    /// after the `Box` is reconstructed frees the buffer V8 pointed at, and
    /// moving the `Vec` here never reallocates it.
    _bytes: Vec<u8>,
}

unsafe extern "C" fn release_host_store(
    _data: *mut c_void,
    _byte_length: usize,
    deleter_data: *mut c_void,
) {
    if deleter_data.is_null() {
        return;
    }
    // SAFETY: `host_store` boxed exactly one `HostCharge` per store and gave V8
    // its raw pointer as the deleter data; V8 calls this once.
    let charge = unsafe { Box::from_raw(deleter_data.cast::<HostCharge>()) };
    charge.budget.release(charge.charged);
    // `charge` drops here, freeing the `Vec` the store presented.
}

/// A backing store for bytes the host already owns, charged to `budget`.
///
/// Answers [`HostStoreRefusal`] when the bytes would take the isolate past its
/// cap; the caller throws or rejects with the `RangeError` the guest would have
/// seen from V8.
///
/// What is charged is the `Vec`'s **allocation** (`capacity()`), not its length:
/// a `Vec` of 32 MiB length and 96 MiB capacity retains 96 MiB until V8 frees
/// the store, and a cap that charged 32 would undercount by 64. The no-copy
/// property is unchanged: V8 is handed the same buffer the `Vec` owns, and the
/// `Box<HostCharge>` keeps the `Vec` alive so its destructor frees it.
///
/// An empty `Vec` retains nothing worth accounting: any spare capacity is
/// released here rather than handed to V8's zero-length store, so nothing is
/// charged and no deleter bookkeeping is needed.
pub(super) fn host_store(
    budget: &Arc<BackingStoreBudget>,
    mut bytes: Vec<u8>,
) -> Result<v8::UniqueRef<v8::BackingStore>, HostStoreRefusal> {
    if bytes.is_empty() {
        return Ok(v8::ArrayBuffer::new_backing_store_from_vec(Vec::new()));
    }
    let len = bytes.len();
    let retained = bytes.capacity();
    if !budget.try_reserve(retained) {
        return Err(HostStoreRefusal {
            cap: budget.cap(),
            requested: retained,
        });
    }
    let pointer = bytes.as_mut_ptr();
    let charge = Box::new(HostCharge {
        budget: budget.clone(),
        charged: retained,
        _bytes: bytes,
    });
    // SAFETY: the pointer is `charge.bytes`'s buffer, which the `Box` keeps alive
    // until V8 calls the deleter, and `release_host_store` takes back exactly the
    // `HostCharge` pointer handed over here.
    Ok(unsafe {
        v8::ArrayBuffer::new_backing_store_from_ptr(
            pointer.cast(),
            len,
            release_host_store,
            Box::into_raw(charge).cast(),
        )
    })
}

/// The shortest wait between two collections bought by the budget.
const NUDGE_MIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
/// The longest wait: an isolate that keeps most of its budget alive pays about
/// one collection a minute.
const NUDGE_MAX_INTERVAL: std::time::Duration = std::time::Duration::from_secs(64);

/// When a turn that begins over the budget's recovery share may pay for a full
/// collection.
///
/// A collection that frees little (under an eighth of what was held) says the
/// bytes are live, so the next one waits twice as long, up to
/// [`NUDGE_MAX_INTERVAL`]. A collection that frees more, or a budget that has
/// drained, starts the wait over.
#[derive(Debug)]
pub(super) struct NudgeBackoff {
    interval: std::time::Duration,
    last: Option<std::time::Instant>,
}

impl Default for NudgeBackoff {
    fn default() -> Self {
        Self {
            interval: NUDGE_MIN_INTERVAL,
            last: None,
        }
    }
}

impl NudgeBackoff {
    /// Whether a collection may run at `now`; when it may, `now` is its start.
    pub(super) fn due(&mut self, now: std::time::Instant) -> bool {
        if self
            .last
            .is_some_and(|last| now.saturating_duration_since(last) < self.interval)
        {
            return false;
        }
        self.last = Some(now);
        true
    }

    /// Record what a collection did: the bytes held before and after it.
    pub(super) fn collected(&mut self, before: usize, after: usize) {
        if after > before - before / 8 {
            self.interval = (self.interval * 2).min(NUDGE_MAX_INTERVAL);
        } else {
            self.interval = NUDGE_MIN_INTERVAL;
        }
    }

    /// The budget fell back under its recovery share.
    pub(super) fn drained(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    /// A collection that frees little doubles the wait for the next, to a cap;
    /// one that frees most of what was held, or a drained budget, starts over.
    #[test]
    fn collections_that_free_little_back_off_and_a_drain_resets() {
        let mut backoff = NudgeBackoff::default();
        let start = Instant::now();
        let mut now = start;
        assert!(backoff.due(now), "the first collection is not delayed");
        backoff.collected(400, 400);

        // Nothing freed: 2, 4, 8 ... seconds between collections.
        let mut wait = Duration::from_secs(2);
        for _ in 0..5 {
            assert!(!backoff.due(now + wait - Duration::from_millis(1)));
            now += wait;
            assert!(backoff.due(now), "due after {wait:?}");
            backoff.collected(400, 399);
            wait *= 2;
        }
        // The wait stops at the cap.
        for _ in 0..4 {
            now += NUDGE_MAX_INTERVAL;
            assert!(backoff.due(now));
            backoff.collected(400, 400);
        }
        assert!(!backoff.due(now + NUDGE_MAX_INTERVAL - Duration::from_millis(1)));

        // A collection that freed most of the bytes starts the wait over.
        now += NUDGE_MAX_INTERVAL;
        assert!(backoff.due(now));
        backoff.collected(400, 50);
        assert!(!backoff.due(now + NUDGE_MIN_INTERVAL - Duration::from_millis(1)));
        assert!(backoff.due(now + NUDGE_MIN_INTERVAL));

        // So does a drained budget, at once.
        backoff.collected(400, 400);
        backoff.drained();
        assert!(backoff.due(now + NUDGE_MIN_INTERVAL));
    }

    /// The cap is the hard line: a reservation that would cross it is refused
    /// before any memory is taken, and `used` does not move.
    #[test]
    fn reservation_past_the_cap_is_refused_without_charging() {
        let budget = BackingStoreBudget::new(1024);
        assert!(budget.try_reserve(768));
        assert_eq!(budget.used(), 768);
        assert!(!budget.try_reserve(512));
        assert_eq!(budget.used(), 768, "a refused reservation charged nothing");
        assert!(budget.try_reserve(256));
        assert_eq!(budget.used(), 1024);
    }

    /// Releasing hands the bytes back, so churn never walks into the cap.
    #[test]
    fn release_returns_bytes_to_the_budget() {
        let budget = BackingStoreBudget::new(4096);
        for _ in 0..100 {
            assert!(budget.try_reserve(4096));
            budget.release(4096);
        }
        assert_eq!(budget.used(), 0);
        // A release of bytes never reserved cannot underflow the counter.
        budget.release(1 << 20);
        assert_eq!(budget.used(), 0);
    }

    /// Two budgets are two ceilings: filling one leaves the other untouched.
    #[test]
    fn budgets_do_not_share_accounting() {
        let first = BackingStoreBudget::new(1024);
        let second = BackingStoreBudget::new(1024);
        assert!(first.try_reserve(1024));
        assert!(!first.try_reserve(1));
        assert!(
            second.try_reserve(1024),
            "the second isolate is not charged"
        );
    }

    /// A real allocation through the vtable is zeroed, charged, and freed back
    /// to the budget.
    #[test]
    fn allocator_round_trip_charges_and_releases() {
        let budget = BackingStoreBudget::new(1 << 20);
        let pointer = allocate(&budget, 4096, true);
        assert!(!pointer.is_null());
        assert_eq!(budget.used(), 4096);
        // SAFETY: `allocate` returned 4096 initialized bytes.
        let bytes = unsafe { std::slice::from_raw_parts(pointer.cast::<u8>(), 4096) };
        assert!(bytes.iter().all(|byte| *byte == 0), "the store is zeroed");
        // SAFETY: the pointer and length are the ones just allocated.
        unsafe { free(&budget, pointer, 4096) };
        assert_eq!(budget.used(), 0);

        let empty = allocate(&budget, 0, false);
        assert!(
            !empty.is_null(),
            "a zero-length store still answers a pointer"
        );
        // SAFETY: a zero-length allocation is not deallocated.
        unsafe { free(&budget, empty, 0) };
        assert_eq!(budget.used(), 0);
    }

    /// A store past the cap answers null, which is the only failure V8 can handle
    /// by throwing.
    #[test]
    fn allocator_refuses_past_the_cap() {
        let budget = BackingStoreBudget::new(4096);
        assert!(!allocate(&budget, 4096, false).is_null());
        assert!(allocate(&budget, 1, false).is_null(), "the cap is exact");
        assert_eq!(budget.used(), 4096);
        assert!(allocate(&budget, 8192, false).is_null());
    }

    /// A host store is charged for what it retains (the `Vec`'s allocation), not
    /// for how many of those bytes the guest can see.
    #[test]
    fn host_store_charges_the_retained_capacity() {
        let budget = BackingStoreBudget::new(4096);

        let mut bytes = Vec::with_capacity(4096);
        bytes.extend_from_slice(&[7_u8; 16]);
        assert_eq!((bytes.len(), bytes.capacity()), (16, 4096));
        let store = host_store(&budget, bytes).expect("4096 bytes fit the cap");
        assert_eq!(
            budget.used(),
            4096,
            "the retained allocation is charged, not the 16 visible bytes"
        );
        assert_eq!(store.byte_length(), 16, "the guest still sees 16 bytes");
        drop(store);
        assert_eq!(budget.used(), 0, "freeing the store returns the charge");

        // The same length is refused when the allocation does not fit.
        let mut bytes = Vec::with_capacity(8192);
        bytes.push(0);
        assert!(
            host_store(&budget, bytes).is_err(),
            "8192 retained bytes do not fit a 4096-byte cap"
        );
        assert_eq!(budget.used(), 0, "a refused store charges nothing");

        // An empty `Vec` retains nothing: its spare capacity is released rather
        // than charged, and the store carries no bytes.
        let bytes = Vec::<u8>::with_capacity(4096);
        let store = host_store(&budget, bytes).expect("an empty store is free");
        assert_eq!(store.byte_length(), 0);
        assert_eq!(budget.used(), 0);
    }
}

#[cfg(test)]
mod guest_tests {
    use crate::js::{Compat, RequestBody, Worker, WorkerConfig, WorkerConfigOptions};
    use std::sync::Arc;
    use std::time::Instant;

    const MIB: usize = 1024 * 1024;
    /// What these tests run with, except where they pin the default: `cargo test`
    /// runs them in parallel, and four heap limits per test would hold half a
    /// gigabyte each.
    const TEST_CAP: usize = 64 * MIB;

    const SCRIPT: &str = r#"
const held = [];
function n(url, name, fallback) {
  return Number(url.searchParams.get(name) ?? fallback);
}
function report(error) {
  return { ok: false, name: error.name, message: error.message };
}
export default {
  async fetch(request) {
    const url = new URL(request.url);
    switch (url.pathname) {
      // Retain `step`-sized buffers, touching every page, until `target` bytes
      // are held or an allocation is refused.
      case "/grow": {
        const step = n(url, "step", 0);
        const target = n(url, "target", 0);
        let grown = 0;
        try {
          while (grown + step <= target) {
            const view = new Uint8Array(step);
            view.fill(1);
            held.push(view);
            grown += step;
          }
        } catch (error) {
          // An isolate at its ceiling cannot encode its own answer, so the
          // handler lets go of what it holds first: V8 collects and retries.
          held.length = 0;
          return Response.json({ grown, ...report(error) });
        }
        return Response.json({ grown });
      }
      // One allocation of `mib` MiB, retained when it succeeds.
      case "/alloc": {
        try {
          const view = new Uint8Array(n(url, "mib", 0) * 1024 * 1024);
          view.fill(1);
          held.push(view);
          return Response.json({ ok: true, bytes: view.byteLength });
        } catch (error) {
          return Response.json(report(error));
        }
      }
      // Allocate and drop in a loop: nothing is retained, so the budget sees
      // churn, not growth.
      case "/churn": {
        const step = n(url, "step", 0);
        const count = n(url, "count", 0);
        let allocated = 0;
        let refused = null;
        for (let index = 0; index < count; index++) {
          try {
            new Uint8Array(step).fill(1);
            allocated += step;
          } catch (error) {
            refused = `${error.name}: ${error.message}`;
            break;
          }
        }
        return Response.json({ allocated, refused });
      }
      // Each host-built value crosses an op that makes its buffer in Rust.
      // The digest is built in Rust. The handler keeps `reserve` bytes so the
      // refusal leaves room to answer once it lets them go.
      case "/digest": {
        let reserve = new Uint8Array(n(url, "reserve", 0));
        try {
          const out = await crypto.subtle.digest("SHA-512", new ArrayBuffer(0));
          return Response.json({ ok: true, bytes: out.byteLength, reserve: reserve.length });
        } catch (error) {
          reserve = null;
          return Response.json(report(error));
        }
      }
      // Resizable buffers, growable shared buffers and wasm memory are backed by
      // V8's platform page allocator, which the budget cannot see.
      case "/rab": {
        try {
          const buffer = new ArrayBuffer(8, { maxByteLength: n(url, "max", 0) * MIB_JS });
          buffer.resize(n(url, "resize", 0) * MIB_JS);
          held.push(buffer);
          return Response.json({ ok: true, bytes: buffer.byteLength });
        } catch (error) {
          return Response.json(report(error));
        }
      }
      case "/wasm": {
        try {
          const memory = new WebAssembly.Memory({ initial: n(url, "initial", 0) });
          held.push(memory);
          return Response.json({ ok: true, bytes: memory.buffer.byteLength });
        } catch (error) {
          return Response.json(report(error));
        }
      }
      // Read the request body, which the host builds as one backing store.
      case "/body": {
        const body = await request.arrayBuffer();
        return Response.json({ ok: true, bytes: body.byteLength });
      }
      case "/free": {
        const freed = held.length;
        held.length = 0;
        return Response.json({ freed });
      }
    }
    return new Response("not found", { status: 404 });
  },
};
const MIB_JS = 1024 * 1024;
"#;

    fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
        crate::runtime::init_v8();
        crate::asyncrt::install_test_host_runtime();
        std::thread::spawn(test).join().expect("engine thread");
    }

    fn load_script(src: &str) -> Worker {
        let config = WorkerConfig::new(WorkerConfigOptions {
            src: src.to_string(),
            script_name: "array-buffer-budget".to_string(),
            compat: Compat::default(),
            ..Default::default()
        });
        Worker::load_config(Arc::new(config)).expect("load worker")
    }

    /// A worker whose backing-store ceiling is [`TEST_CAP`]. Answers the worker
    /// and the bytes it already charges (the script and the bootstrap's stores),
    /// which every expectation is relative to.
    fn load_with_test_cap() -> (Worker, usize) {
        let worker = load_script(SCRIPT);
        worker.set_external_limit_for_test(TEST_CAP);
        let (used, cap) = budget(&worker);
        assert_eq!(cap, TEST_CAP);
        assert!(used < MIB, "loading the worker charged {used} bytes");
        (worker, used)
    }

    /// One request whose handler settles on promises alone, so its first turn is
    /// the whole request. Answers the JSON body.
    fn fetch(worker: &mut Worker, path: &str) -> serde_json::Value {
        fetch_with_body(worker, path, bytes::Bytes::new())
    }

    /// [`fetch`] with a request body.
    fn fetch_with_body(worker: &mut Worker, path: &str, body: bytes::Bytes) -> serde_json::Value {
        let (reply, mut receive) = tokio::sync::oneshot::channel();
        let job = crate::WorkerJob::Fetch {
            queued_at: Instant::now(),
            entrypoint: None,
            invocation_limits: None,
            url: format!("http://test{path}"),
            method: if body.is_empty() { "GET" } else { "POST" }.to_string(),
            body: RequestBody::Bytes(body),
            headers: Vec::new(),
            request_id: None,
            tail_report: None,
            reply,
        };
        let (entry, started) = worker.turn_begin(job, None);
        drop(started);
        let Some(mut entry) = entry else {
            panic!(
                "{path} did not start: {:?}",
                receive.try_recv().map(|r| r.map(|r| r.status))
            );
        };
        entry.abandon();
        drop(entry);
        let response = receive
            .try_recv()
            .unwrap_or_else(|error| panic!("{path} did not answer in one turn: {error:?}"))
            .unwrap_or_else(|error| panic!("{path} was rejected: {error}"));
        assert_eq!(response.status, 200, "{path} answered {}", response.status);
        serde_json::from_slice(&response.body).expect("json body")
    }

    /// Bytes the budget currently charges, and the ceiling it enforces.
    fn budget(worker: &Worker) -> (usize, usize) {
        worker
            .backing_store_budget_for_test()
            .expect("every loaded isolate has a budget")
    }

    /// A full collection and the foreground tasks it posted: where a dropped
    /// backing store gives its bytes back to the budget.
    fn collect(worker: &mut Worker) {
        worker.settle_heap();
        let inner = worker.inner.as_ref().expect("live worker");
        let (locker, _cells) = inner.lock();
        let platform = v8::V8::get_current_platform();
        for _ in 0..1024 {
            if !v8::Platform::pump_message_loop(&platform, &locker, false) {
                return;
            }
        }
        panic!("foreground tasks kept coming after 1024 runs");
    }

    /// One tenant looping `new Uint8Array(8 << 20)` and keeping each buffer must
    /// hit a catchable `RangeError` instead of growing the process: 640 MiB is
    /// past the default budget of four heap limits.
    #[test]
    fn growth_past_the_default_budget_is_refused() {
        on_engine_thread(|| {
            let mut worker = load_script(SCRIPT);
            let (_, cap) = budget(&worker);
            assert_eq!(cap, 4 * 128 * MIB, "the default ceiling is four heaps");
            let report = fetch(&mut worker, "/grow?step=8388608&target=671088640");
            assert_eq!(
                report["name"], "RangeError",
                "640 MiB of buffers were held without a refusal: {report}"
            );
            assert!(
                report["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("Array buffer allocation failed")),
                "{report}"
            );
            let grown = report["grown"].as_u64().unwrap() as usize;
            let (used, _) = budget(&worker);
            assert!(grown <= cap && used <= cap, "{grown} held, {used} charged");

            // The refusal is the isolate's own: another one serves the same call.
            let mut other = load_script(SCRIPT);
            assert_eq!(fetch(&mut other, "/alloc?mib=64")["ok"], true);
        });
    }

    /// Allocate and free well past the ceiling in total: accounting falls when
    /// the collector frees a store, so churn is never refused.
    #[test]
    fn churn_past_the_budget_is_never_refused() {
        on_engine_thread(|| {
            let (mut worker, base) = load_with_test_cap();
            // 24 requests x 4 chunks x 4 MiB = 384 MiB, six ceilings over.
            for round in 0..24 {
                let report = fetch(&mut worker, "/churn?step=4194304&count=4");
                assert!(
                    report["refused"].is_null(),
                    "churn round {round} was refused: {report}"
                );
                collect(&mut worker);
                let (used, _) = budget(&worker);
                assert!(
                    used < base + TEST_CAP / 2,
                    "collected churn left {used} charged after round {round}"
                );
            }
        });
    }

    /// Dead buffers left near the cap do not refuse the next request: a turn
    /// that begins with the budget past its recovery share collects first.
    #[test]
    fn dead_buffers_near_the_cap_do_not_refuse_the_next_turn() {
        on_engine_thread(|| {
            let (mut worker, _) = load_with_test_cap();
            let report = fetch(&mut worker, "/grow?step=4194304&target=58720256");
            assert_eq!(report["grown"], 56 * MIB, "{report}");
            fetch(&mut worker, "/free");
            // No explicit collection: the next turn has to make room itself.
            let report = fetch(&mut worker, "/alloc?mib=32");
            assert_eq!(report["ok"], true, "{report}");
        });
    }

    /// The same for a store the host builds: the next turn's request body needs
    /// the room the dead buffers hold, and has no V8 collect-and-retry behind it.
    #[test]
    fn dead_buffers_near_the_cap_do_not_refuse_the_next_request_body() {
        on_engine_thread(|| {
            let (mut worker, _) = load_with_test_cap();
            let report = fetch(&mut worker, "/grow?step=4194304&target=58720256");
            assert_eq!(report["grown"], 56 * MIB, "{report}");
            fetch(&mut worker, "/free");
            let body = bytes::Bytes::from(vec![7u8; 16 * MIB]);
            let report = fetch_with_body(&mut worker, "/body", body);
            assert_eq!(report["ok"], true, "{report}");
            assert_eq!(report["bytes"], 16 * MIB, "{report}");
        });
    }

    /// A buffer the host builds (here a digest) is charged like any other and
    /// refused with a catchable `RangeError` at the cap, instead of aborting the
    /// process through V8's embedder `ArrayBuffer::New`.
    #[test]
    fn host_built_buffers_at_the_cap_throw_instead_of_aborting() {
        on_engine_thread(|| {
            let (mut worker, _) = load_with_test_cap();
            // Warm every lazily compiled global the call touches.
            assert_eq!(fetch(&mut worker, "/digest?reserve=4096")["ok"], true);
            collect(&mut worker);
            let (used, _) = budget(&worker);
            // After the 4096-byte reserve, 32 bytes are left: the 64-byte digest
            // does not fit.
            worker.set_external_limit_for_test(used + 4096 + 32);
            let report = fetch(&mut worker, "/digest?reserve=4096");
            assert_eq!(report["ok"], false, "{report}");
            assert_eq!(report["name"], "RangeError", "{report}");
            assert!(
                report["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("budget")),
                "the refusal names the budget: {report}"
            );
            collect(&mut worker);
            worker.set_external_limit_for_test(TEST_CAP);
            assert_eq!(fetch(&mut worker, "/digest")["ok"], true);
        });
    }

    /// The documented gap: V8 backs a resizable `ArrayBuffer` and
    /// `WebAssembly.Memory` with the platform page allocator, which no isolate
    /// allocator hook can see. Neither is charged or refused. This test records
    /// that behaviour; a page-allocator hook in rusty_v8 is the change that
    /// would let the budget cover them, and it must update this test and
    /// `docs/limitations.md` together.
    #[test]
    fn page_allocator_buffers_are_not_capped_by_the_budget() {
        on_engine_thread(|| {
            let (mut worker, _) = load_with_test_cap();
            let (before, _) = budget(&worker);
            let report = fetch(&mut worker, "/rab?max=128&resize=96");
            assert_eq!(report["ok"], true, "{report}");
            assert_eq!(report["bytes"], 96 * MIB, "{report}");
            let report = fetch(&mut worker, "/wasm?initial=1536");
            assert_eq!(report["ok"], true, "{report}");
            let (after, _) = budget(&worker);
            assert!(
                after < before + MIB,
                "a page-allocator buffer was charged: {before} -> {after}"
            );
        });
    }

    /// A body stream whose one chunk is bigger than the whole cap. The read
    /// promise is what a stream chunk reaches the guest through, so a refused
    /// chunk must reject it, never resolve it with a value the guest has to
    /// recognise as missing.
    const STREAM_SCRIPT: &str = r#"
export default {
  async fetch(request) {
    const reader = request.body.getReader();
    try {
      const { value } = await reader.read();
      return Response.json({ ok: true, bytes: value ? value.byteLength : -1 });
    } catch (error) {
      return Response.json({
        ok: false,
        name: error && error.name,
        message: String(error && error.message),
      });
    }
  },
};
"#;

    /// A refused stream chunk rejects the read promise with the budget's
    /// `RangeError`, and the request answers instead of dying.
    #[test]
    fn refused_stream_chunk_rejects_the_read_promise() {
        on_engine_thread(|| {
            let stream: crate::engine_api::HttpChunkStream = Box::pin(futures_util::stream::iter(
                vec![Ok::<Vec<u8>, String>(vec![7; 8 << 20])],
            ));
            let stream_id =
                crate::http_streams::register_body_stream(stream).expect("register body stream");
            let worker_script = load_script(STREAM_SCRIPT);
            let mut worker = worker_script;
            worker.set_external_limit_for_test(TEST_CAP);
            let (base, cap) = budget(&worker);
            assert_eq!(cap, TEST_CAP);

            let (reply, mut receive) = tokio::sync::oneshot::channel();
            let job = crate::WorkerJob::Fetch {
                queued_at: Instant::now(),
                entrypoint: None,
                invocation_limits: None,
                url: "http://test/read".to_string(),
                method: "GET".to_string(),
                body: RequestBody::Stream(stream_id),
                headers: Vec::new(),
                // A held body crosses as its bytes; a streamed body crosses as
                // its id, and only an incoming request (one with an id) carries
                // a stream at all.
                request_id: Some(crate::engine_api::next_request_id()),
                tail_report: None,
                reply,
            };
            let (entry, started) = worker.turn_begin(job, None);
            let mut entry = entry.expect("request starts");
            assert_eq!(started.len(), 1, "the handler awaits its first chunk");
            let op = started[0].0;
            drop(started);

            // The chunk is larger than the whole ceiling, so no collection can
            // make room for it.
            let started = worker.turn_deliver(
                &mut entry,
                op,
                Ok(crate::asyncrt::OpOut::Bytes(vec![7; 3 * TEST_CAP])),
            );
            drop(started);
            if !entry.finished() {
                drop(worker.turn_poll(&mut entry));
            }
            let response = receive
                .try_recv()
                .expect("the handler answered the refused read")
                .unwrap_or_else(|error| panic!("the request failed instead: {error:#}"));
            let report: serde_json::Value =
                serde_json::from_slice(&response.body).expect("json body");
            assert_eq!(report["ok"], false, "the refused chunk resolved: {report}");
            assert_eq!(report["name"], "RangeError", "{report}");
            assert!(
                report["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("budget")),
                "the rejection names the budget: {report}"
            );
            let (used, cap) = budget(&worker);
            assert!(
                used < base + MIB,
                "the refused chunk left {used} bytes charged, base {base}"
            );
            assert!(used < cap);
            entry.abandon();
        });
    }

    /// A scratch cell database in the worker's own storage: `open_with_compat`
    /// needs the isolate's cells installed, and holding the worker's lock is what
    /// installs them.
    fn open_cell(worker: &mut Worker, scope: &str, dir: &tempfile::TempDir) {
        let path = dir.path().join(format!("{scope}.sqlite3"));
        let inner = worker.inner.as_mut().expect("live worker");
        let (_locker, _cells) = inner.lock();
        crate::storage::open_with_compat(scope, path.to_str().expect("utf-8 path"), false)
            .expect("open cell");
    }

    /// One statement on the cell, with the cursor it starts closed again.
    fn run_sql(worker: &mut Worker, scope: &str, sql: &str) {
        let inner = worker.inner.as_mut().expect("live worker");
        let (_locker, _cells) = inner.lock();
        let (cursor, _columns, _row, _written, _reused) =
            crate::storage::sql_cursor_start_values(scope, sql, &[], None)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        crate::storage::sql_cursor_close(cursor);
    }

    /// A cell whose budget is [`SMALL_CAP`] and one row with two 1 MiB BLOBs:
    /// one fits, the two together cannot.
    const SMALL_CAP: usize = MIB + MIB / 2;
    const BLOB: usize = MIB;

    fn cell_with_blobs(name: &str) -> (Worker, tempfile::TempDir, String) {
        let mut worker = load_script(SCRIPT);
        worker.set_external_limit_for_test(SMALL_CAP);
        let dir = tempfile::tempdir().expect("temp dir");
        let scope = format!("array-buffer-blob-{name}");
        open_cell(&mut worker, &scope, &dir);
        run_sql(
            &mut worker,
            &scope,
            "CREATE TABLE b(id INTEGER PRIMARY KEY, one BLOB, two BLOB)",
        );
        run_sql(
            &mut worker,
            &scope,
            &format!("INSERT INTO b VALUES (1, zeroblob({BLOB}), zeroblob({BLOB}))"),
        );
        (worker, dir, scope)
    }

    /// Runs `check` with the exception text of `cursor_row` for the row the
    /// statement `sql` yields first, and whether the native cursor was closed.
    fn refused_row(worker: &mut Worker, scope: &str, sql: &str) -> (String, bool) {
        let inner = worker.inner.as_mut().expect("live worker");
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();

        let (cursor, _columns, row, _written, _reused) =
            crate::storage::sql_cursor_start_values(scope, sql, &[], None).expect("cursor starts");
        assert!(
            crate::storage::sql_cursor_scope(cursor).is_some(),
            "the native cursor exists before the conversion"
        );
        let row = row.expect("the first row is stepped");
        let refused = crate::js::storage_ops::cursor_row(tc, cursor, row);
        assert!(
            refused.is_none(),
            "a row with an unpayable BLOB column is not presented"
        );
        let exception = tc.exception().expect("the refusal was thrown");
        let text = exception
            .to_string(tc)
            .expect("exception text")
            .to_rust_string_lossy(tc);
        (text, crate::storage::sql_cursor_scope(cursor).is_none())
    }

    /// A row carrying two BLOBs that cannot both be presented throws one
    /// `RangeError`, presents nothing, and closes the native cursor: otherwise
    /// every refusal would retain a SQLite statement until the cell closes.
    #[test]
    fn refused_blob_row_closes_the_cursor_and_throws_once() {
        on_engine_thread(|| {
            let (mut worker, _dir, scope) = cell_with_blobs("close");
            let (text, closed) = refused_row(&mut worker, &scope, "SELECT one, two FROM b");
            assert!(
                text.starts_with("RangeError:") && text.contains("budget"),
                "the guest sees the budget's RangeError, got {text:?}"
            );
            assert!(
                !text.contains("Do not retry"),
                "a read-only statement keeps the plain message: {text:?}"
            );
            assert!(closed, "the native cursor is closed");
            // The connection is not wedged: a later query runs on the same cell.
            run_sql(&mut worker, &scope, "SELECT count(*) FROM b");
        });
    }

    /// A write that returns rows commits when its cursor closes. When that close
    /// fails the write did not stand, so the guest is told the statement failed,
    /// not that it was applied.
    #[test]
    fn refused_returning_blob_whose_commit_fails_reports_the_failure() {
        on_engine_thread(|| {
            let (mut worker, _dir, scope) = cell_with_blobs("commit");
            worker.set_external_limit_for_test(BLOB / 2);
            for sql in [
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE parent(id INTEGER PRIMARY KEY)",
                "CREATE TABLE child(id INTEGER PRIMARY KEY, \
                   p INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED, blob BLOB)",
            ] {
                run_sql(&mut worker, &scope, sql);
            }
            // The foreign key is checked when the autocommit transaction ends,
            // which is when the refused row's cursor is closed.
            let (text, closed) = refused_row(
                &mut worker,
                &scope,
                &format!("INSERT INTO child(p, blob) VALUES (7, zeroblob({BLOB})) RETURNING blob"),
            );
            assert!(closed);
            assert!(
                text.contains("FOREIGN KEY"),
                "the guest sees why the statement failed: {text:?}"
            );
            assert!(
                !text.contains("Do not retry"),
                "a write that did not stand is not reported as applied: {text:?}"
            );
            let inner = worker.inner.as_mut().expect("live worker");
            let (_locker, _cells) = inner.lock();
            let (cursor, _columns, row, _written, _reused) =
                crate::storage::sql_cursor_start_values(
                    &scope,
                    "SELECT count(*) FROM child",
                    &[],
                    None,
                )
                .expect("count runs");
            let count = match row.expect("a row").first() {
                Some(crate::storage::SqlValue::Integer(count)) => *count,
                other => panic!("count(*) answered {other:?}"),
            };
            crate::storage::sql_cursor_close(cursor);
            assert_eq!(count, 0, "the failed commit rolled the write back");
        });
    }

    /// An isolate that keeps most of its budget alive does not pay a full
    /// collection on every turn, and a drained budget starts the count over.
    #[test]
    fn a_live_set_over_the_share_does_not_buy_a_collection_every_turn() {
        on_engine_thread(|| {
            let (mut worker, _) = load_with_test_cap();
            let report = fetch(&mut worker, "/grow?step=4194304&target=58720256");
            assert_eq!(report["grown"], 56 * MIB, "{report}");
            // The first turn that begins over the share collects, and finds
            // nothing to free.
            fetch(&mut worker, "/alloc?mib=1");
            assert_eq!(worker.external_nudges_for_test(), Some(1));
            // The turns after it wait out the backoff.
            for _ in 0..5 {
                fetch(&mut worker, "/alloc?mib=1");
            }
            assert_eq!(worker.external_nudges_for_test(), Some(1));

            // Draining resets the wait: the next climb over the share
            // collects at once, which the doubled wait would not allow.
            fetch(&mut worker, "/free");
            collect(&mut worker);
            fetch(&mut worker, "/alloc?mib=1");
            fetch(&mut worker, "/free");
            collect(&mut worker);
            fetch(&mut worker, "/grow?step=4194304&target=58720256");
            fetch(&mut worker, "/alloc?mib=1");
            assert_eq!(worker.external_nudges_for_test(), Some(2));
        });
    }

    /// A refused `RETURNING` row reports that its write already happened, and the
    /// write is really there: a guest that retried on the plain message would
    /// apply it twice.
    #[test]
    fn refused_returning_blob_reports_the_write_was_applied() {
        on_engine_thread(|| {
            let (mut worker, _dir, scope) = cell_with_blobs("applied");
            worker.set_external_limit_for_test(BLOB / 2);
            run_sql(
                &mut worker,
                &scope,
                "CREATE TABLE w(id INTEGER PRIMARY KEY, blob BLOB)",
            );
            let (text, closed) = refused_row(
                &mut worker,
                &scope,
                &format!("INSERT INTO w(blob) VALUES (zeroblob({BLOB})) RETURNING blob"),
            );
            assert!(
                text.starts_with("RangeError:") && text.contains("Do not retry"),
                "the guest learns the write was applied: {text:?}"
            );
            assert!(closed);
            let inner = worker.inner.as_mut().expect("live worker");
            let (_locker, _cells) = inner.lock();
            let (cursor, _columns, row, _written, _reused) =
                crate::storage::sql_cursor_start_values(
                    &scope,
                    "SELECT count(*) FROM w",
                    &[],
                    None,
                )
                .expect("count runs");
            let count = match row.expect("a row").first() {
                Some(crate::storage::SqlValue::Integer(count)) => *count,
                other => panic!("count(*) answered {other:?}"),
            };
            crate::storage::sql_cursor_close(cursor);
            assert_eq!(count, 1, "the refused row's write stands");
        });
    }
}
