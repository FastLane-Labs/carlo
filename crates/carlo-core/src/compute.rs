//! Elastic, zero-overhead-when-inline scoped fork-join [`ComputePool`].
//!
//! Scales CPU-heavy work (multi-pool DeFi state ingestion, multi-pair curve/quote evaluation,
//! taker pair planning, and custom strategy compute) horizontally across `1..=64` OS threads
//! according to user load:
//! - `workers = 1` ([`ComputePool::inline`], default): spawns **zero** background threads and
//!   executes every operation strictly inline with zero atomic/synchronization overhead.
//! - `workers = 0`: auto-detects physical/logical CPU parallelism (`1..=64`).
//! - `workers >= 2`: spawns `workers - 1` persistent OS threads (with the calling thread acting as
//!   worker 0) using lock-free spin-then-park wave dispatch (`SeqCst` Dekker wake/completion
//!   barriers) for sub-microsecond hot wakeups and 0% idle CPU.
//!
//! All parallel primitives support zero-copy stack borrowing (`&T`, `&mut [T]`), panic
//! propagation back to the calling thread, and deadlock-free re-entrancy (nested calls inside an
//! active wave transparently run inline). Use [`ComputePool::par_fold_reduce`] when cross-item
//! ordering is unnecessary to avoid extra allocation and sorting overhead.

use std::any::Any;
use std::cell::{Cell, UnsafeCell};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Upper bound on total compute worker threads (including the calling thread).
pub const MAX_COMPUTE_WORKERS: usize = 64;

/// Default minimum item count before fanning out a batch across compute worker threads.
pub const DEFAULT_PARALLEL_MIN_BATCH: usize = 4;

/// Default spin window (microseconds) compute workers spin before parking on a `Condvar`.
pub const DEFAULT_COMPUTE_SPIN_US: u64 = 50;

thread_local! {
    static IN_COMPUTE_WAVE: Cell<bool> = const { Cell::new(false) };
}

struct InWaveGuard;

impl InWaveGuard {
    #[inline]
    fn enter() -> Self {
        IN_COMPUTE_WAVE.with(|f| f.set(true));
        Self
    }
}

impl Drop for InWaveGuard {
    #[inline]
    fn drop(&mut self) {
        IN_COMPUTE_WAVE.with(|f| f.set(false));
    }
}

#[repr(align(64))]
struct CachePadded<T>(T);

/// Resolves a configured worker count into an effective total concurrency (`1..=MAX_COMPUTE_WORKERS`):
/// - `0` auto-detects available parallelism while reserving half of logical cores as headroom for
///   Tokio I/O, broadcaster, and OS scheduling (`1` on 1–2 core hosts, `(cores / 2).max(2)` above),
/// - `1` selects strictly inline single-threaded execution,
/// - `2..=64` selects explicit multi-threaded execution (including the caller thread).
#[inline]
pub fn resolve_worker_count(configured: usize) -> usize {
    if configured == 0 {
        let avail = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        let auto = if avail <= 2 { 1 } else { (avail / 2).max(2) };
        auto.clamp(1, MAX_COMPUTE_WORKERS)
    } else {
        configured.clamp(1, MAX_COMPUTE_WORKERS)
    }
}

/// Configuration for [`ComputePool`].
#[derive(Clone, Debug)]
pub struct ComputePoolConfig {
    /// Total worker concurrency including the calling thread (`0` = auto cores, `1` = inline).
    pub workers: usize,
    /// Minimum batch size required before dispatching work across background worker threads.
    pub min_batch: usize,
    /// Spin window before idle compute workers park on a `Condvar`.
    pub spin_window: Duration,
    /// Thread name prefix for spawned OS workers (`"{prefix}-{idx}"`).
    pub thread_name_prefix: String,
}

impl Default for ComputePoolConfig {
    fn default() -> Self {
        Self {
            workers: 1,
            min_batch: DEFAULT_PARALLEL_MIN_BATCH,
            spin_window: Duration::from_micros(DEFAULT_COMPUTE_SPIN_US),
            thread_name_prefix: "carlo-compute".to_owned(),
        }
    }
}

#[derive(Clone, Copy)]
struct WaveDescriptor {
    run_fn: fn(*const (), usize),
    ctx_ptr: *const (),
}

// SAFETY: `WaveDescriptor` is written exclusively under `caller_lock` before publishing `fast_gen`
// and read by workers strictly during the active wave before `remaining_bg` reaches `0`. Every
// concrete `WaveContext` passed through `ctx_ptr` is `Sync`.
unsafe impl Send for WaveDescriptor {}
unsafe impl Sync for WaveDescriptor {}

const FAST_SPIN_POLLS_PER_CLOCK_CHECK: usize = 64;

/// Per-worker cache-line-padded wake slot so small waves only wake the exact subset of background
/// workers needed (`active_bg <= bg_workers`) with zero false sharing or global wake-lock
/// contention.
#[repr(align(64))]
struct WorkerWakeSlot {
    gen_num: AtomicU64,
    parked: AtomicBool,
    lock: Mutex<bool>,
    cv: Condvar,
}

impl WorkerWakeSlot {
    fn new() -> Self {
        Self {
            gen_num: AtomicU64::new(0),
            parked: AtomicBool::new(false),
            lock: Mutex::new(false),
            cv: Condvar::new(),
        }
    }

    #[inline]
    fn wake_for_wave(&self) {
        let next = self.gen_num.load(Ordering::Relaxed).wrapping_add(1).max(1);
        self.gen_num.store(next, Ordering::SeqCst);
        if self.parked.load(Ordering::SeqCst) {
            let _g = self.lock.lock().unwrap_or_else(|p| p.into_inner());
            self.cv.notify_one();
        }
    }

    fn close(&self) {
        let mut closed = self.lock.lock().unwrap_or_else(|p| p.into_inner());
        *closed = true;
        self.cv.notify_one();
    }
}

struct ComputePoolShared {
    total_workers: usize,
    bg_workers: usize,
    spin_window: Duration,
    closed: CachePadded<AtomicBool>,
    caller_lock: Mutex<()>,
    wave: UnsafeCell<WaveDescriptor>,
    worker_slots: Box<[WorkerWakeSlot]>,
    remaining_bg: CachePadded<AtomicUsize>,
    caller_parked: CachePadded<AtomicBool>,
    done_lock: Mutex<()>,
    done_cv: Condvar,
}

// SAFETY: Access to `wave` is strictly synchronized by `caller_lock` on the writer side and the
// per-worker `gen_num` (SeqCst -> Acquire) + `remaining_bg` (SeqCst -> Acquire) wave barrier.
unsafe impl Sync for ComputePoolShared {}
unsafe impl Send for ComputePoolShared {}

impl ComputePoolShared {
    fn wait_bg_complete(&self) {
        if self.remaining_bg.0.load(Ordering::Acquire) == 0 {
            return;
        }
        if !self.spin_window.is_zero() {
            // Fast syscall-free burst covers sub-microsecond waves without touching `Instant::now()`.
            for _ in 0..FAST_SPIN_POLLS_PER_CLOCK_CHECK {
                if self.remaining_bg.0.load(Ordering::Acquire) == 0 {
                    return;
                }
                std::hint::spin_loop();
            }
            let spin_until = Instant::now() + self.spin_window;
            while Instant::now() < spin_until {
                for _ in 0..FAST_SPIN_POLLS_PER_CLOCK_CHECK {
                    if self.remaining_bg.0.load(Ordering::Acquire) == 0 {
                        return;
                    }
                    std::hint::spin_loop();
                }
            }
        }
        let mut guard = self.done_lock.lock().unwrap_or_else(|p| p.into_inner());
        self.caller_parked.0.store(true, Ordering::SeqCst);
        while self.remaining_bg.0.load(Ordering::SeqCst) > 0 {
            guard = self
                .done_cv
                .wait(guard)
                .unwrap_or_else(|p| p.into_inner());
        }
        self.caller_parked.0.store(false, Ordering::SeqCst);
    }

    fn worker_loop(&self, bg_idx: usize) {
        let _in_wave = InWaveGuard::enter();
        let worker_id = bg_idx + 1;
        let slot = &self.worker_slots[bg_idx];
        let mut seen_gen: u64 = 0;

        loop {
            let mut cur_gen = slot.gen_num.load(Ordering::Acquire);
            if cur_gen == seen_gen {
                if !self.spin_window.is_zero() {
                    for _ in 0..FAST_SPIN_POLLS_PER_CLOCK_CHECK {
                        cur_gen = slot.gen_num.load(Ordering::Acquire);
                        if cur_gen != seen_gen || self.closed.0.load(Ordering::Acquire) {
                            break;
                        }
                        std::hint::spin_loop();
                    }
                    if cur_gen == seen_gen && !self.closed.0.load(Ordering::Acquire) {
                        let spin_until = Instant::now() + self.spin_window;
                        while Instant::now() < spin_until {
                            for _ in 0..FAST_SPIN_POLLS_PER_CLOCK_CHECK {
                                cur_gen = slot.gen_num.load(Ordering::Acquire);
                                if cur_gen != seen_gen || self.closed.0.load(Ordering::Acquire) {
                                    break;
                                }
                                std::hint::spin_loop();
                            }
                            if cur_gen != seen_gen || self.closed.0.load(Ordering::Acquire) {
                                break;
                            }
                        }
                    }
                }
                if cur_gen == seen_gen {
                    let mut closed = slot.lock.lock().unwrap_or_else(|p| p.into_inner());
                    slot.parked.store(true, Ordering::SeqCst);
                    loop {
                        cur_gen = slot.gen_num.load(Ordering::SeqCst);
                        if cur_gen != seen_gen || *closed {
                            break;
                        }
                        closed = slot.cv.wait(closed).unwrap_or_else(|p| p.into_inner());
                    }
                    slot.parked.store(false, Ordering::Relaxed);
                    let is_closed = *closed;
                    drop(closed);
                    if cur_gen == seen_gen && is_closed {
                        return;
                    }
                }
            }

            // SAFETY: `cur_gen != seen_gen` synchronized-with caller's `gen_num.store(SeqCst)`
            // after writing `self.wave`. Caller will not overwrite `self.wave` or drop the pointee
            // until `remaining_bg` reaches `0`.
            let desc = unsafe { *self.wave.get() };
            let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
                (desc.run_fn)(desc.ctx_ptr, worker_id);
            }));
            seen_gen = cur_gen;

            if self.remaining_bg.0.fetch_sub(1, Ordering::SeqCst) == 1
                && self.caller_parked.0.load(Ordering::SeqCst)
            {
                let _g = self.done_lock.lock().unwrap_or_else(|p| p.into_inner());
                self.done_cv.notify_one();
            }
        }
    }
}

struct ComputePoolInner {
    shared: Arc<ComputePoolShared>,
    handles: Vec<JoinHandle<()>>,
}

impl Drop for ComputePoolInner {
    fn drop(&mut self) {
        self.shared.closed.0.store(true, Ordering::Release);
        for slot in &self.shared.worker_slots {
            slot.close();
        }
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}

/// Ensures the caller always waits for every background worker to exit `run_fn` before dropping
/// any stack-allocated `WaveContext` (even if the caller itself unwinds).
struct WaveBarrierGuard<'a>(&'a ComputePoolShared);

impl Drop for WaveBarrierGuard<'_> {
    fn drop(&mut self) {
        self.0.wait_bg_complete();
    }
}

/// Cheaply cloneable handle to an elastic scoped fork-join compute pool.
///
/// [`ComputePool::inline`] (default) stores `None` (zero threads, zero locks, zero overhead).
#[derive(Clone)]
pub struct ComputePool {
    inner: Option<Arc<ComputePoolInner>>,
    min_batch: usize,
}

impl Default for ComputePool {
    fn default() -> Self {
        Self::inline()
    }
}

impl std::fmt::Debug for ComputePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ComputePool")
            .field("workers", &self.num_workers())
            .field("min_batch", &self.min_batch)
            .finish()
    }
}

impl ComputePool {
    /// Zero-overhead inline compute pool (no OS threads spawned).
    #[inline]
    pub const fn inline() -> Self {
        Self {
            inner: None,
            min_batch: DEFAULT_PARALLEL_MIN_BATCH,
        }
    }

    /// Creates an elastic compute pool using `cfg` (spawning `0` threads when effective workers == 1).
    pub fn new(cfg: ComputePoolConfig) -> Self {
        Self::with_worker_start_hook(cfg, None)
    }

    /// Creates an elastic compute pool with an optional `on_worker_start(bg_worker_idx)` hook
    /// invoked once at the start of each spawned OS worker thread (e.g. for Linux CPU pinning).
    pub fn with_worker_start_hook(
        cfg: ComputePoolConfig,
        on_worker_start: Option<Arc<dyn Fn(usize) + Send + Sync>>,
    ) -> Self {
        let min_batch = cfg.min_batch.max(2);
        let total_workers = resolve_worker_count(cfg.workers);
        if total_workers <= 1 {
            return Self {
                inner: None,
                min_batch,
            };
        }
        let bg_workers = total_workers - 1;
        let worker_slots: Box<[WorkerWakeSlot]> =
            (0..bg_workers).map(|_| WorkerWakeSlot::new()).collect();
        let shared = Arc::new(ComputePoolShared {
            total_workers,
            bg_workers,
            spin_window: cfg.spin_window,
            closed: CachePadded(AtomicBool::new(false)),
            caller_lock: Mutex::new(()),
            wave: UnsafeCell::new(WaveDescriptor {
                run_fn: noop_wave,
                ctx_ptr: std::ptr::null(),
            }),
            worker_slots,
            remaining_bg: CachePadded(AtomicUsize::new(0)),
            caller_parked: CachePadded(AtomicBool::new(false)),
            done_lock: Mutex::new(()),
            done_cv: Condvar::new(),
        });
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<std::thread::Result<()>>(bg_workers);
        let mut handles = Vec::with_capacity(bg_workers);
        for idx in 0..bg_workers {
            let shared_c = Arc::clone(&shared);
            let hook_c = on_worker_start.clone();
            let tx_c = ready_tx.clone();
            let name = format!("{}-{idx}", cfg.thread_name_prefix);
            let jh = std::thread::Builder::new()
                .name(name)
                .spawn(move || {
                    let init_res = match hook_c {
                        Some(hook) => std::panic::catch_unwind(AssertUnwindSafe(|| hook(idx))),
                        None => Ok(()),
                    };
                    let ok = init_res.is_ok();
                    let _ = tx_c.send(init_res);
                    if ok {
                        shared_c.worker_loop(idx);
                    }
                })
                .expect("failed spawning carlo compute worker thread");
            handles.push(jh);
        }
        drop(ready_tx);
        let inner = ComputePoolInner { shared, handles };
        let mut startup_panic: Option<Box<dyn Any + Send + 'static>> = None;
        for _ in 0..bg_workers {
            match ready_rx.recv() {
                Ok(Ok(())) => {}
                Ok(Err(payload)) if startup_panic.is_none() => startup_panic = Some(payload),
                Ok(Err(_)) => {}
                Err(_) if startup_panic.is_none() => {
                    startup_panic = Some(Box::new("carlo compute worker exited during startup"));
                }
                Err(_) => {}
            }
        }
        if let Some(payload) = startup_panic {
            drop(inner);
            std::panic::resume_unwind(payload);
        }
        Self {
            inner: Some(Arc::new(inner)),
            min_batch,
        }
    }

    /// Total worker concurrency including the calling thread (`1` for inline mode).
    #[inline]
    pub fn num_workers(&self) -> usize {
        self.inner.as_ref().map_or(1, |i| i.shared.total_workers)
    }

    /// Returns `true` if background compute worker threads are active (`num_workers() > 1`).
    #[inline]
    pub fn is_parallel(&self) -> bool {
        self.inner.is_some()
    }

    /// Configured default minimum batch size required to fan out across workers.
    #[inline]
    pub fn parallel_min_batch(&self) -> usize {
        self.min_batch
    }

    /// Dispatches a type-erased wave across up to `requested_bg` background workers + caller, or
    /// runs inline if nested/busy or `requested_bg == 0`.
    ///
    /// # Safety
    /// `ctx_ptr` must point to a `Sync` context valid for the entire duration of this call.
    unsafe fn dispatch_wave<FInline>(
        &self,
        requested_bg: usize,
        run_fn: fn(*const (), usize),
        ctx_ptr: *const (),
        inline_fallback: FInline,
    ) where
        FInline: FnOnce(),
    {
        let Some(inner) = self.inner.as_ref() else {
            inline_fallback();
            return;
        };
        let active_bg = requested_bg.min(inner.shared.bg_workers);
        if active_bg == 0 || IN_COMPUTE_WAVE.with(Cell::get) {
            inline_fallback();
            return;
        }
        let Ok(_caller_guard) = inner.shared.caller_lock.try_lock() else {
            inline_fallback();
            return;
        };
        let _in_wave = InWaveGuard::enter();
        let shared = &inner.shared;

        // SAFETY: We hold `caller_lock` and the previous wave guaranteed `remaining_bg == 0`.
        unsafe {
            *shared.wave.get() = WaveDescriptor { run_fn, ctx_ptr };
        }
        shared
            .remaining_bg
            .0
            .store(active_bg, Ordering::Release);
        for slot in &shared.worker_slots[..active_bg] {
            slot.wake_for_wave();
        }

        // Guard guarantees all woken background workers finish reading `ctx_ptr` even on unwind.
        let _barrier = WaveBarrierGuard(shared);
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            run_fn(ctx_ptr, 0);
        }));
    }

    /// Executes `f(index, &mut item)` across every element of `items`, fanning out across compute
    /// workers whenever `self.is_parallel()` and `items.len() >= self.parallel_min_batch()`.
    #[inline]
    pub fn par_for_each_mut<T, F>(&self, items: &mut [T], f: F)
    where
        T: Send,
        F: Fn(usize, &mut T) + Sync,
    {
        self.par_for_each_mut_with_min_batch(items, self.min_batch, f);
    }

    /// Same as [`Self::par_for_each_mut`] with an explicit batch-size threshold `min_batch`.
    pub fn par_for_each_mut_with_min_batch<T, F>(&self, items: &mut [T], min_batch: usize, f: F)
    where
        T: Send,
        F: Fn(usize, &mut T) + Sync,
    {
        let len = items.len();
        let threshold = min_batch.max(2);
        if !self.is_parallel() || len < threshold {
            for (idx, item) in items.iter_mut().enumerate() {
                f(idx, item);
            }
            return;
        }

        let total_workers = self.num_workers();
        let chunk_size = if len <= total_workers.saturating_mul(2) {
            1
        } else {
            (len / total_workers.saturating_mul(2)).max(1)
        };
        let requested_bg = len.div_ceil(chunk_size).saturating_sub(1);

        struct SliceWaveCtx<'a, T, F> {
            ptr: *mut T,
            len: usize,
            chunk_size: usize,
            next_idx: CachePadded<AtomicUsize>,
            f: &'a F,
            panic_slot: Mutex<Option<Box<dyn Any + Send + 'static>>>,
        }
        // SAFETY: `T: Send`, `F: Sync`, and atomic `next_idx.fetch_add(chunk_size)` partitions
        // `0..len` into strictly disjoint index ranges across threads.
        unsafe impl<T: Send, F: Sync> Sync for SliceWaveCtx<'_, T, F> {}

        fn run_slice_wave<T: Send, F: Fn(usize, &mut T) + Sync>(ctx_ptr: *const (), _worker: usize) {
            // SAFETY: `ctx_ptr` points to the caller's live stack-pinned `SliceWaveCtx`.
            let ctx = unsafe { &*(ctx_ptr as *const SliceWaveCtx<'_, T, F>) };
            loop {
                if ctx.next_idx.0.load(Ordering::Relaxed) >= ctx.len {
                    break;
                }
                let start = ctx.next_idx.0.fetch_add(ctx.chunk_size, Ordering::Relaxed);
                if start >= ctx.len {
                    break;
                }
                let end = start.saturating_add(ctx.chunk_size).min(ctx.len);
                let res = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    for i in start..end {
                        // SAFETY: `i` is in `0..ctx.len` and uniquely claimed by this worker.
                        let item = unsafe { &mut *ctx.ptr.add(i) };
                        (ctx.f)(i, item);
                    }
                }));
                if let Err(payload) = res {
                    let mut slot = ctx.panic_slot.lock().unwrap_or_else(|p| p.into_inner());
                    if slot.is_none() {
                        *slot = Some(payload);
                    }
                    // Signal remaining workers to stop claiming new chunks promptly.
                    ctx.next_idx.0.store(ctx.len, Ordering::Relaxed);
                    break;
                }
            }
        }

        let ctx = SliceWaveCtx {
            ptr: items.as_mut_ptr(),
            len,
            chunk_size,
            next_idx: CachePadded(AtomicUsize::new(0)),
            f: &f,
            panic_slot: Mutex::new(None),
        };
        // SAFETY: `ctx` lives on the stack until `dispatch_wave` completes its `WaveBarrierGuard`.
        unsafe {
            self.dispatch_wave(
                requested_bg,
                run_slice_wave::<T, F>,
                (&raw const ctx).cast::<()>(),
                || {
                    for (idx, item) in items.iter_mut().enumerate() {
                        f(idx, item);
                    }
                },
            );
        }
        if let Some(payload) = ctx
            .panic_slot
            .into_inner()
            .unwrap_or_else(|p| p.into_inner())
        {
            std::panic::resume_unwind(payload);
        }
    }

    /// Evaluates `f(idx)` for `idx in 0..len` in parallel and returns outputs in exact `0..len`
    /// deterministic order.
    #[inline]
    pub fn par_map_indexed<R, F>(&self, len: usize, f: F) -> Vec<R>
    where
        R: Send,
        F: Fn(usize) -> R + Sync,
    {
        self.par_map_indexed_with_min_batch(len, self.min_batch, f)
    }

    /// Same as [`Self::par_map_indexed`] with an explicit batch-size threshold `min_batch`.
    pub fn par_map_indexed_with_min_batch<R, F>(
        &self,
        len: usize,
        min_batch: usize,
        f: F,
    ) -> Vec<R>
    where
        R: Send,
        F: Fn(usize) -> R + Sync,
    {
        if !self.is_parallel() || len < min_batch.max(2) {
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                out.push(f(i));
            }
            return out;
        }
        let mut slots: Vec<Option<R>> = Vec::with_capacity(len);
        slots.resize_with(len, || None);
        self.par_for_each_mut_with_min_batch(&mut slots, min_batch, |idx, slot| {
            *slot = Some(f(idx));
        });
        slots.into_iter().map(|s| s.expect("every slot populated")).collect()
    }

    /// Maps `f(&item)` across `items` in parallel, returning results in exact input order.
    #[inline]
    pub fn par_map<T, R, F>(&self, items: &[T], f: F) -> Vec<R>
    where
        T: Sync,
        R: Send,
        F: Fn(&T) -> R + Sync,
    {
        self.par_map_indexed(items.len(), |idx| f(&items[idx]))
    }

    /// Parallel unordered map-reduce across `0..len` with zero per-item output allocation or
    /// cross-item ordering overhead.
    ///
    /// Each worker folds its dynamically claimed indices locally starting from `identity()` via
    /// `fold`, then worker accumulators are merged via `reduce`.
    #[inline]
    pub fn par_fold_reduce<Acc, I, F, R>(
        &self,
        len: usize,
        identity: I,
        fold: F,
        reduce: R,
    ) -> Acc
    where
        Acc: Send,
        I: Fn() -> Acc + Sync,
        F: Fn(&mut Acc, usize) + Sync,
        R: Fn(Acc, Acc) -> Acc,
    {
        self.par_fold_reduce_with_min_batch(len, self.min_batch, identity, fold, reduce)
    }

    /// Same as [`Self::par_fold_reduce`] with an explicit batch-size threshold `min_batch`.
    pub fn par_fold_reduce_with_min_batch<Acc, I, F, R>(
        &self,
        len: usize,
        min_batch: usize,
        identity: I,
        fold: F,
        reduce: R,
    ) -> Acc
    where
        Acc: Send,
        I: Fn() -> Acc + Sync,
        F: Fn(&mut Acc, usize) + Sync,
        R: Fn(Acc, Acc) -> Acc,
    {
        if !self.is_parallel() || len < min_batch.max(2) {
            let mut acc = identity();
            for i in 0..len {
                fold(&mut acc, i);
            }
            return acc;
        }

        let total_workers = self.num_workers();
        let chunk_size = if len <= total_workers.saturating_mul(2) {
            1
        } else {
            (len / total_workers.saturating_mul(2)).max(1)
        };
        let active_bg = len
            .div_ceil(chunk_size)
            .saturating_sub(1)
            .min(total_workers.saturating_sub(1));
        let active_total = active_bg + 1;

        struct StackAccSlots<Acc> {
            slots: [std::mem::MaybeUninit<CachePadded<UnsafeCell<Option<Acc>>>>;
                MAX_COMPUTE_WORKERS],
            init_count: usize,
        }
        impl<Acc> StackAccSlots<Acc> {
            #[inline]
            fn new(count: usize) -> Self {
                debug_assert!(count <= MAX_COMPUTE_WORKERS);
                let mut slots = [const { std::mem::MaybeUninit::uninit() }; MAX_COMPUTE_WORKERS];
                for slot in &mut slots[..count] {
                    slot.write(CachePadded(UnsafeCell::new(None)));
                }
                Self {
                    slots,
                    init_count: count,
                }
            }
            #[inline]
            unsafe fn slot_ptr(&self, idx: usize) -> *mut Option<Acc> {
                debug_assert!(idx < self.init_count);
                // SAFETY: `0..self.init_count` are initialized in `new` and valid until `Drop`.
                unsafe { self.slots[idx].assume_init_ref().0.get() }
            }
            #[inline]
            fn fold_into<I: Fn() -> Acc, R: Fn(Acc, Acc) -> Acc>(
                self,
                identity: I,
                reduce: R,
            ) -> Acc {
                let mut merged: Option<Acc> = None;
                for slot in &self.slots[..self.init_count] {
                    // SAFETY: `0..self.init_count` are initialized and all workers have exited.
                    let taken = unsafe { (*slot.assume_init_ref().0.get()).take() };
                    if let Some(acc) = taken {
                        merged = Some(match merged {
                            Some(cur) => reduce(cur, acc),
                            None => acc,
                        });
                    }
                }
                merged.unwrap_or_else(identity)
            }
        }
        impl<Acc> Drop for StackAccSlots<Acc> {
            fn drop(&mut self) {
                let count = self.init_count;
                self.init_count = 0;
                for slot in &mut self.slots[..count] {
                    // SAFETY: `0..count` were initialized in `new` and are dropped once here.
                    unsafe { slot.assume_init_drop() };
                }
            }
        }

        struct FoldWaveCtx<'a, Acc, I, F> {
            len: usize,
            chunk_size: usize,
            next_idx: CachePadded<AtomicUsize>,
            worker_accs: StackAccSlots<Acc>,
            identity: &'a I,
            fold: &'a F,
            panic_slot: Mutex<Option<Box<dyn Any + Send + 'static>>>,
        }
        // SAFETY: Each thread writes exclusively to its unique `worker_accs[worker_id]` slot, and
        // `WaveBarrierGuard` ensures all workers exit before caller reads `worker_accs`.
        unsafe impl<Acc: Send, I: Sync, F: Sync> Sync for FoldWaveCtx<'_, Acc, I, F> {}

        fn run_fold_wave<Acc: Send, I: Fn() -> Acc + Sync, F: Fn(&mut Acc, usize) + Sync>(
            ctx_ptr: *const (),
            worker_id: usize,
        ) {
            // SAFETY: `ctx_ptr` points to caller's live stack-pinned `FoldWaveCtx`.
            let ctx = unsafe { &*(ctx_ptr as *const FoldWaveCtx<'_, Acc, I, F>) };
            let res = std::panic::catch_unwind(AssertUnwindSafe(|| {
                let mut local: Option<Acc> = None;
                loop {
                    if ctx.next_idx.0.load(Ordering::Relaxed) >= ctx.len {
                        break;
                    }
                    let start = ctx.next_idx.0.fetch_add(ctx.chunk_size, Ordering::Relaxed);
                    if start >= ctx.len {
                        break;
                    }
                    let end = start.saturating_add(ctx.chunk_size).min(ctx.len);
                    let acc = local.get_or_insert_with(ctx.identity);
                    for i in start..end {
                        (ctx.fold)(acc, i);
                    }
                }
                if let Some(acc) = local {
                    // SAFETY: `worker_id` is unique (`0` for caller, `1..=active_bg` for bg).
                    unsafe {
                        *ctx.worker_accs.slot_ptr(worker_id) = Some(acc);
                    }
                }
            }));
            if let Err(payload) = res {
                let mut slot = ctx.panic_slot.lock().unwrap_or_else(|p| p.into_inner());
                if slot.is_none() {
                    *slot = Some(payload);
                }
                ctx.next_idx.0.store(ctx.len, Ordering::Relaxed);
            }
        }

        let ctx = FoldWaveCtx {
            len,
            chunk_size,
            next_idx: CachePadded(AtomicUsize::new(0)),
            worker_accs: StackAccSlots::new(active_total),
            identity: &identity,
            fold: &fold,
            panic_slot: Mutex::new(None),
        };
        let mut fallback_acc: Option<Acc> = None;
        // SAFETY: `ctx` stays pinned on stack until `WaveBarrierGuard` finishes all bg workers.
        unsafe {
            self.dispatch_wave(
                active_bg,
                run_fold_wave::<Acc, I, F>,
                (&raw const ctx).cast::<()>(),
                || {
                    let mut acc = identity();
                    for i in 0..len {
                        fold(&mut acc, i);
                    }
                    fallback_acc = Some(acc);
                },
            );
        }
        if let Some(payload) = ctx
            .panic_slot
            .into_inner()
            .unwrap_or_else(|p| p.into_inner())
        {
            std::panic::resume_unwind(payload);
        }
        if let Some(acc) = fallback_acc {
            return acc;
        }
        ctx.worker_accs.fold_into(identity, reduce)
    }

    /// Runs `op_a` on the calling thread concurrently with `op_b` on a background compute worker
    /// (falling back to inline sequential execution when `!self.is_parallel()` or nested).
    pub fn join<A, B, RA, RB>(&self, op_a: A, op_b: B) -> (RA, RB)
    where
        A: FnOnce() -> RA,
        B: FnOnce() -> RB + Send,
        RA: Send,
        RB: Send,
    {
        if !self.is_parallel() {
            return (op_a(), op_b());
        }

        struct JoinWaveCtx<B, RB> {
            claimed: AtomicBool,
            op_b: UnsafeCell<Option<B>>,
            res_b: UnsafeCell<Option<RB>>,
            panic_b: Mutex<Option<Box<dyn Any + Send + 'static>>>,
        }
        // SAFETY: `claimed.swap(true, AcqRel)` grants exclusive access to `op_b` and `res_b` to at
        // most one thread, and `WaveBarrierGuard` ensures completion before caller reads `res_b`.
        unsafe impl<B: Send, RB: Send> Sync for JoinWaveCtx<B, RB> {}

        fn run_join_wave<B: FnOnce() -> RB + Send, RB: Send>(ctx_ptr: *const (), worker_id: usize) {
            if worker_id == 0 {
                return;
            }
            // SAFETY: `ctx_ptr` points to caller's live stack-pinned `JoinWaveCtx`.
            let ctx = unsafe { &*(ctx_ptr as *const JoinWaveCtx<B, RB>) };
            if !ctx.claimed.swap(true, Ordering::AcqRel) {
                // SAFETY: Exclusive winner of `claimed`.
                let task = unsafe { (*ctx.op_b.get()).take() };
                if let Some(b) = task {
                    match std::panic::catch_unwind(AssertUnwindSafe(b)) {
                        Ok(val) => unsafe {
                            *ctx.res_b.get() = Some(val);
                        },
                        Err(payload) => {
                            *ctx.panic_b.lock().unwrap_or_else(|p| p.into_inner()) = Some(payload);
                        }
                    }
                }
            }
        }

        let ctx = JoinWaveCtx {
            claimed: AtomicBool::new(false),
            op_b: UnsafeCell::new(Some(op_b)),
            res_b: UnsafeCell::new(None),
            panic_b: Mutex::new(None),
        };
        let mut res_a: Option<RA> = None;
        let mut panic_a: Option<Box<dyn Any + Send + 'static>> = None;

        let Some(inner) = self.inner.as_ref() else {
            let b = ctx.op_b.into_inner().unwrap();
            return (op_a(), b());
        };
        if IN_COMPUTE_WAVE.with(Cell::get) {
            let b = ctx.op_b.into_inner().unwrap();
            return (op_a(), b());
        }
        let Ok(_caller_guard) = inner.shared.caller_lock.try_lock() else {
            let b = ctx.op_b.into_inner().unwrap();
            return (op_a(), b());
        };
        let _in_wave = InWaveGuard::enter();
        let shared = &inner.shared;

        // SAFETY: Holding `caller_lock` and previous wave reached `remaining_bg == 0`.
        unsafe {
            *shared.wave.get() = WaveDescriptor {
                run_fn: run_join_wave::<B, RB>,
                ctx_ptr: (&raw const ctx).cast::<()>(),
            };
        }
        // `join` only needs 1 background worker (`worker_slots[0]`); keep all other workers asleep!
        shared.remaining_bg.0.store(1, Ordering::Release);
        shared.worker_slots[0].wake_for_wave();

        {
            let _barrier = WaveBarrierGuard(shared);
            match std::panic::catch_unwind(AssertUnwindSafe(op_a)) {
                Ok(val) => res_a = Some(val),
                Err(payload) => panic_a = Some(payload),
            }
            // If no background worker claimed `op_b` yet, execute it on the caller immediately.
            if !ctx.claimed.swap(true, Ordering::AcqRel) {
                let task = unsafe { (*ctx.op_b.get()).take() };
                if let Some(b) = task {
                    match std::panic::catch_unwind(AssertUnwindSafe(b)) {
                        Ok(val) => unsafe {
                            *ctx.res_b.get() = Some(val);
                        },
                        Err(payload) => {
                            *ctx.panic_b.lock().unwrap_or_else(|p| p.into_inner()) = Some(payload);
                        }
                    }
                }
            }
        }

        if let Some(payload) = panic_a {
            std::panic::resume_unwind(payload);
        }
        if let Some(payload) = ctx
            .panic_b
            .into_inner()
            .unwrap_or_else(|p| p.into_inner())
        {
            std::panic::resume_unwind(payload);
        }
        (
            res_a.expect("op_a completed"),
            ctx.res_b.into_inner().expect("op_b completed"),
        )
    }

    /// Executes a scoped batch of heterogeneous tasks borrowing stack data `'scope`.
    ///
    /// Tasks registered via [`ComputeScope::spawn`] execute together in a single lock-free
    /// parallel wave across all compute workers before `scope()` returns (or inline when
    /// `!self.is_parallel()`).
    pub fn scope<'scope, F, R>(&self, f: F) -> R
    where
        F: FnOnce(&ComputeScope<'scope>) -> R,
    {
        let scope = ComputeScope {
            tasks: Mutex::new(Vec::new()),
        };
        let ret = f(&scope);
        let mut tasks = scope.tasks.into_inner().unwrap_or_else(|p| p.into_inner());
        if tasks.is_empty() {
            return ret;
        }
        if !self.is_parallel() || tasks.len() == 1 {
            for task in tasks.into_iter().flatten() {
                task();
            }
            return ret;
        }
        self.par_for_each_mut_with_min_batch(&mut tasks, 2, |_, slot| {
            if let Some(task) = slot.take() {
                task();
            }
        });
        ret
    }
}

type ScopedTask<'scope> = Box<dyn FnOnce() + Send + 'scope>;

/// Scoped task collector passed to [`ComputePool::scope`].
pub struct ComputeScope<'scope> {
    tasks: Mutex<Vec<Option<ScopedTask<'scope>>>>,
}

impl<'scope> ComputeScope<'scope> {
    /// Schedules a closure borrowing `'scope` data to run in the scope's parallel wave.
    pub fn spawn<F>(&self, task: F)
    where
        F: FnOnce() + Send + 'scope,
    {
        self.tasks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(Some(Box::new(task)));
    }
}

fn noop_wave(_ctx: *const (), _worker: usize) {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn inline_pool_spawns_no_threads_and_matches_parallel_outputs() {
        let inline = ComputePool::inline();
        assert!(!inline.is_parallel());
        assert_eq!(inline.num_workers(), 1);

        let parallel = ComputePool::new(ComputePoolConfig {
            workers: 4,
            min_batch: 2,
            spin_window: Duration::from_micros(25),
            ..ComputePoolConfig::default()
        });
        assert!(parallel.is_parallel());
        assert_eq!(parallel.num_workers(), 4);

        let input: Vec<u64> = (0..128).collect();
        let seq = inline.par_map(&input, |x| x.wrapping_mul(31).wrapping_add(7));
        let par = parallel.par_map(&input, |x| x.wrapping_mul(31).wrapping_add(7));
        assert_eq!(seq, par);

        let mut seq_mut = input.clone();
        let mut par_mut = input.clone();
        inline.par_for_each_mut(&mut seq_mut, |i, v| *v += i as u64);
        parallel.par_for_each_mut(&mut par_mut, |i, v| *v += i as u64);
        assert_eq!(seq_mut, par_mut);
    }

    #[test]
    fn parallel_pool_actually_executes_concurrently_across_multiple_threads() {
        let pool = ComputePool::new(ComputePoolConfig {
            workers: 4,
            min_batch: 2,
            spin_window: Duration::from_micros(50),
            ..ComputePoolConfig::default()
        });
        // A 4-party barrier inside a 4-item wave ONLY completes if all 4 workers (caller + 3 bg)
        // genuinely execute concurrently!
        let barrier = Barrier::new(4);
        let mut flags = [false; 4];
        pool.par_for_each_mut_with_min_batch(&mut flags, 2, |_, flag| {
            barrier.wait();
            *flag = true;
        });
        assert_eq!(flags, [true; 4]);

        // Also verify `join` executes both arms truly concurrently via a 2-party barrier.
        let join_barrier = Barrier::new(2);
        let (a, b) = pool.join(
            || {
                join_barrier.wait();
                11u32
            },
            || {
                join_barrier.wait();
                22u32
            },
        );
        assert_eq!((a, b), (11, 22));
    }

    #[test]
    fn nested_parallel_calls_and_scope_never_deadlock() {
        let pool = ComputePool::new(ComputePoolConfig {
            workers: 3,
            min_batch: 2,
            spin_window: Duration::from_micros(10),
            ..ComputePoolConfig::default()
        });
        let data = [1u32, 2, 3, 4, 5, 6];
        let mut sum_a = 0u32;
        let mut sum_b = 0u32;
        pool.scope(|s| {
            s.spawn(|| {
                let nested = pool.par_map(&data, |x| x * 2);
                sum_a = nested.into_iter().sum();
            });
            s.spawn(|| {
                let (x, y) = pool.join(|| data[0] + data[1], || data[2] + data[3]);
                sum_b = x + y;
            });
        });
        assert_eq!(sum_a, 42);
        assert_eq!(sum_b, 10);
    }

    #[test]
    fn panic_in_worker_propagates_cleanly_and_pool_remains_usable() {
        let pool = ComputePool::new(ComputePoolConfig {
            workers: 4,
            min_batch: 2,
            spin_window: Duration::from_micros(10),
            ..ComputePoolConfig::default()
        });
        let mut items = vec![0usize; 16];
        let caught = std::panic::catch_unwind(AssertUnwindSafe(|| {
            pool.par_for_each_mut_with_min_batch(&mut items, 2, |idx, _| {
                if idx == 7 {
                    panic!("intentional compute worker panic");
                }
            });
        }));
        assert!(caught.is_err());

        // Pool remains completely healthy for subsequent waves (even after workers park on idle).
        std::thread::sleep(Duration::from_millis(5));
        let out = pool.par_map_indexed_with_min_batch(16, 2, |i| i * 3);
        assert_eq!(out, (0..16).map(|i| i * 3).collect::<Vec<_>>());

        // Verify unordered map-reduce folds across workers with zero ordering overhead.
        let sum = pool.par_fold_reduce_with_min_batch(
            100,
            2,
            || 0usize,
            |acc, i| *acc += i,
            |a, b| a + b,
        );
        assert_eq!(sum, (0..100).sum::<usize>());
    }

    #[test]
    fn worker_start_hook_panic_propagates_cleanly_without_deadlock() {
        let caught = std::panic::catch_unwind(AssertUnwindSafe(|| {
            ComputePool::with_worker_start_hook(
                ComputePoolConfig {
                    workers: 4,
                    min_batch: 2,
                    spin_window: Duration::from_micros(10),
                    ..ComputePoolConfig::default()
                },
                Some(Arc::new(|idx| {
                    if idx == 1 {
                        panic!("intentional worker start hook failure");
                    }
                })),
            )
        }));
        assert!(
            caught.is_err(),
            "panicking startup hook must fail pool construction instead of returning a broken pool"
        );
    }
}
