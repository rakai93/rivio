use std::{cell::Cell, pin::Pin, rc::Rc};

#[cfg(test)]
use std::{
    cell::RefCell,
    collections::VecDeque,
    ops::Deref,
    ptr::NonNull,
    sync::{Arc, Mutex},
    task::{Wake, Waker},
};

use rivio_uring::{
    Cqe, Sqe,
    liburing::io_uring_prep_nop,
    op::{CheckedMultishotOp, CheckedOp, KernelResidual},
    probe::UringOperation,
};

#[cfg(test)]
use rivio_uring::{
    OpKey, Result as UringResult,
    liburing::{io_uring_params, statx},
    memory::{PinnedRawSlice, StableRawSlice, registered_slice::RegisteredSlice},
    op::{Op, StoresOp},
};

#[cfg(test)]
use smallvec::SmallVec;

/// Waker that sets a shared boolean flag to `true` when woken.
///
/// Use [`WakeFlag::new`] to create a `(Waker, Arc<Mutex<bool>>)` pair, then
/// assert on the flag after the operation under test completes.
#[cfg(test)]
struct WakeFlagInner(Arc<Mutex<bool>>);

#[cfg(test)]
impl Wake for WakeFlagInner {
    fn wake(self: Arc<Self>) {
        *self.0.lock().unwrap() = true;
    }
}

/// Creates a waker that sets a shared flag to `true` when woken.
///
/// Returns `(waker, flag)` where `flag` can be inspected after the test action.
#[cfg(test)]
pub fn wake_flag() -> (Waker, Arc<Mutex<bool>>) {
    let flag = Arc::new(Mutex::new(false));
    let waker = Waker::from(Arc::new(WakeFlagInner(flag.clone())));
    (waker, flag)
}

/// Creates a pair of distinct wakers (both no-ops) that compare as not-equal.
///
/// Useful for testing code paths that detect when a different waker is registered.
#[cfg(test)]
#[allow(clippy::manual_noop_waker)]
pub fn distinct_wakers() -> (Waker, Waker) {
    struct DistinctWake;
    impl Wake for DistinctWake {
        fn wake(self: Arc<Self>) {}
    }

    let w1 = Waker::from(Arc::new(DistinctWake));
    let w2 = Waker::from(Arc::new(DistinctWake));
    (w1, w2)
}

#[cfg(test)]
type Expectation = Box<dyn Fn(&Sqe) -> Option<Cqe>>;

/// Helper that tracks if a [`TrackedOp`] has been prepared, completed and dropped.
#[derive(Default, Debug, PartialEq)]
pub struct Tracker {
    pub prepared: Cell<bool>,
    pub completed: Cell<bool>,
    pub dropped: Cell<bool>,
}

/// Simple `nop` operation that tracks its current status.
#[derive(Debug)]
pub struct TrackedOp {
    pub tracker: Rc<Tracker>,
}

impl CheckedOp for TrackedOp {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "run a dummy op")
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Nop
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        self.tracker.prepared.set(true);
        // SAFETY: `sqe` is a valid, writable SQE from the ring provided by
        // the io_uring submission path. `io_uring_prep_nop` only writes the
        // opcode field and requires no fd, buffer pointer, or size.
        unsafe {
            io_uring_prep_nop(sqe.as_sqe_ptr());
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        self.tracker.completed.set(true);
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

impl CheckedMultishotOp for TrackedOp {}

impl Drop for TrackedOp {
    fn drop(&mut self) {
        self.tracker.dropped.set(true);
    }
}

/// A pending operation stored in the test ring's queue.
#[cfg(test)]
struct PendingOp {
    op: Option<*mut dyn Op>,
    waker: Waker,
    cqe: Cqe,
}

/// A detached operation kept alive until its CQE is delivered.
#[cfg(test)]
type DetachedOp = (Pin<Box<dyn StoresOp>>, Waker, Cqe);

/// Shared mutable state for the test ring and [`TestExecutor`].
#[cfg(test)]
#[derive(Default)]
pub(crate) struct MockState {
    pending: VecDeque<PendingOp>,
    detached: Vec<DetachedOp>,
    expectations: Vec<Expectation>,
    strict: bool,
}

#[cfg(test)]
impl std::fmt::Debug for MockState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockState")
            .field("pending_count", &self.pending.len())
            .field("detached_count", &self.detached.len())
            .field("expectations_count", &self.expectations.len())
            .field("strict", &self.strict)
            .finish()
    }
}

/// Test replacement for [`rivio_uring::Uring`].
///
/// Implements the same public method signatures so the executor type alias
/// `type Uring = TestUring` works transparently.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct TestUring {
    pub(crate) state: Rc<RefCell<MockState>>,
    #[allow(dead_code)] // Kept to satisfy the `params()` method required by Executor internals
    params: io_uring_params,
}

#[cfg(test)]
#[allow(dead_code, clippy::unused_self)] // Methods required by Uring interface but not exercised in all test scenarios
impl TestUring {
    /// Prepares an op via its raw pointer and returns the resulting SQE.
    ///
    /// For Statx ops, zero-initializes the output buffer so `complete_ok` can
    /// safely call `assume_init()`.
    unsafe fn prepare_op(op: *mut dyn Op) -> Sqe {
        let mut sqe = Sqe::ZEROED;
        // SAFETY: Caller guarantees op is valid and pinned.
        unsafe { Pin::new_unchecked(&mut *op).prepare(&mut sqe) };

        if sqe.opcode == UringOperation::Statx {
            // SAFETY: prepare stored a valid pointer to the Statx::result field in sqe.off
            unsafe {
                let statxbuf = sqe.off as *mut statx;
                statxbuf.write(std::mem::zeroed());
            }
        }

        sqe
    }

    /// Resolves a CQE for the given SQE against registered expectations.
    fn resolve_cqe(state: &mut MockState, sqe: &Sqe) -> Cqe {
        // The executor's notifier always submits a Read on a real eventfd (fd > 0).
        // Mock file fds are 0 (from Cqe::ZEROED returned by the mock OpenAt).
        // Skip expectation matching for notifier reads.
        let is_notifier_read = sqe.opcode == UringOperation::Read && sqe.fd != 0;
        if is_notifier_read {
            return Cqe::ZEROED;
        }

        // Find and execute the first matching expectation in a single pass.
        // Each closure may have side effects (e.g. writing to sqe.addr), so we
        // must NOT call it more than once for the same SQE.
        let mut matched_idx = None;
        let mut result = None;
        for (i, f) in state.expectations.iter().enumerate() {
            if let Some(cqe) = f(sqe) {
                matched_idx = Some(i);
                result = Some(cqe);
                break;
            }
        }

        match (matched_idx, result) {
            (Some(idx), Some(cqe)) => {
                drop(state.expectations.remove(idx));
                cqe
            }
            _ if state.strict => {
                panic!(
                    "strict mode: enqueued op (opcode={:?}) has no matching expectation",
                    sqe.opcode
                )
            }
            _ => Cqe::ZEROED,
        }
    }

    #[allow(clippy::unnecessary_wraps)] // Return type must match Uring interface
    pub unsafe fn enqueue(&mut self, op: *mut dyn Op, waker: &Waker) -> UringResult<OpKey> {
        // SAFETY: `op` is valid and pinned — caller upholds the `enqueue` safety contract.
        let sqe = unsafe { Self::prepare_op(op) };
        let mut state = self.state.borrow_mut();
        let cqe = Self::resolve_cqe(&mut state, &sqe);
        state.pending.push_back(PendingOp {
            op: Some(op),
            waker: waker.clone(),
            cqe,
        });
        Ok(OpKey::from_index(state.pending.len() - 1))
    }

    pub unsafe fn enqueue_linked(
        &mut self,
        ops: &[*mut dyn Op],
        waker: &Waker,
    ) -> UringResult<SmallVec<[OpKey; 3]>> {
        let mut indices = SmallVec::with_capacity(ops.len());
        for &op in ops {
            // SAFETY: Caller guarantees all pointers are valid.
            let index = unsafe { self.enqueue(op, waker)? };
            indices.push(index);
        }
        Ok(indices)
    }

    pub unsafe fn enqueue_hardlinked(
        &mut self,
        ops: &[*mut dyn Op],
        waker: &Waker,
    ) -> UringResult<SmallVec<[OpKey; 3]>> {
        // SAFETY: Same contract as enqueue_linked.
        unsafe { self.enqueue_linked(ops, waker) }
    }

    /// # Safety
    ///
    /// `index` must refer to a live slot returned by [`enqueue`](Self::enqueue).
    #[allow(clippy::unused_self)] // Method required by Uring interface
    pub unsafe fn set_waker(&mut self, _key: OpKey, _waker: &Waker) {
        // No-op in tests: ops complete synchronously on poll.
    }

    /// # Safety
    ///
    /// `index` must refer to a live slot returned by [`enqueue`](Self::enqueue).
    #[allow(clippy::unused_self)] // Method required by Uring interface
    pub unsafe fn cancel_slot(&mut self, key: OpKey, _residual: KernelResidual) {
        // Mark the pending op as cancelled so poll() won't dereference the pointer.
        let mut state = self.state.borrow_mut();
        if let Some(pending) = state.pending.get_mut(key.index()) {
            pending.op = None;
        }
    }

    /// # Safety
    ///
    /// `index` must refer to a live slot returned by [`enqueue`](Self::enqueue).
    pub unsafe fn detach_slot(&mut self, _key: OpKey, op: Pin<Box<dyn StoresOp>>) {
        // Store the detached op so it gets completed on next poll.
        let mut state = self.state.borrow_mut();
        let waker = Waker::noop();
        state.detached.push((op, waker.clone(), Cqe::ZEROED));
    }

    #[allow(clippy::unnecessary_wraps)] // Return type must match Uring interface
    pub fn poll(&mut self) -> UringResult<()> {
        // Drain pending ops and complete them.
        let ops: Vec<_> = self.state.borrow_mut().pending.drain(..).collect();
        for PendingOp { op, waker, mut cqe } in ops {
            let Some(op) = op else {
                // Op was cancelled — skip without dereferencing the pointer.
                continue;
            };
            // SAFETY: The op pointer was valid at enqueue time and the test
            // guarantees it remains alive until poll (single-threaded, synchronous).
            unsafe { Pin::new_unchecked(&mut *op).complete(&mut cqe) };
            waker.wake();
        }

        // Complete detached ops too.
        let detached = std::mem::take(&mut self.state.borrow_mut().detached);
        for (mut op, waker, mut cqe) in detached {
            // SAFETY: `op` is a Pin<Box<dyn StoresOp>> kept alive in `detached`.
            // `op_mut` returns a pinned reference to the inner Op which is valid
            // for the lifetime of `op`. The pointer outlives this call.
            unsafe { op.as_mut().op_mut().complete(&mut cqe) };
            waker.wake();
        }

        Ok(())
    }

    pub fn poll_wait(&mut self) -> UringResult<()> {
        {
            let state = self.state.borrow();
            if state.pending.is_empty() && state.detached.is_empty() {
                return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock).into());
            }
        }
        self.poll()
    }

    #[allow(clippy::unused_self)]
    pub fn poll_spin(&self, _max_iterations: u32) -> bool {
        !self.state.borrow().pending.is_empty()
    }

    #[allow(clippy::unnecessary_wraps)] // Return type must match Uring interface
    #[allow(clippy::unused_self)] // Method required by Uring interface
    pub fn submit_pending(&mut self) -> UringResult<()> {
        Ok(())
    }

    pub fn is_idle(&self) -> bool {
        let state = self.state.borrow();
        state.pending.is_empty() && state.detached.is_empty()
    }

    #[allow(clippy::unused_self)] // Method required by Uring interface
    pub fn sq_space_left(&self) -> u32 {
        256
    }

    #[allow(clippy::unused_self)] // Method required by Uring interface
    pub fn is_sqpoll(&self) -> bool {
        false
    }

    pub fn ring_fd(&self) -> i32 {
        0
    }

    pub fn params(&self) -> &io_uring_params {
        &self.params
    }

    #[allow(clippy::unused_self)] // Method required by Uring interface
    pub fn probe(&mut self) -> UringResult<rivio_uring::probe::Probe> {
        // Return error — executor uses NO_PROBE flag in tests to skip this.
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into())
    }

    #[allow(clippy::unnecessary_wraps)] // Return type must match Uring interface
    #[allow(clippy::unused_self)] // Method required by Uring interface
    pub fn register_buffer<B: StableRawSlice + 'static>(
        &mut self,
        buffer: B,
    ) -> UringResult<RegisteredSlice<B>> {
        Ok(RegisteredSlice::new(buffer, 0))
    }

    #[allow(clippy::unnecessary_wraps)] // Return type must match Uring interface
    #[allow(clippy::unused_self)] // Method required by Uring interface
    pub fn register_files(&mut self, _fds: &[std::os::fd::RawFd]) -> UringResult<()> {
        Ok(())
    }

    #[allow(clippy::unnecessary_wraps)] // Return type must match Uring interface
    #[allow(clippy::unused_self)] // Method required by Uring interface
    pub fn update_registered_file(
        &mut self,
        _index: u32,
        _fd: std::os::fd::RawFd,
    ) -> UringResult<()> {
        Ok(())
    }
}

#[cfg(test)]
impl Default for TestUring {
    fn default() -> Self {
        Self {
            state: Rc::new(RefCell::new(MockState::default())),
            // SAFETY: All-zero `io_uring_params` is valid — all numeric fields
            // default to 0 (meaning "not set / use default") and the struct has
            // no invariants that forbid zeroing.
            params: unsafe { std::mem::zeroed() },
        }
    }
}

#[cfg(test)]
impl rivio_uring::UringImpl for TestUring {
    fn init(
        _entries: u32,
        _params: &mut io_uring_params,
        _registered_slices: &[NonNull<PinnedRawSlice>],
    ) -> UringResult<Self> {
        Ok(TestUring {
            state: Rc::new(RefCell::new(MockState::default())),
            // SAFETY: zeroed io_uring_params is valid
            params: unsafe { std::mem::zeroed() },
        })
    }
}

/// A test executor facade returned by [`make_executor`].
///
/// Implements [`Deref<Target = Executor>`] so all executor methods such as
/// [`block_on`] are available directly on the facade.
///
/// For tests that need precise control over mock behaviour, use
/// [`TestExecutor::expect_op`] or [`TestExecutor::expect_sqe`] to register
/// expectations before calling `block_on`.
///
/// [`block_on`]: crate::executor::Executor::block_on
#[cfg(test)]
pub struct TestExecutor {
    executor: crate::executor::Executor,
    state: Rc<RefCell<MockState>>,
}

#[cfg(test)]
impl Deref for TestExecutor {
    type Target = crate::executor::Executor;

    fn deref(&self) -> &Self::Target {
        &self.executor
    }
}

#[cfg(test)]
impl TestExecutor {
    /// Returns the number of I/O operations currently waiting to be completed.
    pub fn pending_count(&self) -> usize {
        self.state.borrow().pending.len()
    }

    /// Registers an expectation: the closure receives each enqueued [`Sqe`] and
    /// returns `Some(cqe)` if it matches, or `None` to pass to the next expectation.
    ///
    /// Calling this method enables strict mode.
    pub fn expect_sqe(&self, f: impl Fn(&Sqe) -> Option<Cqe> + 'static) {
        let mut state = self.state.borrow_mut();
        state.strict = true;
        state.expectations.push(Box::new(f));
    }

    /// Convenience wrapper that matches by opcode and returns a fixed [`Cqe`].
    pub fn expect_op(&self, opcode: UringOperation, cqe: Cqe) {
        self.expect_sqe(move |sqe| (sqe.opcode == opcode).then_some(cqe));
    }
}

/// Constructs a [`Cqe`] with the given `result` value and all other fields zeroed.
#[cfg(test)]
pub fn cqe_with_result(result: i32) -> Cqe {
    let mut cqe = Cqe::ZEROED;
    cqe.result = result;
    cqe
}

/// Writes `data` into the read buffer pointed to by `sqe.addr` and returns a [`Cqe`]
/// with `result` set to the number of bytes written.
///
/// # Panics
///
/// Panics if `data.len()` exceeds `i32::MAX`.
///
/// # Safety
///
/// `sqe.addr` must be a valid pointer to at least `data.len()` writable bytes.
#[cfg(test)]
pub fn copy_into_sqe_addr(sqe: &Sqe, data: &[u8]) -> Cqe {
    // SAFETY: Caller guarantees sqe.addr points to at least data.len() writable bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(data.as_ptr(), sqe.addr as *mut u8, data.len());
    }
    cqe_with_result(i32::try_from(data.len()).expect("data length exceeds i32::MAX"))
}

/// Returns the write buffer contents as a byte slice from an SQE prepared by a `Write` op.
///
/// # Safety
///
/// `sqe.addr` must be a valid pointer to `sqe.len` readable bytes that outlive the returned slice.
#[cfg(test)]
pub fn sqe_addr_as_slice(sqe: &Sqe) -> &[u8] {
    // SAFETY: Caller guarantees sqe.addr/sqe.len describe a valid, live slice.
    unsafe { std::slice::from_raw_parts(sqe.addr as *const u8, sqe.len as usize) }
}

/// Creates a [`TestExecutor`] suitable for unit tests.
///
/// The underlying [`TestUring`] completes all enqueued ops on each `poll` cycle.
/// Use [`TestExecutor::expect_op`] or [`TestExecutor::expect_sqe`] to control
/// what CQE each operation receives.
///
/// # Panics
///
/// Panics if the executor cannot be built.
#[cfg(test)]
pub fn make_executor() -> TestExecutor {
    let executor = crate::executor::Executor::builder()
        .build()
        .expect("failed to create test executor");

    // Extract the TestUring's shared state from inside the executor.
    let state = executor.test_uring_state();

    TestExecutor { executor, state }
}
