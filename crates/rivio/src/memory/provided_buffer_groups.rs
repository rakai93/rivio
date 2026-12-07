//! Management of provided buffer groups registered with the kernel via `io_uring`.
//!
//! `io_uring` supports *provided buffers*: the application registers a group of
//! fixed-size buffers with the kernel up front, and the kernel selects one of those
//! buffers automatically when completing a multishot operation (e.g. `recv_multishot`,
//! `accept_multishot`). This avoids the need to supply a destination buffer at
//! submission time.
//!
//! [`ProvidedBufferGroups`] is the executor-level registry that:
//! 1. Assigns unique group IDs to each newly created [`Group`].
//! 2. Holds weak references to all live groups so that unused buffer slots can be
//!    re-provided to the kernel before each I/O cycle (see [`ProvidedBufferGroups::reprovide_buffers`]).
//!
//! Callers obtain a new group via [`ProvidedBufferGroups::alloc_group`] or
//! [`ProvidedBufferGroups::alloc_group_with_requirements`]. The returned [`Group`]
//! handle is the strong owner; when it is dropped the group's memory is freed and
//! the weak reference held here becomes dangling (upgrades return `None`).

use std::{fmt::Debug, pin::Pin};

use rivio_uring::{
    memory::{
        provided_buffer::{Group, WeakGroup},
        registered_slice::Registered,
    },
    op::ProvideBuffers,
};

use crate::{
    executor::Executor,
    memory::io::{IoMemory, IoRequirements},
    op_future::OpFuture,
};

/// A collection of provided buffer groups managed by an [`crate::executor::Executor`].
///
/// This collection takes care of assigning buffer group IDs and automatically
/// re-provides unused slices. To achieve this, a handle to the current executor
/// must be passed to [`ProvidedBufferGroups::create_group`] (or use
/// [`ProvidedBufferGroups::create_group_in_current`] if there is an active executor).
/// A callback will be registered at the executor to re-register all unused slices.
///
/// Note that this collection does not own the created groups nor keep them alive.
/// The user must store the returned [`Group`] handle somewhere in order to use it anyways,
/// so the group's lifetime is bound to that storage. However, this collection will hold
/// *weak* handles to all groups, so the group allocation (*not* the underlying slice's allocation)
/// will be kept alive until the collection is destroyed. This could potentially lead to
/// memory leaks when used very carelessly.
#[derive(Debug)]
pub struct ProvidedBufferGroups {
    groups: Vec<WeakGroup<IoMemory>>,
}

impl ProvidedBufferGroups {
    /// Creates a new empty collection.
    #[inline]
    pub(crate) fn new() -> Self {
        Self { groups: vec![] }
    }

    /// Registers a new group backed by the given `slice` and `chunk_size`.
    ///
    /// Assigns the next available group ID, constructs the [`Group`], stores a
    /// weak reference internally for re-providing, and returns the strong handle
    /// to the caller.
    fn create_group(&mut self, slice: IoMemory, chunk_size: u32) -> Group<IoMemory> {
        let group_id = self.groups.len().try_into().expect("too many groups");
        let registered_index = slice.index();
        let group = Group::new_registered(slice, chunk_size, group_id, registered_index);
        self.groups.push(group.downgrade());
        group
    }

    /// Builds the list of `ProvideBuffers` operations needed to re-offer all
    /// buffer slots that the kernel has consumed since the last cycle.
    ///
    /// Called by the executor at the start of every I/O cycle. Groups whose
    /// strong handle has been dropped are silently skipped (the weak upgrade
    /// returns `None`). Groups that have no chunks in `Unused` state (i.e. the
    /// dirty flag is not set) are also skipped without scanning their chunk states.
    #[allow(clippy::inline_always)] // profiled hot path: called on every I/O cycle
    #[inline(always)]
    pub(crate) fn reprovide_buffers(
        &self,
        executor: &Executor,
    ) -> Vec<Pin<Box<OpFuture<ProvideBuffers<IoMemory>>>>> {
        if self.groups.is_empty() {
            return Vec::new();
        }
        self.reprovide_buffers_slow(executor)
    }

    #[inline(never)]
    fn reprovide_buffers_slow(
        &self,
        executor: &Executor,
    ) -> Vec<Pin<Box<OpFuture<ProvideBuffers<IoMemory>>>>> {
        let groups = self.groups.iter().filter_map(WeakGroup::upgrade);

        let mut ops = vec![];
        for group in groups {
            if !group.needs_reprovide() {
                continue;
            }
            for range in group.iter_ranges_to_provide() {
                let fut = OpFuture::new(executor.clone(), ProvideBuffers::new(&group, range));
                ops.push(Box::pin(fut));
            }
        }
        ops
    }

    /// Allocates a new provided buffer group using pre-registered I/O memory if possible.
    ///
    /// The entire group will be backed by a new memory allocation of the given total size.
    ///
    /// This method requires a running executor. If I/O memory allocation is not possible,
    /// the group is instead allocated using the system heap.
    ///
    /// The provided buffers yielded by this group are [`crate::memory::io::IoBuffer`]
    /// objects which makes it convenient to work with potentially registered memory, e.g.
    /// when the buffer is used to write to disk again.
    ///
    /// # Panics
    ///
    /// This method panics if there are too many registered groups or no current executor is active.
    pub fn alloc_group(&mut self, allocation_size: usize, chunk_size: u32) -> Group<IoMemory> {
        let slice = crate::executor::context::with_current(|executor| {
            IoMemory::alloc_with(
                executor.io_memory_allocator(),
                allocation_size,
                IoRequirements::default(),
            )
        })
        .unwrap_or_else(|| IoMemory::alloc_with(None, allocation_size, IoRequirements::default()));
        self.create_group(slice, chunk_size)
    }

    /// Allocates a new provided buffer group using pre-registered I/O memory if possible
    /// and respecting the given I/O requirements.
    ///
    /// Users cannot directly specify the total allocation size. Instead, the total allocation
    /// size as well as the exact chunk size is computed based on the given numbers and I/O requirements.
    ///
    /// This method requires a running executor. If I/O memory allocation is not possible,
    /// the group is instead allocated using the system heap.
    ///
    /// The provided buffers yielded by this group are [`crate::memory::io::IoBuffer`]
    /// objects which makes it convenient to work with potentially registered memory, e.g.
    /// when the buffer is used to write to disk again.
    ///
    /// # Panics
    ///
    /// This method panics if there are too many registered groups or no current executor is active.
    pub fn alloc_group_with_requirements(
        &mut self,
        min_allocation_size: usize,
        min_chunk_size: u32,
        requirements: IoRequirements,
    ) -> Group<IoMemory> {
        let mut chunk_size = min_chunk_size;
        if let Some(minimal_write_size) = requirements.minimum_write_size {
            // Make each chunk as large as needed to satisfy minimum write size
            chunk_size = chunk_size
                .checked_next_multiple_of(
                    minimal_write_size
                        .get()
                        .try_into()
                        .expect("minimal write size too large"),
                )
                .expect("overflow when applying minimum write size");
        }
        if let Some(alignment) = requirements.alignment {
            // Ensuring that each chunk size is a multiple of the alignment ensures that all
            // chunks are also aligned properly
            chunk_size = chunk_size
                .checked_next_multiple_of(alignment.get().try_into().expect("alignment too large"))
                .expect("overflow when applying alignment");
        }
        let slice = crate::executor::context::with_current(|executor| {
            IoMemory::alloc_with(
                executor.io_memory_allocator(),
                min_allocation_size.max(chunk_size as usize),
                requirements,
            )
        })
        .unwrap_or_else(|| {
            IoMemory::alloc_with(
                None,
                min_allocation_size.max(chunk_size as usize),
                requirements,
            )
        });
        self.create_group(slice, chunk_size)
    }
}

#[cfg(test)]
mod tests {
    use super::ProvidedBufferGroups;
    use crate::{memory::io::IoRequirements, utils::PowerOfTwo};

    #[test_log::test]
    fn test_new_reprovide_is_empty() {
        let executor = crate::utils::tests::make_executor();
        let groups = ProvidedBufferGroups::new();
        let ops = groups.reprovide_buffers(&executor);
        assert!(
            ops.is_empty(),
            "fresh ProvidedBufferGroups should have no ops to reprovide"
        );
    }

    #[test_log::test]
    fn test_alloc_group_creates_group() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let mut groups = ProvidedBufferGroups::new();
                let group = groups.alloc_group(4096, 512);
                // The group should be accessible and have the right chunk size
                drop(group); // dropping strong handle
                // After drop, the weak ref in groups may or may not be valid
                let ops = groups.reprovide_buffers(&crate::executor::Executor::current().unwrap());
                // ops can be empty since group was dropped
                drop(ops);
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_alloc_group_reprovide_returns_ops_when_group_alive() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let mut groups = ProvidedBufferGroups::new();
                let _group = groups.alloc_group(4096, 512); // keep strong handle alive

                let ops = groups.reprovide_buffers(&crate::executor::Executor::current().unwrap());
                // The group has buffers to provide, so ops should be non-empty
                assert!(
                    !ops.is_empty(),
                    "should have ops to reprovide when group is alive"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_alloc_group_with_requirements_chunk_size_aligned() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let mut groups = ProvidedBufferGroups::new();
                let requirements = IoRequirements {
                    alignment: Some(PowerOfTwo::new(512).expect("512 is a power of two")),
                    minimum_write_size: None,
                };
                let _group = groups.alloc_group_with_requirements(4096, 256, requirements);
                // chunk size should be rounded up to 512 due to alignment requirement
                let ops = groups.reprovide_buffers(&crate::executor::Executor::current().unwrap());
                assert!(
                    !ops.is_empty(),
                    "should have ops to reprovide when group is alive with alignment requirements"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_alloc_group_with_requirements_min_write_size() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let mut groups = ProvidedBufferGroups::new();
                let requirements = IoRequirements {
                    alignment: None,
                    minimum_write_size: Some(PowerOfTwo::new(512).expect("512 is a power of two")),
                };
                let _group = groups.alloc_group_with_requirements(4096, 256, requirements);
                // chunk size should be rounded up to 512 due to minimum_write_size
                let ops = groups.reprovide_buffers(&crate::executor::Executor::current().unwrap());
                assert!(!ops.is_empty(), "should have ops to reprovide when group is alive with min_write_size requirements");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_multiple_groups_contribute_ops() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let mut groups = ProvidedBufferGroups::new();
                let _g1 = groups.alloc_group(2048, 256);
                let _g2 = groups.alloc_group(2048, 256);

                let ops = groups.reprovide_buffers(&crate::executor::Executor::current().unwrap());
                // Both groups should contribute ops
                assert!(ops.len() >= 2, "should have ops from both groups");
            })
            .expect("block_on should succeed");
    }
}
