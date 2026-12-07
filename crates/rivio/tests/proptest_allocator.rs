//! Property-based tests for the memory allocator.
//!
//! Requires the `testing` feature to access `rivio::memory::Allocator`.
#![cfg(feature = "testing")]

use std::alloc::Layout;

use proptest::prelude::*;
use proptest_derive::Arbitrary;

use rivio::memory::Allocator;
use rivio::uring::memory::{StableRawSlice, boxed_slice::BoxedRawSlice};

const POOL_SIZE: usize = 16 * 1024;
const MAX_ALLOC_SIZE: usize = 1024;

#[derive(Debug, Arbitrary)]
enum AllocOp {
    #[proptest(strategy = "(1..=MAX_ALLOC_SIZE).prop_map(AllocOp::Alloc)")]
    Alloc(usize),
    #[proptest(strategy = "(0..64usize).prop_map(AllocOp::Free)")]
    Free(usize),
}

proptest! {
    /// Random alloc/free sequences never produce overlapping allocations.
    #[test_log::test]
    fn no_overlapping_chunks(
        ops in prop::collection::vec(any::<AllocOp>(), 1..=64)
    ) {
        let alloc = Allocator::new(BoxedRawSlice::new(POOL_SIZE), Default::default())
            .expect("allocator init should succeed");
        let mut live: Vec<(usize, usize)> = Vec::new(); // (start_addr, size)
        let mut chunks: Vec<_> = Vec::new(); // keep chunks alive

        for op in ops {
            match op {
                AllocOp::Alloc(size) => {
                    let layout = Layout::from_size_align(size, 8).unwrap();
                    if let Some(chunk) = alloc.alloc(layout) {
                        let start = chunk.get_pinned_slice().as_ptr().addr();
                        let len = chunk.get_pinned_slice().len();

                        // Verify no overlap with any existing live allocation
                        for &(other_start, other_len) in &live {
                            let other_end = other_start + other_len;
                            let end = start + len;
                            prop_assert!(
                                end <= other_start || start >= other_end,
                                "overlap detected: [{start}..{end}) vs [{other_start}..{other_end})"
                            );
                        }

                        prop_assert_eq!(len, size, "chunk size must match requested layout");
                        live.push((start, len));
                        chunks.push(chunk);
                    }
                    // If alloc returns None, the pool is exhausted — that's fine
                },
                AllocOp::Free(idx) => {
                    if !chunks.is_empty() {
                        let i = idx % chunks.len();
                        chunks.swap_remove(i);
                        live.swap_remove(i);
                    }
                },
            }
        }
    }

    /// Freed memory can be reused by subsequent allocations.
    #[test_log::test]
    fn freed_memory_is_reusable(
        sizes in prop::collection::vec(1..=512usize, 4..=16)
    ) {
        let alloc = Allocator::new(BoxedRawSlice::new(POOL_SIZE), Default::default())
            .expect("allocator init should succeed");

        // Allocate all
        let mut chunks: Vec<_> = sizes.iter()
            .filter_map(|&size| {
                let layout = Layout::from_size_align(size, 8).unwrap();
                alloc.alloc(layout)
            })
            .collect();

        let allocated_count = chunks.len();
        prop_assert!(allocated_count > 0, "at least one allocation should succeed");

        // Free all
        chunks.clear();

        // Re-allocate same sizes — should all succeed since memory was returned
        let mut realloc_count = 0;
        for &size in &sizes[..allocated_count] {
            let layout = Layout::from_size_align(size, 8).unwrap();
            if alloc.alloc(layout).is_some() {
                realloc_count += 1;
            }
        }

        prop_assert_eq!(
            realloc_count, allocated_count,
            "all previously successful allocations should succeed again after freeing"
        );
    }
}
