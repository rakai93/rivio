use proptest::prelude::*;
use proptest_derive::Arbitrary;

use rivio_uring::memory::boxed_slice::BoxedRawSlice;
use rivio_uring::memory::provided_buffer::{Group, ProvidedChunk};

const NUM_CHUNKS: usize = 8;
const CHUNK_SIZE: u32 = 64;

#[derive(Debug, Arbitrary)]
enum GroupOp {
    ProvideAll,
    #[proptest(strategy = "(0..NUM_CHUNKS).prop_map(GroupOp::Pop)")]
    Pop(usize),
    #[proptest(strategy = "(0..NUM_CHUNKS).prop_map(GroupOp::Drop)")]
    Drop(usize),
}

proptest! {
    /// Random provide/pop/drop sequences maintain state machine invariants.
    #[test_log::test]
    fn state_machine_invariants(
        ops in prop::collection::vec(any::<GroupOp>(), 1..=64)
    ) {
        let group = Group::new(
            vec![0u8; NUM_CHUNKS * CHUNK_SIZE as usize],
            CHUNK_SIZE,
            0,
        );

        // Shadow state: true = Provided, false = not Provided (either Unused or InUse)
        let mut provided: Vec<bool> = vec![false; NUM_CHUNKS];
        let mut in_use: Vec<bool> = vec![false; NUM_CHUNKS];
        // Keep popped chunks alive
        let mut held: Vec<(usize, ProvidedChunk<BoxedRawSlice>)> = Vec::new();

        for op in ops {
            match op {
                GroupOp::ProvideAll => {
                    let ranges: Vec<_> = group.iter_ranges_to_provide().collect();
                    for range in ranges {
                        group.provide_buffers(range.clone());
                        for i in range {
                            provided[i] = true;
                        }
                    }
                },
                GroupOp::Pop(idx) => {
                    if provided[idx] {
                        let chunk = group.pop(idx);
                        provided[idx] = false;
                        in_use[idx] = true;
                        held.push((idx, chunk));
                    }
                },
                GroupOp::Drop(slot) => {
                    if !held.is_empty() {
                        let i = slot % held.len();
                        let (idx, chunk) = held.swap_remove(i);
                        drop(chunk);
                        in_use[idx] = false;
                    }
                },
            }

            // Invariant 1: iter_ranges_to_provide yields exactly the Unused chunks
            // (those that are neither Provided nor InUse)
            let unused_from_group: Vec<bool> = {
                let mut result = vec![false; NUM_CHUNKS];
                for range in group.iter_ranges_to_provide() {
                    for i in range {
                        result[i] = true;
                    }
                }
                result
            };
            for i in 0..NUM_CHUNKS {
                let expected_unused = !provided[i] && !in_use[i];
                prop_assert!(
                    unused_from_group[i] == expected_unused,
                    "chunk {}: iter_ranges_to_provide disagrees with shadow state \
                     (group says unused={}, shadow says provided={}, in_use={})",
                    i, unused_from_group[i], provided[i], in_use[i]
                );
            }

            // Invariant 2: has_provided_buffer matches shadow
            let shadow_has_provided = provided.contains(&true);
            prop_assert_eq!(
                group.has_provided_buffer(), shadow_has_provided,
                "has_provided_buffer disagrees with shadow state"
            );
        }
    }
}
