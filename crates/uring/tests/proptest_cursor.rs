use std::{fmt::Debug, mem::MaybeUninit};

use bytes::{Buf, BufMut};
use proptest::{prelude::*, string::bytes_regex};
use proptest_derive::Arbitrary;

use rivio_uring::memory::cursor::Cursor;

const TEST_LEN: usize = 8 * 1024;

fn any_bytes_with_max_len(len: usize) -> impl Strategy<Value = Vec<u8>> {
    bytes_regex(&format!("(?s-u:.{{1,{len}}})")).expect("invalid regex for bytes strategy")
}

#[derive(Arbitrary)]
enum Operation {
    #[proptest(strategy = "(0..=TEST_LEN).prop_map(Operation::Read)")]
    Read(usize),
    #[proptest(strategy = "any_bytes_with_max_len(TEST_LEN).prop_map(Operation::Write)")]
    Write(Vec<u8>),
    #[proptest(strategy = "(0..=TEST_LEN).prop_map(Operation::Advance)")]
    Advance(usize),
    Reset,
}

impl Debug for Operation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(len) => f.debug_tuple("Read").field(len).finish(),
            Self::Write(data) => f
                .debug_tuple("Write")
                .field(&String::from_utf8_lossy(data))
                .finish(),
            Self::Advance(cnt) => f.debug_tuple("Advance").field(cnt).finish(),
            Self::Reset => f.debug_tuple("Reset").finish(),
        }
    }
}

proptest! {
    #[test_log::test]
    fn random_operations_maintain_capacity_invariant(
        operations in prop::collection::vec(any::<Operation>(), 1..=32)
    ) {
        let buffer = vec![MaybeUninit::uninit(); TEST_LEN];
        let mut cursor = Cursor::new(buffer);

        // Track consumed bytes (pos) to verify the capacity invariant.
        // pos is not directly observable, so we maintain a shadow counter.
        let mut consumed = 0usize;

        for operation in operations {
            match operation {
                Operation::Read(len) => {
                    let len = std::cmp::min(len, cursor.remaining());
                    let result = cursor.copy_to_bytes(len);
                    prop_assert_eq!(result.len(), len);
                    consumed += len;
                },
                Operation::Write(data) => {
                    let len = std::cmp::min(data.len(), cursor.remaining_mut());
                    cursor.put(&data[..len]);
                },
                Operation::Advance(cnt) => {
                    let cnt = std::cmp::min(cnt, cursor.remaining());
                    cursor.advance(cnt);
                    consumed += cnt;
                },
                Operation::Reset => {
                    cursor.reset();
                    consumed = 0;
                },
            }
            // Invariant: pos + remaining + remaining_mut == capacity
            // Since pos == consumed, this is equivalent to:
            prop_assert_eq!(
                consumed + cursor.remaining() + cursor.remaining_mut(),
                TEST_LEN,
                "consumed + remaining() + remaining_mut() must equal capacity"
            );
        }
    }

    /// Verifies that data written into the cursor is read back correctly.
    #[test_log::test]
    fn write_read_data_integrity(
        data in any_bytes_with_max_len(TEST_LEN)
    ) {
        let buffer = vec![MaybeUninit::uninit(); TEST_LEN];
        let mut cursor = Cursor::new(buffer);

        cursor.put(&data[..]);
        prop_assert_eq!(cursor.remaining(), data.len());

        let read_back = cursor.copy_to_bytes(data.len());
        prop_assert_eq!(&read_back[..], &data[..], "data read back must match data written");
        prop_assert_eq!(cursor.remaining(), 0);
    }
}
