use rivio::uring::memory::StableRawSlice;

use rivio::{Result, executor::Executor, memory::io::IoRequirements, utils::PowerOfTwo};

#[rivio::test(test = test_log::test)]
async fn test_alloc_group_without_io_memory() -> Result<()> {
    let executor = Executor::current().unwrap();
    let group = executor.provided_buffer_groups_mut().alloc_group(12, 3);
    rivio::await_group_ready(&group).await;
    assert_eq!(group.num_chunks(), 4);
    assert_eq!(group.chunk_size(), 3);

    for i in 0..3 {
        let chunk = group.pop(i);
        assert!(!chunk.get_ref().is_io_memory());
        assert_eq!(chunk.get_pinned_slice().len(), 3);
    }
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_alloc_group_without_io_memory_with_requirements() -> Result<()> {
    let executor = Executor::current().unwrap();
    let requirements = IoRequirements {
        alignment: Some(PowerOfTwo::new(16).unwrap()),
        minimum_write_size: Some(PowerOfTwo::new(8).unwrap()),
    };
    let group = executor
        .provided_buffer_groups_mut()
        .alloc_group_with_requirements(48, 3, requirements);
    rivio::await_group_ready(&group).await;
    assert_eq!(group.num_chunks(), 3);
    assert_eq!(group.chunk_size(), 16);

    for i in 0..3 {
        let chunk = group.pop(i);
        assert!(!chunk.get_ref().is_io_memory());
        let slice = chunk.get_pinned_slice();
        assert!(slice.as_ptr().addr().is_multiple_of(16));
        assert_eq!(slice.len(), 16);
    }
    Ok(())
}

#[rivio::test(io_memory = 4096, test = test_log::test)]
async fn test_alloc_group_with_io_memory() -> Result<()> {
    let executor = Executor::current().unwrap();
    let group = executor.provided_buffer_groups_mut().alloc_group(12, 3);
    rivio::await_group_ready(&group).await;
    assert_eq!(group.num_chunks(), 4);
    assert_eq!(group.chunk_size(), 3);

    for i in 0..3 {
        let chunk = group.pop(i);
        assert!(chunk.get_ref().is_io_memory());
        assert_eq!(chunk.get_pinned_slice().len(), 3);
    }
    Ok(())
}

#[rivio::test(io_memory = 4096, test = test_log::test)]
async fn test_alloc_group_with_io_memory_with_requirements() -> Result<()> {
    let executor = Executor::current().unwrap();
    let requirements = IoRequirements {
        alignment: Some(PowerOfTwo::new(16).unwrap()),
        minimum_write_size: Some(PowerOfTwo::new(8).unwrap()),
    };
    let group = executor
        .provided_buffer_groups_mut()
        .alloc_group_with_requirements(48, 3, requirements);
    rivio::await_group_ready(&group).await;
    assert_eq!(group.num_chunks(), 3);
    assert_eq!(group.chunk_size(), 16);

    for i in 0..3 {
        let chunk = group.pop(i);
        assert!(chunk.get_ref().is_io_memory());
        let slice = chunk.get_pinned_slice();
        assert!(slice.as_ptr().addr().is_multiple_of(16));
        assert_eq!(slice.len(), 16);
    }
    Ok(())
}
