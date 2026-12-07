use std::path::Path;

use error_stack::ResultExt;
use futures_util::FutureExt;

use rivio::{Error, Result, fs::device::Device, utils::PowerOfTwo};

fn create_dev_dir(base: &Path) -> std::io::Result<()> {
    std::fs::write(base.join("alignment_offset"), "8")?;

    let queue_dir = base.join("queue");
    std::fs::create_dir(&queue_dir)?;

    std::fs::write(queue_dir.join("physical_block_size"), "4096")?;
    std::fs::write(queue_dir.join("logical_block_size"), "512")?;
    std::fs::write(queue_dir.join("minimum_io_size"), "16")?;
    std::fs::write(queue_dir.join("optimal_io_size"), "0")?;
    Ok(())
}

fn create_dev_dir_no_power_of_two(base: &Path) -> std::io::Result<()> {
    std::fs::write(base.join("alignment_offset"), "8")?;

    let queue_dir = base.join("queue");
    std::fs::create_dir(&queue_dir)?;

    std::fs::write(queue_dir.join("physical_block_size"), "13")?;
    std::fs::write(queue_dir.join("logical_block_size"), "512")?;
    std::fs::write(queue_dir.join("minimum_io_size"), "16")?;
    std::fs::write(queue_dir.join("optimal_io_size"), "0")?;
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_get() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    create_dev_dir(dir.path()).change_context(Error::IO)?;

    let expected = Device {
        alignment_offset: Some(PowerOfTwo::new(8).unwrap()),
        physical_block_size: PowerOfTwo::new(4096).unwrap(),
        logical_block_size: PowerOfTwo::new(512).unwrap(),
        minimum_io_size: Some(PowerOfTwo::new(16).unwrap()),
        optimal_io_size: None,
    };

    let device = Device::get(0, 0, Some(dir.path().to_path_buf())).await?;
    assert_eq!(device, expected);

    let device = Device::get(0, 0, Some(dir.path().to_path_buf()))
        .now_or_never()
        .expect("should immediately return cached device")?;
    assert_eq!(device, expected);

    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_get_default() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;

    let device = Device::get(0, 0, Some(dir.path().to_path_buf())).await?;
    assert_eq!(
        device,
        Device {
            alignment_offset: None,
            physical_block_size: PowerOfTwo::new(4096).unwrap(),
            logical_block_size: PowerOfTwo::new(512).unwrap(),
            minimum_io_size: None,
            optimal_io_size: None,
        }
    );
    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_no_integer() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    std::fs::write(dir.path().join("alignment_offset"), "abc").change_context(Error::IO)?;
    std::fs::create_dir(dir.path().join("queue")).change_context(Error::IO)?;

    let error = Device::get(0, 0, Some(dir.path().to_path_buf()))
        .await
        .expect_err("expected an error");
    assert!(
        format!("{error:?}").contains("failed to parse unsigned integer"),
        "unexpected error message: {error:?}"
    );
    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_no_power_of_two() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    create_dev_dir_no_power_of_two(dir.path()).change_context(Error::IO)?;

    let error = Device::get(0, 0, Some(dir.path().to_path_buf()))
        .await
        .expect_err("expected an error");
    assert!(
        format!("{error:?}").contains("is not a power of two"),
        "unexpected error message: {error:?}"
    );
    Result::Ok(())
}
