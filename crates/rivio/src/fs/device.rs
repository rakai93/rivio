use std::{
    collections::{HashMap, hash_map::Entry},
    path::{Path, PathBuf},
    sync::LazyLock,
};

use error_stack::IntoReport;
use futures_util::lock::Mutex;

use crate::{
    Error, Result, io::AsyncRead, memory::io::using_io_buffer_read, try_join, utils::PowerOfTwo,
};

use super::File;

/// Block-device parameters used to configure direct I/O operations.
///
/// Values are read from the kernel's sysfs interface under `/sys/dev/block/<major>:<minor>/`
/// and are cached globally. Callers should use [`Device::get`] rather than constructing
/// this type directly.
#[derive(derive_more::Debug, Clone, Copy, PartialEq, Eq)]
pub struct Device {
    /// The offset (in bytes) from the device's natural alignment to the start of the
    /// first logical block. `None` when the offset is zero (i.e., the device is already
    /// naturally aligned). Sourced from `alignment_offset` in the device's sysfs directory.
    #[debug("{}", alignment_offset.map_or(0, PowerOfTwo::get))]
    pub alignment_offset: Option<PowerOfTwo>,
    /// The physical block size of the device in bytes. I/O requests should ideally be
    /// aligned to this boundary for optimal performance. Sourced from
    /// `queue/physical_block_size` in the device's sysfs directory.
    pub physical_block_size: PowerOfTwo,
    /// The logical block size of the device in bytes. This is the minimum addressable
    /// unit for I/O: all read and write offsets and sizes must be multiples of this
    /// value when using direct I/O. Sourced from `queue/logical_block_size` in the
    /// device's sysfs directory.
    pub logical_block_size: PowerOfTwo,
    /// The minimum I/O size preferred by the device in bytes, if reported. `None` when
    /// the value is zero or unavailable. Sourced from `queue/minimum_io_size` in the
    /// device's sysfs directory.
    #[debug("{}", optimal_io_size.map_or(0, PowerOfTwo::get))]
    pub minimum_io_size: Option<PowerOfTwo>,
    /// The optimal I/O size preferred by the device in bytes, if reported. Using
    /// multiples of this size for I/O requests can improve throughput on devices with
    /// a preferred stripe or segment size. `None` when the value is zero or unavailable.
    /// Sourced from `queue/optimal_io_size` in the device's sysfs directory.
    #[debug("{}", optimal_io_size.map_or(0, PowerOfTwo::get))]
    pub optimal_io_size: Option<PowerOfTwo>,
}

impl From<&Device> for crate::memory::io::IoRequirements {
    fn from(device: &Device) -> Self {
        Self {
            alignment: Some(device.logical_block_size),
            minimum_write_size: Some(device.logical_block_size),
        }
    }
}

impl Device {
    /// Returns a device identified by the major and minor numbers.
    ///
    /// Since we don't expect devices to change during the program's lifetime, device
    /// data is cached globally.
    ///
    /// # Errors
    ///
    /// This method may fail to determine the required information.
    pub async fn get(dev_major: u32, dev_minor: u32, dev_dir: Option<PathBuf>) -> Result<Self> {
        let mut devices = DEVICES.lock().await;
        let entry = devices.entry((dev_major, dev_minor));
        if let Entry::Occupied(entry) = &entry {
            return Ok(*entry.get());
        }

        let dev_dir = if let Some(dir) = dev_dir {
            Some(dir)
        } else {
            let sys_dev_block_path = format!("/sys/dev/block/{dev_major}:{dev_minor}");
            // TODO: once there is an async / io_uring operation for this, use it
            PathBuf::from(sys_dev_block_path).canonicalize().ok()
        };

        let result = if let Some(dev_dir) = &dev_dir {
            let queue_dir = dev_dir.join("queue");
            if queue_dir.exists() {
                let (
                    alignment_offset,
                    physical_block_size,
                    logical_block_size,
                    minimum_io_size,
                    optimal_io_size,
                ) = try_join!(
                    read_maybe_power_of_two(dev_dir.join("alignment_offset")),
                    read_power_of_two(queue_dir.join("physical_block_size")),
                    read_power_of_two(queue_dir.join("logical_block_size")),
                    read_maybe_power_of_two(queue_dir.join("minimum_io_size")),
                    read_maybe_power_of_two(queue_dir.join("optimal_io_size")),
                )?;

                let result = Self {
                    alignment_offset,
                    physical_block_size,
                    logical_block_size,
                    minimum_io_size,
                    optimal_io_size,
                };
                tracing::debug!(
                    device = format!("{dev_major}:{dev_minor}"),
                    ?result,
                    "Collected information about a new device"
                );
                result
            } else {
                Self::fallback(dev_major, dev_minor)
            }
        } else {
            Self::fallback(dev_major, dev_minor)
        };

        entry.insert_entry(result);
        Ok(result)
    }

    fn fallback(dev_major: u32, dev_minor: u32) -> Self {
        tracing::info!(
            device = format!("{dev_major}:{dev_minor}"),
            "Unable to collect data about device (sysfs entry not available); \
            falling back to default options"
        );
        Self {
            alignment_offset: None,
            // SAFETY: 4096 is a power of 2
            physical_block_size: unsafe { PowerOfTwo::new_unchecked(4096) },
            // SAFETY: 512 is a power of 2
            logical_block_size: unsafe { PowerOfTwo::new_unchecked(512) },
            minimum_io_size: None,
            optimal_io_size: None,
        }
    }

    /// Inserts `device` into the global cache for the given `(dev_major, dev_minor)` key.
    ///
    /// The next [`Device::get`] call with the same key returns `device` immediately, bypassing
    /// the filesystem lookup. Use this in tests to inject a known device so that
    /// [`DioFile::open`] / [`DioFile::create`] do not need a real `/sys/dev/block/` entry.
    ///
    /// [`DioFile::open`]: super::DioFile::open
    /// [`DioFile::create`]: super::DioFile::create
    #[cfg(feature = "testing")]
    pub async fn add(dev_major: u32, dev_minor: u32, device: Self) {
        DEVICES.lock().await.insert((dev_major, dev_minor), device);
    }
}

async fn read_power_of_two(path: impl AsRef<Path>) -> Result<PowerOfTwo> {
    let n = read_maybe_power_of_two(&path).await?;
    n.ok_or_else(|| {
        Error::Unaligned.into_report().attach(format!(
            "number in {} is not a power of two",
            path.as_ref().to_string_lossy()
        ))
    })
}

async fn read_maybe_power_of_two(path: impl AsRef<Path>) -> Result<Option<PowerOfTwo>> {
    read_usize_inner(&path)
        .await
        .map(PowerOfTwo::new)
        .map_err(|err| {
            err.attach(format!(
                "failed to parse unsigned integer in file {}",
                path.as_ref().to_string_lossy()
            ))
        })
}

async fn read_usize_inner(path: impl AsRef<Path>) -> Result<usize> {
    let file = File::open(path).await?;
    let buffer = file
        .read(0, using_io_buffer_read(file.alloc_io_buffer(32)))
        .await?;
    let str = std::str::from_utf8(buffer.as_ref())
        .map_err(Error::other)?
        .trim_end();
    let size = str.parse().map_err(Error::other)?;
    let _ = file.close().await;
    Ok(size)
}

static DEVICES: LazyLock<Mutex<HashMap<(u32, u32), Device>>> = LazyLock::new(Mutex::default);

#[cfg(test)]
mod tests {
    use rivio_uring::{Cqe, probe::UringOperation};

    use super::*;
    use crate::{
        memory::io::IoRequirements,
        utils::{
            PowerOfTwo,
            tests::{copy_into_sqe_addr, make_executor},
        },
    };

    fn make_test_device() -> Device {
        Device {
            alignment_offset: None,
            // SAFETY: 4096 is a power of two
            physical_block_size: unsafe { PowerOfTwo::new_unchecked(4096) },
            // SAFETY: 512 is a power of two
            logical_block_size: unsafe { PowerOfTwo::new_unchecked(512) },
            minimum_io_size: None,
            optimal_io_size: None,
        }
    }

    #[test_log::test]
    fn test_io_requirements_alignment_matches_logical_block_size() {
        let device = make_test_device();
        let req = IoRequirements::from(&device);
        assert_eq!(
            req.alignment.map(PowerOfTwo::get),
            Some(512),
            "alignment should match the device's logical_block_size"
        );
        assert_eq!(
            req.minimum_write_size.map(PowerOfTwo::get),
            Some(512),
            "minimum_write_size should match the device's logical_block_size"
        );
    }

    #[test_log::test]
    fn test_get_fallback_when_queue_dir_missing() {
        let tmp = tempfile::tempdir().expect("should create temp dir");
        let executor = make_executor();
        let device = executor
            .block_on(async {
                // Passing a dev_dir with no "queue" subdirectory triggers the fallback path
                Device::get(u32::MAX - 1, u32::MAX - 1, Some(tmp.path().to_path_buf())).await
            })
            .expect("block_on should succeed")
            .expect("Device::get fallback should succeed");

        assert_eq!(
            device.physical_block_size.get(),
            4096,
            "fallback device should have physical_block_size=4096"
        );
        assert_eq!(
            device.logical_block_size.get(),
            512,
            "fallback device should have logical_block_size=512"
        );
        assert!(
            device.alignment_offset.is_none(),
            "fallback device should have no alignment_offset"
        );
        assert!(
            device.minimum_io_size.is_none(),
            "fallback device should have no minimum_io_size"
        );
        assert!(
            device.optimal_io_size.is_none(),
            "fallback device should have no optimal_io_size"
        );
    }

    #[test_log::test]
    fn test_get_cache_hit_returns_same_device() {
        let tmp = tempfile::tempdir().expect("should create temp dir");
        let executor = make_executor();
        let (d1, d2) = executor
            .block_on(async {
                let d1 = Device::get(u32::MAX - 2, u32::MAX - 2, Some(tmp.path().to_path_buf()))
                    .await
                    .expect("first Device::get should succeed");
                let d2 = Device::get(u32::MAX - 2, u32::MAX - 2, Some(tmp.path().to_path_buf()))
                    .await
                    .expect("second Device::get should succeed");
                (d1, d2)
            })
            .expect("block_on should succeed");

        assert_eq!(
            d1, d2,
            "cached device should equal the originally computed device"
        );
    }

    #[test_log::test]
    fn test_get_with_no_dev_dir_falls_back_to_defaults_for_unknown_device() {
        let executor = make_executor();
        let device = executor
            .block_on(async { Device::get(u32::MAX - 99, u32::MAX - 99, None).await })
            .expect("block_on should succeed")
            .expect("Device::get should fall back to defaults");
        assert_eq!(
            device.physical_block_size.get(),
            4096,
            "expected default physical_block_size"
        );
        assert_eq!(
            device.logical_block_size.get(),
            512,
            "expected default logical_block_size"
        );
        assert_eq!(
            device.alignment_offset, None,
            "expected default alignment_offset"
        );
        assert_eq!(
            device.minimum_io_size, None,
            "expected default minimum_io_size"
        );
        assert_eq!(
            device.optimal_io_size, None,
            "expected default optimal_io_size"
        );
    }

    #[test_log::test]
    fn test_get_reads_device_from_queue_dir() {
        let tmp = tempfile::tempdir().expect("should create temp dir");
        std::fs::create_dir(tmp.path().join("queue")).expect("should create queue dir");

        let executor = make_executor();

        for _ in 0..5 {
            executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        }

        // 5 Read ops in the same order, each writing the file's content into the read buffer.
        // alignment_offset=0 (→ None), physical_block_size=4096, logical_block_size=512,
        // minimum_io_size=0 (→ None), optimal_io_size=0 (→ None).
        for data in [b"0\n" as &[u8], b"4096\n", b"512\n", b"0\n", b"0\n"] {
            executor.expect_sqe(move |sqe| {
                if sqe.opcode != UringOperation::Read {
                    return None;
                }
                Some(copy_into_sqe_addr(sqe, data))
            });
        }

        for _ in 0..5 {
            executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        }

        let device = executor
            .block_on(async {
                Device::get(u32::MAX - 3, u32::MAX - 3, Some(tmp.path().to_path_buf())).await
            })
            .expect("block_on should succeed")
            .expect("Device::get with queue dir should succeed");

        assert_eq!(
            device.physical_block_size.get(),
            4096,
            "physical_block_size should be 4096"
        );
        assert_eq!(
            device.logical_block_size.get(),
            512,
            "logical_block_size should be 512"
        );
        assert!(
            device.alignment_offset.is_none(),
            "alignment_offset 0 should map to None"
        );
        assert!(
            device.minimum_io_size.is_none(),
            "minimum_io_size 0 should map to None"
        );
        assert!(
            device.optimal_io_size.is_none(),
            "optimal_io_size 0 should map to None"
        );
    }
}
