use rivio_uring::{Result, probe::Probe};

#[test_log::test]
fn test_new_and_drop() -> Result<()> {
    let probe = Probe::new()?;
    drop(probe);
    Ok(())
}
