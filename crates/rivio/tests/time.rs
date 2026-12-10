use std::{
    cell::RefCell,
    pin::pin,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use rivio::join;

use rivio::{
    Result,
    time::{Interval, Timer, interval},
};

#[rivio::test(test = test_log::test)]
async fn test_timer() -> Result<()> {
    let now = Instant::now();
    let timeout = Duration::from_millis(10);
    Timer::new(timeout).await?;
    assert!(
        now.elapsed() > timeout,
        "elapsed time should exceed the timer duration"
    );
    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_many_timer() -> Result<()> {
    async fn add_after(results: &RefCell<Vec<u8>>, value: u8, duration: Duration) {
        Timer::new(duration).await.expect("failed to await timer");
        results.borrow_mut().push(value);
    }

    let results = RefCell::new(vec![]);
    join! {
        add_after(&results, 1, Duration::from_millis(100)),
        add_after(&results, 2, Duration::from_millis(10)),
        add_after(&results, 3, Duration::from_millis(200)),
        add_after(&results, 4, Duration::ZERO),
    };
    assert_eq!(
        *results.borrow(),
        [4, 2, 1, 3],
        "timers should fire in deadline order"
    );
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_interval_tick() -> Result<()> {
    let period = Duration::from_millis(10);
    let mut ticker = pin!(Interval::new(period));

    let now = Instant::now();
    ticker.as_mut().tick().await?;
    let elapsed = now.elapsed();

    assert!(
        elapsed >= period,
        "first tick should fire after at least one period ({period:?}), but only {elapsed:?} elapsed"
    );
    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_interval_multiple_ticks() -> Result<()> {
    let period = Duration::from_millis(10);
    let mut ticker = pin!(interval(period));

    let now = Instant::now();
    for _ in 0..3 {
        ticker.as_mut().tick().await?;
    }
    let elapsed = now.elapsed();

    // 3 ticks at 10ms each should take at least 30ms
    let expected_min = period * 3;
    assert!(
        elapsed >= expected_min,
        "3 ticks at {period:?} should take at least {expected_min:?}, but only {elapsed:?} elapsed"
    );

    // Shouldn't take more than double the expected time (generous bound for CI)
    let expected_max = period * 8;
    assert!(
        elapsed < expected_max,
        "3 ticks at {period:?} should not take more than {expected_max:?}, but {elapsed:?} elapsed"
    );

    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_interval_stream_interface() -> Result<()> {
    let period = Duration::from_millis(10);
    let mut ticker = pin!(interval(period));

    // Use the Stream interface directly
    let item = ticker.next().await;
    assert!(item.is_some(), "interval stream should yield Some on tick");
    assert!(item.unwrap().is_ok(), "interval tick result should be Ok");

    Result::Ok(())
}
