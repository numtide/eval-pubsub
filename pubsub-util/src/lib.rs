pub mod job_set;
pub mod uuid_interceptor;

pub async fn measure_speed<F, T, E>(go: F) -> Result<(f64, f64, T), E>
where
    F: Future<Output = Result<(usize, T), E>>,
{
    let start = std::time::Instant::now();
    let (size, result) = go.await?;
    let end = std::time::Instant::now();
    let time_elapsed = end.duration_since(start);
    let time_elapsed = time_elapsed.as_millis();

    Ok((
        size as f64 / (1024f64 * 1024f64),
        if time_elapsed == 0 {
            f64::INFINITY
        } else {
            (size * 1000 / time_elapsed as usize) as f64 / (1024f64 * 1024f64)
        },
        result,
    ))
}

pub fn init_logger() {
    let _ = env_logger::builder()
        // Include all events in tests
        .filter_level(log::LevelFilter::Info)
        .filter_module("pubsub_", log::LevelFilter::max())
        // Ensure events are captured by `cargo test`
        .is_test(true)
        // Ignore errors initializing the logger if tests race to configure it
        .try_init();
}
