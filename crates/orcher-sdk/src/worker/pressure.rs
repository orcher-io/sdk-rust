//! How loaded the worker's async runtime is, reported to sdk-core.
//!
//! sdk-core stops claiming new work while the worker is under pressure
//! ([`WorkerConfig::pressure_limits`](crate::worker::WorkerConfig::pressure_limits)).
//! It samples the process's CPU and memory itself; the runtime's own signal
//! comes from here. Every second the reporter sleeps and measures how much
//! later than asked it woke up (the loop delay: how long a task that is ready
//! waits to run), and reads how many tasks wait in the runtime's global queue
//! (the queue depth), then hands both to the host.

use std::time::Duration;

use orcher_sdk_core::{Host, LanguagePressure};

/// How often the runtime is measured and reported. sdk-core counts a report
/// for ten seconds.
pub(crate) const REPORT_EVERY: Duration = Duration::from_secs(1);

/// The tasks waiting in the current runtime's global queue.
pub(crate) fn queue_depth() -> u32 {
    let depth = tokio::runtime::Handle::current()
        .metrics()
        .global_queue_depth();
    u32::try_from(depth).unwrap_or(u32::MAX)
}

/// Measures the runtime and reports it to `host` every `every`, until the
/// task is aborted.
pub(crate) async fn report_pressure(host: Host, every: Duration) {
    loop {
        let asked = tokio::time::Instant::now();
        tokio::time::sleep(every).await;
        let delay = asked.elapsed().saturating_sub(every);
        host.report_pressure(LanguagePressure::new(delay, queue_depth()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_queue_depth_counts_the_tasks_waiting_in_the_global_queue() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        // Hold the runtime's only worker, so tasks spawned from outside it
        // wait in its global queue.
        let (held, is_held) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        runtime.spawn(async move {
            held.send(()).unwrap();
            released.recv().unwrap();
        });
        is_held.recv().unwrap();
        for _ in 0..5 {
            runtime.spawn(async {});
        }
        let depth = {
            let _entered = runtime.enter();
            queue_depth()
        };
        release.send(()).unwrap();
        assert_eq!(depth, 5);
    }
}
