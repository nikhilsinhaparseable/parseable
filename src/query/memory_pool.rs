/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

//! DataFusion memory pool guarded by actual process RSS.
//!
//! DataFusion tracks large operator allocations, but process RSS also includes
//! record batches, caches, allocator overhead, and other server work. A fixed
//! DataFusion pool therefore cannot by itself keep the process below its OS or
//! cgroup limit. This wrapper rejects a fallible reservation when its projected
//! process RSS would cross the configured limit, allowing DataFusion to spill
//! or return `ResourcesExhausted` instead of letting the OS kill the server.

use std::fmt::{Debug, Display, Formatter};
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, human_readable_size,
};
use parking_lot::Mutex;

const RSS_SAMPLE_INTERVAL: Duration = Duration::from_millis(100);

type RssReader = Arc<dyn Fn() -> Option<usize> + Send + Sync>;

#[derive(Debug, Default)]
struct RssSample {
    rss: Option<usize>,
    pool_reserved: usize,
    sampled_at: Option<Instant>,
}

/// Wraps another memory pool and adds a process-RSS hard limit.
pub struct RssAwareMemoryPool<I> {
    inner: I,
    rss_limit: usize,
    sample_interval: Duration,
    sample: Mutex<RssSample>,
    rss_reader: RssReader,
}

impl<I> RssAwareMemoryPool<I> {
    pub fn new(inner: I, rss_limit: usize) -> Self {
        Self::with_rss_reader(
            inner,
            rss_limit,
            RSS_SAMPLE_INTERVAL,
            Arc::new(current_process_rss_bytes),
        )
    }

    fn with_rss_reader(
        inner: I,
        rss_limit: usize,
        sample_interval: Duration,
        rss_reader: RssReader,
    ) -> Self {
        Self {
            inner,
            rss_limit,
            sample_interval,
            sample: Mutex::new(RssSample::default()),
            rss_reader,
        }
    }
}

impl<I: Debug> Debug for RssAwareMemoryPool<I> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RssAwareMemoryPool")
            .field("inner", &self.inner)
            .field("rss_limit", &self.rss_limit)
            .field("sample_interval", &self.sample_interval)
            .field("sample", &self.sample)
            .finish_non_exhaustive()
    }
}

impl<I: Display> Display for RssAwareMemoryPool<I> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "rss_aware(inner_pool: {}, rss_limit: {})",
            self.inner,
            human_readable_size(self.rss_limit)
        )
    }
}

impl<I: MemoryPool> MemoryPool for RssAwareMemoryPool<I> {
    fn name(&self) -> &str {
        "rss_aware"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        // MemoryPool requires this operation to be infallible. DataFusion uses
        // try_grow for allocations that can be rejected or spilled.
        self.inner.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let mut sample = self.sample.lock();
        let now = Instant::now();
        let refresh = sample
            .sampled_at
            .is_none_or(|sampled_at| now.duration_since(sampled_at) >= self.sample_interval);

        if refresh {
            sample.rss = (self.rss_reader)();
            sample.pool_reserved = self.inner.reserved();
            sample.sampled_at = Some(now);
        }

        if let Some(rss) = sample.rss {
            // Account for reservations made after the RSS sample. Their pages
            // may not be resident yet, especially when queries grow in parallel.
            let pending = self.inner.reserved().saturating_sub(sample.pool_reserved);
            let projected_rss = rss.saturating_add(pending).saturating_add(additional);
            if projected_rss > self.rss_limit {
                return Err(DataFusionError::ResourcesExhausted(format!(
                    "Process RSS memory limit exceeded while reserving an additional {} for {}: sampled RSS {}, reservations since sample {}, projected RSS {}, limit {}",
                    human_readable_size(additional),
                    reservation.consumer().name(),
                    human_readable_size(rss),
                    human_readable_size(pending),
                    human_readable_size(projected_rss),
                    human_readable_size(self.rss_limit),
                )));
            }
        }

        // Keep the sample lock through the reservation so concurrent growth is
        // included in `pending` even before RSS catches up.
        self.inner.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

#[cfg(target_os = "linux")]
fn current_process_rss_bytes() -> Option<usize> {
    let pages = procfs::process::Process::myself().ok()?.stat().ok()?.rss;
    let bytes = pages.checked_mul(procfs::page_size())?;
    usize::try_from(bytes).ok()
}

#[cfg(not(target_os = "linux"))]
fn current_process_rss_bytes() -> Option<usize> {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};

    let pid = sysinfo::get_current_pid().ok()?;
    let mut system = System::new();
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_memory(),
    );
    usize::try_from(system.process(pid)?.memory()).ok()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer};

    use super::*;

    fn test_pool(rss: Arc<AtomicUsize>, rss_limit: usize) -> Arc<dyn MemoryPool> {
        Arc::new(RssAwareMemoryPool::with_rss_reader(
            GreedyMemoryPool::new(1_000),
            rss_limit,
            Duration::ZERO,
            Arc::new(move || Some(rss.load(Ordering::Relaxed))),
        ))
    }

    #[test]
    fn rejects_growth_that_would_cross_process_rss_limit() {
        let rss = Arc::new(AtomicUsize::new(700));
        let pool = test_pool(Arc::clone(&rss), 800);
        let reservation = MemoryConsumer::new("test consumer").register(&pool);

        reservation.try_grow(50).unwrap();
        rss.store(780, Ordering::Relaxed);
        let error = reservation.try_grow(30).unwrap_err().to_string();

        assert!(
            error.contains("Process RSS memory limit exceeded"),
            "{error}"
        );
        assert_eq!(reservation.size(), 50);
        assert_eq!(pool.reserved(), 50);
    }

    #[test]
    fn preserves_inner_pool_limit() {
        let rss = Arc::new(AtomicUsize::new(0));
        let pool = test_pool(rss, 10_000);
        let reservation = MemoryConsumer::new("test consumer").register(&pool);

        reservation.try_grow(1_000).unwrap();
        assert!(reservation.try_grow(1).is_err());
        assert_eq!(pool.reserved(), 1_000);
    }

    #[test]
    fn includes_new_reservations_before_rss_sample_catches_up() {
        let rss = Arc::new(AtomicUsize::new(700));
        let pool: Arc<dyn MemoryPool> = Arc::new(RssAwareMemoryPool::with_rss_reader(
            GreedyMemoryPool::new(1_000),
            800,
            Duration::from_secs(60),
            Arc::new(move || Some(rss.load(Ordering::Relaxed))),
        ));
        let first = MemoryConsumer::new("first consumer").register(&pool);
        let second = MemoryConsumer::new("second consumer").register(&pool);

        first.try_grow(50).unwrap();
        let error = second.try_grow(60).unwrap_err().to_string();

        assert!(
            error.contains("Process RSS memory limit exceeded"),
            "{error}"
        );
        assert_eq!(first.size(), 50);
        assert_eq!(second.size(), 0);
        assert_eq!(pool.reserved(), 50);
    }

    #[test]
    fn falls_back_to_inner_pool_when_rss_is_unavailable() {
        let pool: Arc<dyn MemoryPool> = Arc::new(RssAwareMemoryPool::with_rss_reader(
            GreedyMemoryPool::new(100),
            1,
            Duration::ZERO,
            Arc::new(|| None),
        ));
        let reservation = MemoryConsumer::new("test consumer").register(&pool);

        reservation.try_grow(100).unwrap();
        assert_eq!(pool.reserved(), 100);
    }
}
