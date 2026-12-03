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

//! Process-wide memory pressure state.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProcessMemoryPressure {
    pub generation: usize,
    pub usage_bytes: usize,
    pub limit_bytes: usize,
    pub required_bytes: Option<usize>,
    pub projected_usage_bytes: usize,
}

#[derive(Debug, Default)]
struct PressureState {
    active: bool,
    pressure: ProcessMemoryPressure,
}

static PRESSURE_STATE: Mutex<PressureState> = Mutex::new(PressureState {
    active: false,
    pressure: ProcessMemoryPressure {
        generation: 0,
        usage_bytes: 0,
        limit_bytes: 0,
        required_bytes: None,
        projected_usage_bytes: 0,
    },
});
static ACTIVE_QUERIES: AtomicUsize = AtomicUsize::new(0);
static QUERY_MEMORY_LIMIT: AtomicUsize = AtomicUsize::new(0);
static PRESSURE_CHANNEL: LazyLock<watch::Sender<ProcessMemoryPressure>> =
    LazyLock::new(|| watch::channel(ProcessMemoryPressure::default()).0);

pub struct ActiveQueryGuard;

impl Drop for ActiveQueryGuard {
    fn drop(&mut self) {
        ACTIVE_QUERIES.fetch_sub(1, Ordering::AcqRel);
    }
}

pub fn track_active_query() -> ActiveQueryGuard {
    ACTIVE_QUERIES.fetch_add(1, Ordering::AcqRel);
    ActiveQueryGuard
}

pub fn active_query_count() -> usize {
    ACTIVE_QUERIES.load(Ordering::Acquire)
}

pub fn set_query_memory_limit(limit_bytes: usize) {
    QUERY_MEMORY_LIMIT.store(limit_bytes.max(1), Ordering::Release);
}

pub fn query_memory_limit() -> Option<usize> {
    match QUERY_MEMORY_LIMIT.load(Ordering::Acquire) {
        0 => None,
        limit => Some(limit),
    }
}

pub fn process_rss_pressure_limit(total_memory: usize, threshold_percent: f32) -> usize {
    (((total_memory as f64) * f64::from(threshold_percent) / 100.0) as usize).max(1)
}

pub fn process_memory_pressure() -> Option<ProcessMemoryPressure> {
    let state = PRESSURE_STATE.lock();
    state.active.then_some(state.pressure)
}

/// Clear pressure only if no newer allocation or sampler notification was
/// published after `observed_generation`.
pub fn clear_process_memory_pressure_if_generation(
    observed_generation: usize,
    usage_bytes: usize,
    limit_bytes: usize,
) -> bool {
    let mut state = PRESSURE_STATE.lock();
    if !state.active || state.pressure.generation != observed_generation {
        return false;
    }

    state.active = false;
    state.pressure.usage_bytes = usage_bytes;
    state.pressure.limit_bytes = limit_bytes;
    state.pressure.required_bytes = None;
    state.pressure.projected_usage_bytes = usage_bytes;
    true
}

pub fn set_process_memory_pressure_with_projection(
    active: bool,
    usage_bytes: usize,
    limit_bytes: usize,
    projected_usage_bytes: usize,
) -> bool {
    let mut state = PRESSURE_STATE.lock();
    let changed = state.active != active;
    state.active = active;
    state.pressure.usage_bytes = usage_bytes;
    state.pressure.limit_bytes = limit_bytes;
    state.pressure.required_bytes = None;
    state.pressure.projected_usage_bytes = projected_usage_bytes;
    if active && changed {
        state.pressure.generation = state.pressure.generation.saturating_add(1);
        PRESSURE_CHANNEL.send_replace(state.pressure);
    }
    changed
}

pub fn subscribe_to_process_memory_pressure() -> watch::Receiver<ProcessMemoryPressure> {
    PRESSURE_CHANNEL.subscribe()
}

pub async fn wait_for_process_memory_pressure(
    mut receiver: watch::Receiver<ProcessMemoryPressure>,
) -> ProcessMemoryPressure {
    if receiver.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
    *receiver.borrow_and_update()
}

#[cfg(target_os = "linux")]
pub fn current_process_memory_bytes() -> Option<usize> {
    use sysinfo::{MemoryRefreshKind, RefreshKind, System};

    let mut system = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::everything()),
    );
    system.refresh_memory();
    if let Some(cgroup) = system.cgroup_limits() {
        // The kernel enforces memory.current, not anonymous RSS, for a cgroup
        // OOM limit. Include page cache and other charged memory so rejection
        // happens before the cgroup kill.
        let cgroup_usage =
            usize::try_from(cgroup.total_memory.saturating_sub(cgroup.free_memory)).ok()?;
        return Some(
            jemalloc_allocated_bytes()
                .map_or(cgroup_usage, |allocated| cgroup_usage.max(allocated)),
        );
    }

    let pages = procfs::process::Process::myself().ok()?.stat().ok()?.rss;
    let rss = usize::try_from(pages.checked_mul(procfs::page_size())?).ok()?;
    Some(jemalloc_allocated_bytes().map_or(rss, |allocated| rss.max(allocated)))
}

#[cfg(not(target_os = "linux"))]
pub fn current_process_memory_bytes() -> Option<usize> {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};

    let pid = sysinfo::get_current_pid().ok()?;
    let mut system = System::new();
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_memory(),
    );
    let rss = usize::try_from(system.process(pid)?.memory()).ok()?;
    Some(jemalloc_allocated_bytes().map_or(rss, |allocated| rss.max(allocated)))
}

#[cfg(all(not(target_env = "msvc"), not(feature = "hotpath")))]
fn jemalloc_allocated_bytes() -> Option<usize> {
    tikv_jemalloc_ctl::epoch::advance().ok()?;
    tikv_jemalloc_ctl::stats::allocated::read().ok()
}

#[cfg(any(target_env = "msvc", feature = "hotpath"))]
fn jemalloc_allocated_bytes() -> Option<usize> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limit_uses_configured_percentage_of_total_memory() {
        assert_eq!(process_rss_pressure_limit(1_000, 70.0), 700);
        assert_eq!(process_rss_pressure_limit(1_000, 100.0), 1_000);
        assert_eq!(process_rss_pressure_limit(1, 0.1), 1);
    }
}
