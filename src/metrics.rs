use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use serde::Serialize;

#[derive(Debug)]
pub struct Metrics {
    started_at: Instant,
    pub active_connections: AtomicUsize,
    pub broadcast_messages: AtomicU64,
    pub delta_events_sent: AtomicU64,
    pub progress_batches_sent: AtomicU64,
    pub progress_frames_coalesced: AtomicU64,
    pub run_checks_total: AtomicU64,
    pub submissions_total: AtomicU64,
    pub evals_in_flight: AtomicUsize,
    pub sync_requests: AtomicU64,
    pub rate_limited_events: AtomicU64,
    pub lag_recoveries: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricsSnapshot {
    pub uptime_secs: u64,
    pub active_rooms: usize,
    pub active_connections: usize,
    pub broadcast_messages: u64,
    pub delta_events_sent: u64,
    pub progress_batches_sent: u64,
    pub progress_frames_coalesced: u64,
    pub run_checks_total: u64,
    pub submissions_total: u64,
    pub evals_in_flight: usize,
    pub sync_requests: u64,
    pub rate_limited_events: u64,
    pub lag_recoveries: u64,
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            active_connections: AtomicUsize::new(0),
            broadcast_messages: AtomicU64::new(0),
            delta_events_sent: AtomicU64::new(0),
            progress_batches_sent: AtomicU64::new(0),
            progress_frames_coalesced: AtomicU64::new(0),
            run_checks_total: AtomicU64::new(0),
            submissions_total: AtomicU64::new(0),
            evals_in_flight: AtomicUsize::new(0),
            sync_requests: AtomicU64::new(0),
            rate_limited_events: AtomicU64::new(0),
            lag_recoveries: AtomicU64::new(0),
        }
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    pub fn snapshot(&self, active_rooms: usize) -> MetricsSnapshot {
        MetricsSnapshot {
            uptime_secs: self.uptime_secs(),
            active_rooms,
            active_connections: self.active_connections.load(Ordering::Relaxed),
            broadcast_messages: self.broadcast_messages.load(Ordering::Relaxed),
            delta_events_sent: self.delta_events_sent.load(Ordering::Relaxed),
            progress_batches_sent: self.progress_batches_sent.load(Ordering::Relaxed),
            progress_frames_coalesced: self.progress_frames_coalesced.load(Ordering::Relaxed),
            run_checks_total: self.run_checks_total.load(Ordering::Relaxed),
            submissions_total: self.submissions_total.load(Ordering::Relaxed),
            evals_in_flight: self.evals_in_flight.load(Ordering::Relaxed),
            sync_requests: self.sync_requests.load(Ordering::Relaxed),
            rate_limited_events: self.rate_limited_events.load(Ordering::Relaxed),
            lag_recoveries: self.lag_recoveries.load(Ordering::Relaxed),
        }
    }
}
