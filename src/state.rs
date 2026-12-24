use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::ws::Utf8Bytes;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use rand::Rng;
use tokio::sync::{broadcast, oneshot, watch, Notify, Semaphore};
use uuid::Uuid;

use crate::evaluator::{builtin_challenges, Challenge};
use crate::metrics::Metrics;
use crate::protocol::{
    LobbySnapshot, PlayerView, ProgressEntry, RoomStatus, RoomSummary, RoomView, ServerMessage,
};

pub const MAX_CONCURRENT_EVALS: usize = 8;
pub const MAX_SPECTATORS: usize = 16;
pub const PROGRESS_TICK_INTERVAL: Duration = Duration::from_millis(50); // 20 Hz max
pub const LOBBY_COALESCE_INTERVAL: Duration = Duration::from_millis(250); // 4 Hz max

#[derive(Clone)]
pub struct AppState {
    pub rooms: Arc<DashMap<String, Arc<Room>>>,
    pub challenges: Arc<Vec<Challenge>>,
    pub metrics: Arc<Metrics>,
    pub eval_semaphore: Arc<Semaphore>,
    pub shutdown_tx: watch::Sender<bool>,
    pub lobby_tx: broadcast::Sender<Utf8Bytes>,
    pub lobby_notify: Arc<Notify>,
}

impl AppState {
    pub fn new() -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        let (lobby_tx, _) = broadcast::channel(64);
        Self {
            rooms: Arc::new(DashMap::new()),
            challenges: Arc::new(builtin_challenges()),
            metrics: Arc::new(Metrics::new()),
            eval_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_EVALS)),
            shutdown_tx,
            lobby_tx,
            lobby_notify: Arc::new(Notify::new()),
        }
    }

    pub fn get_room(&self, code: &str) -> Option<Arc<Room>> {
        self.rooms.get(code).map(|r| Arc::clone(r.value()))
    }

    pub fn notify_lobby(&self) {
        if self.lobby_tx.receiver_count() > 0 {
            self.lobby_notify.notify_one();
        }
    }

    pub fn list_summaries(&self) -> Vec<RoomSummary> {
        let mut list: Vec<RoomSummary> = self
            .rooms
            .iter()
            .map(|entry| entry.value().lock().to_summary())
            .collect();
        list.sort_by(|a, b| a.code.cmp(&b.code));
        list
    }

    pub fn lobby_snapshot_json(&self) -> String {
        let snap = LobbySnapshot {
            rooms: self.list_summaries(),
            metrics: self.metrics.snapshot(self.rooms.len()),
        };
        serde_json::to_string(&snap).unwrap_or_else(|_| "{}".to_string())
    }

    pub fn insert_unique_room(
        &self,
        challenge: Challenge,
        max_players: usize,
        round_duration_secs: u64,
    ) -> (String, Arc<Room>) {
        let (code, room) = loop {
            let code = generate_room_code();
            if let Entry::Vacant(slot) = self.rooms.entry(code.clone()) {
                let room = Arc::new(Room::new(
                    code.clone(),
                    challenge,
                    max_players,
                    round_duration_secs,
                    Arc::clone(&self.metrics),
                ));
                slot.insert(Arc::clone(&room));
                break (code, room);
            }
        };

        spawn_room_coalescer(Arc::clone(&room), self.shutdown_tx.subscribe());
        self.notify_lobby();
        (code, room)
    }
}

pub fn spawn_lobby_coalescer(state: AppState) {
    let mut shutdown_rx = state.shutdown_tx.subscribe();
    let mut last_flush = Instant::now()
        .checked_sub(LOBBY_COALESCE_INTERVAL)
        .unwrap_or_else(Instant::now);

    tokio::spawn(async move {
        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            tokio::select! {
                _ = state.lobby_notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(3)) => {
                    if state.lobby_tx.receiver_count() == 0 {
                        continue;
                    }
                }
                _ = shutdown_rx.changed() => break,
            }

            if state.lobby_tx.receiver_count() == 0 {
                continue;
            }

            let elapsed = last_flush.elapsed();
            if elapsed < LOBBY_COALESCE_INTERVAL {
                tokio::select! {
                    _ = tokio::time::sleep(LOBBY_COALESCE_INTERVAL - elapsed) => {}
                    _ = shutdown_rx.changed() => break,
                }
            }

            if state.lobby_tx.receiver_count() > 0 {
                last_flush = Instant::now();
                let payload = Utf8Bytes::from(state.lobby_snapshot_json());
                let _ = state.lobby_tx.send(payload);
            }
        }
    });
}

pub fn spawn_room_coalescer(room: Arc<Room>, mut shutdown_rx: watch::Receiver<bool>) {
    let mut close_rx = room.close_tx.subscribe();
    let mut last_flush = Instant::now()
        .checked_sub(PROGRESS_TICK_INTERVAL)
        .unwrap_or_else(Instant::now);

    tokio::spawn(async move {
        loop {
            if *close_rx.borrow() || *shutdown_rx.borrow() {
                break;
            }

            tokio::select! {
                _ = room.tick_notify.notified() => {}
                _ = close_rx.changed() => break,
                _ = shutdown_rx.changed() => break,
            }

            let elapsed = last_flush.elapsed();
            if elapsed < PROGRESS_TICK_INTERVAL {
                tokio::select! {
                    _ = tokio::time::sleep(PROGRESS_TICK_INTERVAL - elapsed) => {}
                    _ = close_rx.changed() => break,
                    _ = shutdown_rx.changed() => break,
                }
            }

            let batch = {
                let mut data = room.lock();
                data.take_dirty_progress()
            };

            if !batch.is_empty() {
                let count = batch.len() as u64;
                last_flush = Instant::now();
                room.metrics
                    .progress_batches_sent
                    .fetch_add(1, Ordering::Relaxed);
                if count > 1 {
                    room.metrics
                        .progress_frames_coalesced
                        .fetch_add(count - 1, Ordering::Relaxed);
                }
                room.broadcast(&ServerMessage::ProgressBatch { items: batch });
            }
        }
    });
}

pub struct Player {
    pub id: Uuid,
    pub slot: u16,
    pub reconnect_token: Uuid,
    pub name: String,
    pub is_spectator: bool,
    pub ready: bool,
    pub connected: bool,
    pub evaluating: bool,
    pub connection_epoch: u64,
    pub kick_tx: Option<oneshot::Sender<()>>,
    pub progress_seq: u32,
    pub progress_dirty: bool,
    pub chars: usize,
    pub lines: usize,
    pub cpm: u32,
    pub typing: bool,
    pub draft: Option<String>,
    pub passed: usize,
    pub total: usize,
    pub submitted: bool,
    pub finished_at_ms: Option<u64>,
    pub elapsed_ms: Option<u64>,
}

impl Player {
    pub fn to_view(&self, host_id: Option<Uuid>) -> PlayerView {
        PlayerView {
            id: self.id,
            slot: self.slot,
            name: self.name.clone(),
            is_host: host_id == Some(self.id),
            is_spectator: self.is_spectator,
            ready: self.ready,
            connected: self.connected,
            evaluating: self.evaluating,
            chars: self.chars,
            lines: self.lines,
            cpm: self.cpm,
            typing: self.typing,
            passed: self.passed,
            total: self.total,
            submitted: self.submitted,
            finished_at_ms: self.finished_at_ms,
            elapsed_ms: self.elapsed_ms,
        }
    }
}

pub struct RoomData {
    pub code: String,
    pub version: u64,
    pub next_slot: u16,
    pub status: RoomStatus,
    pub host_id: Option<Uuid>,
    pub max_players: usize,
    pub round_duration_secs: u64,
    pub round_id: u64,
    pub challenge: Challenge,
    pub players: HashMap<Uuid, Player>,
    pub starts_at_ms: Option<u64>,
    pub started_at_ms: Option<u64>,
    pub ends_at_ms: Option<u64>,
    pub winner_name: Option<String>,
    pub winning_code: Option<String>,
}

pub struct Room {
    pub data: Mutex<RoomData>,
    tx: broadcast::Sender<Utf8Bytes>,
    pub tick_notify: Notify,
    pub close_tx: watch::Sender<bool>,
    pub metrics: Arc<Metrics>,
}

impl Room {
    pub fn new(
        code: String,
        challenge: Challenge,
        max_players: usize,
        round_duration_secs: u64,
        metrics: Arc<Metrics>,
    ) -> Self {
        let (tx, _) = broadcast::channel(256);
        let (close_tx, _) = watch::channel(false);
        Self {
            data: Mutex::new(RoomData {
                code,
                version: 1,
                next_slot: 0,
                status: RoomStatus::Waiting,
                host_id: None,
                max_players,
                round_duration_secs,
                round_id: 0,
                challenge,
                players: HashMap::new(),
                starts_at_ms: None,
                started_at_ms: None,
                ends_at_ms: None,
                winner_name: None,
                winning_code: None,
            }),
            tx,
            tick_notify: Notify::new(),
            close_tx,
            metrics,
        }
    }

    pub fn lock(&self) -> MutexGuard<'_, RoomData> {
        self.data.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Utf8Bytes> {
        self.tx.subscribe()
    }

    pub fn close(&self) {
        let _ = self.close_tx.send(true);
    }

    pub fn broadcast(&self, msg: &ServerMessage) {
        if let Some(payload) = encode_message(msg) {
            self.broadcast_raw(payload);
        }
    }

    pub fn broadcast_delta(&self, payload: Utf8Bytes) {
        self.metrics
            .delta_events_sent
            .fetch_add(1, Ordering::Relaxed);
        self.broadcast_raw(payload);
    }

    pub fn broadcast_raw(&self, payload: Utf8Bytes) {
        self.metrics
            .broadcast_messages
            .fetch_add(1, Ordering::Relaxed);
        let _ = self.tx.send(payload);
    }

    pub fn snapshot_payload(&self) -> Option<Utf8Bytes> {
        let view = self.lock().to_view();
        encode_message(&ServerMessage::RoomSnapshot { room: view })
    }
}

impl RoomData {
    pub fn bump_version(&mut self) -> u64 {
        self.version += 1;
        self.version
    }

    pub fn alloc_slot(&mut self) -> u16 {
        let mut s = self.next_slot;
        while self.players.values().any(|p| p.slot == s) {
            s = s.wrapping_add(1);
        }
        self.next_slot = s.wrapping_add(1);
        s
    }

    pub fn racer_count(&self) -> usize {
        self.players.values().filter(|p| !p.is_spectator).count()
    }

    pub fn spectator_count(&self) -> usize {
        self.players.values().filter(|p| p.is_spectator).count()
    }

    pub fn all_racers_ready(&self) -> bool {
        let racers: Vec<&Player> = self
            .players
            .values()
            .filter(|p| !p.is_spectator && p.connected)
            .collect();
        racers.len() >= 2 && racers.iter().all(|p| p.ready)
    }

    pub fn take_dirty_progress(&mut self) -> Vec<ProgressEntry> {
        let mut out = Vec::new();
        for p in self.players.values_mut() {
            if p.progress_dirty {
                p.progress_dirty = false;
                out.push(ProgressEntry(p.slot, p.chars, p.lines, p.cpm, p.typing));
            }
        }
        out
    }

    pub fn to_summary(&self) -> RoomSummary {
        RoomSummary {
            code: self.code.clone(),
            status: self.status,
            player_count: self.racer_count(),
            spectator_count: self.spectator_count(),
            max_players: self.max_players,
            challenge_title: self.challenge.title.clone(),
            round_duration_secs: self.round_duration_secs,
        }
    }

    pub fn to_view(&self) -> RoomView {
        let mut players: Vec<PlayerView> = self
            .players
            .values()
            .map(|p| p.to_view(self.host_id))
            .collect();

        players.sort_by(|a, b| {
            a.is_spectator
                .cmp(&b.is_spectator)
                .then_with(|| b.passed.cmp(&a.passed))
                .then_with(|| {
                    a.elapsed_ms
                        .unwrap_or(u64::MAX)
                        .cmp(&b.elapsed_ms.unwrap_or(u64::MAX))
                })
                .then_with(|| b.cpm.cmp(&a.cpm))
                .then_with(|| b.is_host.cmp(&a.is_host))
                .then_with(|| a.name.cmp(&b.name))
        });

        let challenge = match self.status {
            RoomStatus::InProgress | RoomStatus::Finished => Some(self.challenge.to_view()),
            RoomStatus::Waiting | RoomStatus::Countdown => None,
        };

        RoomView {
            code: self.code.clone(),
            version: self.version,
            status: self.status,
            challenge_title: self.challenge.title.clone(),
            challenge,
            players,
            starts_at_ms: self.starts_at_ms,
            started_at_ms: self.started_at_ms,
            ends_at_ms: self.ends_at_ms,
            round_duration_secs: self.round_duration_secs,
            winner_name: self.winner_name.clone(),
            winning_code: self.winning_code.clone(),
        }
    }

    pub fn pick_leader(&self) -> Option<(Uuid, String)> {
        self.players
            .values()
            .filter(|p| !p.is_spectator && p.passed > 0)
            .min_by(|a, b| {
                b.passed.cmp(&a.passed).then_with(|| {
                    a.finished_at_ms
                        .unwrap_or(u64::MAX)
                        .cmp(&b.finished_at_ms.unwrap_or(u64::MAX))
                })
            })
            .map(|p| (p.id, p.name.clone()))
    }

    pub fn promote_next_host(&mut self) -> Option<Uuid> {
        self.host_id = self
            .players
            .values()
            .find(|p| p.connected && !p.is_spectator)
            .or_else(|| self.players.values().find(|p| p.connected))
            .or_else(|| self.players.values().next())
            .map(|p| p.id);
        self.host_id
    }
}

pub fn encode_message(msg: &ServerMessage) -> Option<Utf8Bytes> {
    serde_json::to_string(msg).ok().map(Utf8Bytes::from)
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn generate_room_code() -> String {
    const CHARSET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    let mut rng = rand::thread_rng();
    (0..6)
        .map(|_| CHARSET[rng.gen_range(0..CHARSET.len())] as char)
        .collect()
}
