use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::metrics::MetricsSnapshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomStatus {
    Waiting,
    Countdown,
    InProgress,
    Finished,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChallengeView {
    pub id: String,
    pub title: String,
    pub description: String,
    pub language: String,
    pub starter_code: String,
    pub example: String,
    pub test_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerView {
    pub id: Uuid,
    pub slot: u16,
    pub name: String,
    pub is_host: bool,
    pub is_spectator: bool,
    pub ready: bool,
    pub connected: bool,
    pub evaluating: bool,
    pub chars: usize,
    pub lines: usize,
    pub cpm: u32,
    pub typing: bool,
    pub passed: usize,
    pub total: usize,
    pub submitted: bool,
    pub finished_at_ms: Option<u64>,
    pub elapsed_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomView {
    pub code: String,
    pub version: u64,
    pub status: RoomStatus,
    pub challenge_title: String,
    pub challenge: Option<ChallengeView>,
    pub players: Vec<PlayerView>,
    pub starts_at_ms: Option<u64>,
    pub started_at_ms: Option<u64>,
    pub ends_at_ms: Option<u64>,
    pub round_duration_secs: u64,
    pub winner_name: Option<String>,
    pub winning_code: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomSummary {
    pub code: String,
    pub status: RoomStatus,
    pub player_count: usize,
    pub spectator_count: usize,
    pub max_players: usize,
    pub challenge_title: String,
    pub round_duration_secs: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct LobbySnapshot {
    pub rooms: Vec<RoomSummary>,
    pub metrics: MetricsSnapshot,
}

#[derive(Debug, Deserialize)]
pub struct CreateRoomRequest {
    pub challenge_id: Option<String>,
    pub max_players: Option<usize>,
    pub round_duration_secs: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct CreateRoomResponse {
    pub room_code: String,
    pub challenge_title: String,
    pub round_duration_secs: u64,
}

#[derive(Debug, Deserialize)]
pub struct WsQuery {
    pub room: String,
    pub name: Option<String>,
    pub token: Option<Uuid>,
    pub spectate: Option<bool>,
}

/// Compact telemetry tuple: `[slot, chars, lines, cpm, typing]`.
#[derive(Debug, Clone, Serialize)]
pub struct ProgressEntry(pub u16, pub usize, pub usize, pub u32, pub bool);

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    Ping {
        seq: u64,
        client_ts_ms: f64,
    },
    SetReady {
        ready: bool,
    },
    SetSpectator {
        spectator: bool,
    },
    StartGame,
    CancelCountdown,
    Progress {
        seq: u32,
        chars: usize,
        lines: usize,
        cpm: u32,
        typing: bool,
    },
    SaveDraft {
        code: String,
    },
    RunCode {
        code: String,
        },
    SubmitCode {
        code: String,
    },
    Chat {
        text: String,
    },
    ResetRoom,
    SyncRequest,
    LeaveRoom,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Welcome {
        player_id: Uuid,
        slot: u16,
        reconnect_token: Uuid,
        is_host: bool,
        reconnected: bool,
        server_now_ms: u64,
        draft_code: Option<String>,
        },
    Pong {
        seq: u64,
        client_ts_ms: f64,
        server_ts_ms: u64,
    },
    RoomSnapshot {
        room: RoomView,
    },
    PlayerUpsert {
        version: u64,
        player: PlayerView,
    },
    PlayerState {
        version: u64,
        slot: u16,
        connected: bool,
        ready: bool,
        is_spectator: bool,
        evaluating: bool,
        new_host_id: Option<Uuid>,
    },

    PlayerRemoved {
        version: u64,
        player_id: Uuid,
        new_host_id: Option<Uuid>,
    },
    ProgressBatch {
        items: Vec<ProgressEntry>,
    },
    CountdownStarted {
        version: u64,
        starts_at_ms: u64,
        server_now_ms: u64,
    },
    CountdownCancelled {
        version: u64,
    },
    GameStarted {
        version: u64,
        challenge: ChallengeView,
        started_at_ms: u64,
        ends_at_ms: u64,
    },
    RunResult {
        passed: usize,
        total: usize,
        message: String,
        eval_ms: u64,
    },
    SubmissionResult {
        version: u64,
        player_id: Uuid,
        slot: u16,
        name: String,
        passed: usize,
        total: usize,
        message: String,
        won: bool,
        eval_ms: u64,
        elapsed_ms: Option<u64>,
    },
    GameFinished {
        version: u64,
        winner_id: Option<Uuid>,
        winner_name: Option<String>,
        reason: String,
        winning_code: Option<String>,
        },
    Chat {
        from: String,
        text: String,
        is_spectator: bool,
    },
    Error {
        message: String,
    },
}
