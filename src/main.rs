mod evaluator;
mod metrics;
mod protocol;
mod rate_limit;
mod state;

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::serve::ListenerExt;
use axum::{Json, Router};
use bytes::Bytes;
use futures_util::{SinkExt, Stream, StreamExt};
use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use tower_http::compression::CompressionLayer;
use uuid::Uuid;

use evaluator::evaluate_submission;
use metrics::MetricsSnapshot;
use protocol::{
    ChallengeView, ClientMessage, CreateRoomRequest, CreateRoomResponse, RoomStatus, RoomSummary,
    ServerMessage, WsQuery,
};
use rate_limit::ConnectionLimiters;
use state::{
    encode_message, now_ms, spawn_lobby_coalescer, AppState, Player, Room, MAX_SPECTATORS,
};

const HEARTBEAT_INTERVAL_SECS: u64 = 15;
const HEARTBEAT_TIMEOUT_MS: u64 = 45_000;
const RECONNECT_GRACE_SECS: u64 = 30;
const COUNTDOWN_MS: u64 = 3_000;
const EVAL_TIMEOUT_SECS: u64 = 5;
const MAX_DRAFT_CHARS: usize = 32_768;
const MAX_WINNING_CODE_CHARS: usize = 4_000;

#[tokio::main]
async fn main() {
    let state = AppState::new();
    spawn_lobby_coalescer(state.clone());

    let compressed_routes = Router::new()
        .route("/", get(index))
        .route("/api/health", get(health))
        .route("/api/metrics", get(metrics))
        .route("/api/challenges", get(list_challenges))
        .route("/api/rooms", get(list_rooms).post(create_room))
        .layer(CompressionLayer::new());

    let app = Router::new()
        .merge(compressed_routes)
        .route("/api/lobby/events", get(lobby_events))
        .route("/ws", get(ws_handler))
        .with_state(state.clone());

    let addr = SocketAddr::from(([0, 0, 0, 0], 3000));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .unwrap()
        .tap_io(|stream| {
            if let Err(err) = stream.set_nodelay(true) {
                eprintln!("Failed to set TCP_NODELAY: {err}");
            }
        });

    println!("Code Duel listening on http://localhost:3000");

    let shutdown_tx = state.shutdown_tx.clone();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            println!("Shutdown signal received, closing streams & WebSockets...");
            let _ = shutdown_tx.send(true);
        })
        .await
        .unwrap();
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn health(State(state): State<AppState>) -> Json<serde_json::Value> {
    Json(json!({
        "status": "ok",
        "uptime_secs": state.metrics.uptime_secs()
    }))
}

async fn metrics(State(state): State<AppState>) -> Json<MetricsSnapshot> {
    Json(state.metrics.snapshot(state.rooms.len()))
}

async fn list_challenges(State(state): State<AppState>) -> Json<Vec<ChallengeView>> {
    Json(state.challenges.iter().map(|c| c.to_view()).collect())
}

async fn list_rooms(State(state): State<AppState>) -> Json<Vec<RoomSummary>> {
    Json(state.list_summaries())
}

async fn create_room(
    State(state): State<AppState>,
    Json(req): Json<CreateRoomRequest>,
) -> impl IntoResponse {
    let challenge = req
        .challenge_id
        .as_deref()
        .and_then(|id| state.challenges.iter().find(|c| c.id == id))
        .unwrap_or(&state.challenges[0])
        .clone();

    let max_players = req.max_players.unwrap_or(8).clamp(2, 16);
    let round_duration_secs = req.round_duration_secs.unwrap_or(180).clamp(30, 900);
    let challenge_title = challenge.title.clone();

    let (room_code, _) = state.insert_unique_room(challenge, max_players, round_duration_secs);

    (
        StatusCode::CREATED,
        Json(CreateRoomResponse {
            room_code,
            challenge_title,
            round_duration_secs,
        }),
    )
}

async fn lobby_events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.lobby_tx.subscribe();
    let shutdown_rx = state.shutdown_tx.subscribe();
    let initial = state.lobby_snapshot_json();

    let stream = futures_util::stream::unfold(
        (Some(initial), rx, shutdown_rx, state),
        |(pending, mut rx, mut shutdown_rx, state)| async move {
            if *shutdown_rx.borrow() {
                return None;
            }
            if let Some(data) = pending {
                let ev = Event::default().event("snapshot").data(data);
                return Some((Ok(ev), (None, rx, shutdown_rx, state)));
            }

            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => return None,
                    recv = rx.recv() => match recv {
                        Ok(payload) => {
                            let ev = Event::default().event("snapshot").data(payload.as_str());
                            return Some((Ok(ev), (None, rx, shutdown_rx, state)));
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            let fresh = state.lobby_snapshot_json();
                            let ev = Event::default().event("snapshot").data(fresh);
                            return Some((Ok(ev), (None, rx, shutdown_rx, state)));
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                    }
                }
            }
        },
    );

    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    Query(query): Query<WsQuery>,
    State(state): State<AppState>,
) -> impl IntoResponse {
    let room_code = query.room.trim().to_ascii_uppercase();
    let player_name: String = query
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Player")
        .chars()
        .take(24)
        .collect();
    let want_spectate = query.spectate.unwrap_or(false);

    let Some(room) = state.get_room(&room_code) else {
        return (StatusCode::NOT_FOUND, "Room not found").into_response();
    };

    {
        let data = room.lock();
        let can_reclaim = query
            .token
            .is_some_and(|tok| data.players.values().any(|p| p.reconnect_token == tok));
        if !can_reclaim {
            if want_spectate && data.spectator_count() >= MAX_SPECTATORS {
                return (StatusCode::CONFLICT, "Spectator seats are full").into_response();
            }
            if !want_spectate && data.racer_count() >= data.max_players {
                return (StatusCode::CONFLICT, "Room is full").into_response();
            }
        }
    }

    ws.write_buffer_size(0)
        .max_write_buffer_size(256 * 1024)
        .max_message_size(128 * 1024)
        .max_frame_size(64 * 1024)
        .on_failed_upgrade(|err| eprintln!("WebSocket upgrade failed: {err}"))
        .on_upgrade(move |socket| {
            handle_socket(socket, state, room, player_name, query.token, want_spectate)
        })
        .into_response()
}

struct JoinedSession {
    player_id: Uuid,
    slot: u16,
    player_name: String,
    reconnect_token: Uuid,
    is_host: bool,
    reconnected: bool,
    connection_epoch: u64,
    draft_code: Option<String>,
    rx: tokio::sync::broadcast::Receiver<Utf8Bytes>,
    initial_snapshot: Option<Utf8Bytes>,
    upsert_delta: Option<Utf8Bytes>,
    old_kick: Option<oneshot::Sender<()>>,
}

async fn handle_socket(
    mut socket: WebSocket,
    state: AppState,
    room: Arc<Room>,
    requested_name: String,
    token: Option<Uuid>,
    want_spectate: bool,
) {
    let mut shutdown_rx = state.shutdown_tx.subscribe();
    if *shutdown_rx.borrow() {
        return;
    }

    let (kick_tx, mut kick_rx) = oneshot::channel::<()>();

    let joined = {
        let mut data = room.lock();
        let existing_id = token.and_then(|tok| {
            data.players
                .values()
                .find(|p| p.reconnect_token == tok)
                .map(|p| p.id)
        });

        if let Some(pid) = existing_id {
            let version = data.bump_version();
            let host_id = data.host_id;
            let player = data.players.get_mut(&pid).unwrap();
            player.connected = true;
            player.connection_epoch += 1;
            let old_kick = player.kick_tx.replace(kick_tx);
            let view = player.to_view(host_id);
            let slot = player.slot;
            let name = player.name.clone();
            let reconnect_token = player.reconnect_token;
            let epoch = player.connection_epoch;
            let draft_code = player.draft.clone();
            let is_host = host_id == Some(pid);

            let rx = room.subscribe();
            let initial_snapshot = encode_message(&ServerMessage::RoomSnapshot {
                room: data.to_view(),
            });
            let upsert_delta = encode_message(&ServerMessage::PlayerUpsert {
                version,
                player: view,
            });

            JoinedSession {
                player_id: pid,
                slot,
                player_name: name,
                reconnect_token,
                is_host,
                reconnected: true,
                connection_epoch: epoch,
                draft_code,
                rx,
                initial_snapshot,
                upsert_delta,
                old_kick,
            }
        } else {
            if want_spectate && data.spectator_count() >= MAX_SPECTATORS {
                drop(data);
                if let Some(payload) = encode_message(&ServerMessage::Error {
                    message: "Spectator seats are full.".to_string(),
                }) {
                    let _ = socket.send(Message::Text(payload)).await;
                }
                return;
            }
            if !want_spectate && data.racer_count() >= data.max_players {
                drop(data);
                if let Some(payload) = encode_message(&ServerMessage::Error {
                    message: "Room is full.".to_string(),
                }) {
                    let _ = socket.send(Message::Text(payload)).await;
                }
                return;
            }

            let pid = Uuid::new_v4();
            let slot = data.alloc_slot();
            let reconnect_token = Uuid::new_v4();
            if data.host_id.is_none() {
                data.host_id = Some(pid);
            }
            let version = data.bump_version();
            let host_id = data.host_id;
            let test_count = data.challenge.test_count;

            let player = Player {
                id: pid,
                slot,
                reconnect_token,
                name: requested_name.clone(),
                is_spectator: want_spectate,
                ready: false,
                connected: true,
                evaluating: false,
                connection_epoch: 1,
                kick_tx: Some(kick_tx),
                progress_seq: 0,
                progress_dirty: false,
                chars: 0,
                lines: 1,
                cpm: 0,
                typing: false,
                draft: None,
                passed: 0,
                total: test_count,
                submitted: false,
                finished_at_ms: None,
                elapsed_ms: None,
            };
            let view = player.to_view(host_id);
            data.players.insert(pid, player);

            let rx = room.subscribe();
            let initial_snapshot = encode_message(&ServerMessage::RoomSnapshot {
                room: data.to_view(),
            });
            let upsert_delta = encode_message(&ServerMessage::PlayerUpsert {
                version,
                player: view,
            });

            JoinedSession {
                player_id: pid,
                slot,
                player_name: requested_name,
                reconnect_token,
                is_host: host_id == Some(pid),
                reconnected: false,
                connection_epoch: 1,
                draft_code: None,
                rx,
                initial_snapshot,
                upsert_delta,
                old_kick: None,
            }
        }
    };

    if let Some(old_kick) = joined.old_kick {
        let _ = old_kick.send(());
    }

    state
        .metrics
        .active_connections
        .fetch_add(1, Ordering::Relaxed);
    state.notify_lobby();

    if let Some(delta) = joined.upsert_delta {
        room.broadcast_delta(delta);
    }

    let (mut sender, mut receiver) = socket.split();
    let (direct_tx, mut direct_rx) = mpsc::channel::<Message>(64);

    if let Some(welcome) = encode_message(&ServerMessage::Welcome {
        player_id: joined.player_id,
        slot: joined.slot,
        reconnect_token: joined.reconnect_token,
        is_host: joined.is_host,
        reconnected: joined.reconnected,
        server_now_ms: now_ms(),
        draft_code: joined.draft_code,
    }) {
        let _ = sender.send(Message::Text(welcome)).await;
    }
    if let Some(snap) = joined.initial_snapshot {
        let _ = sender.send(Message::Text(snap)).await;
    }

    let last_seen_ms = Arc::new(AtomicU64::new(now_ms()));
    let voluntary_leave = Arc::new(AtomicBool::new(false));
    let mut rx = joined.rx;

    let mut send_task = tokio::spawn({
        let room = Arc::clone(&room);
        let state = state.clone();
        let last_seen_ms = Arc::clone(&last_seen_ms);
        async move {
            let mut ping_interval =
                tokio::time::interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
            ping_interval.tick().await;

            loop {
                tokio::select! {
                    _ = ping_interval.tick() => {
                        let idle = now_ms().saturating_sub(last_seen_ms.load(Ordering::Relaxed));
                        if idle > HEARTBEAT_TIMEOUT_MS {
                            let _ = sender.send(Message::Close(None)).await;
                            break;
                        }
                        if sender.send(Message::Ping(Bytes::new())).await.is_err() {
                            break;
                        }
                    }
                    _ = shutdown_rx.changed() => {
                        let _ = sender.send(Message::Close(None)).await;
                        break;
                    }
                    _ = &mut kick_rx => {
                        let _ = sender.send(Message::Close(None)).await;
                        break;
                    }
                    Some(msg) = direct_rx.recv() => {
                        if sender.send(msg).await.is_err() {
                            break;
                        }
                    }
                    recv = rx.recv() => {
                        match recv {
                            Ok(payload) => {
                                if sender.send(Message::Text(payload)).await.is_err() {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                state.metrics.lag_recoveries.fetch_add(1, Ordering::Relaxed);
                                if let Some(snap) = room.snapshot_payload() {
                                    if sender.send(Message::Text(snap)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
        }
    });

    let mut recv_task = tokio::spawn({
        let state = state.clone();
        let room = Arc::clone(&room);
        let player_name = joined.player_name.clone();
        let player_id = joined.player_id;
        let last_seen_ms = Arc::clone(&last_seen_ms);
        let voluntary_leave = Arc::clone(&voluntary_leave);
        let mut limiters = ConnectionLimiters::new();

        async move {
            while let Some(Ok(msg)) = receiver.next().await {
                last_seen_ms.store(now_ms(), Ordering::Relaxed);
                match msg {
                    Message::Text(text) => {
                        let should_close = handle_client_message(
                            &state,
                            &room,
                            player_id,
                            &player_name,
                            text.as_str(),
                            &direct_tx,
                            &mut limiters,
                            &voluntary_leave,
                        );
                        if should_close {
                            break;
                        }
                    }
                    Message::Close(_) => break,
                    Message::Pong(_) | Message::Ping(_) | Message::Binary(_) => {}
                }
            }
        }
    });

    tokio::select! {
        _ = &mut send_task => recv_task.abort(),
        _ = &mut recv_task => send_task.abort(),
    }

    state
        .metrics
        .active_connections
        .fetch_sub(1, Ordering::Relaxed);
    state.notify_lobby();

    handle_disconnect(
        &state,
        &room,
        joined.player_id,
        joined.connection_epoch,
        voluntary_leave.load(Ordering::Relaxed),
    );
}

fn send_direct(tx: &mpsc::Sender<Message>, msg: &ServerMessage) {
    if let Some(payload) = encode_message(msg) {
        let _ = tx.try_send(Message::Text(payload));
    }
}

fn send_direct_error(tx: &mpsc::Sender<Message>, message: &str) {
    send_direct(
        tx,
        &ServerMessage::Error {
            message: message.to_string(),
        },
    );
}

#[allow(clippy::too_many_arguments)]
fn handle_client_message(
    state: &AppState,
    room: &Arc<Room>,
    player_id: Uuid,
    player_name: &str,
    raw: &str,
    direct_tx: &mpsc::Sender<Message>,
    limiters: &mut ConnectionLimiters,
    voluntary_leave: &AtomicBool,
) -> bool {
    let Ok(msg) = serde_json::from_str::<ClientMessage>(raw) else {
        send_direct_error(direct_tx, "Malformed message payload.");
        return false;
    };

    match msg {
        ClientMessage::Ping { seq, client_ts_ms } => {
            if !limiters.ping.allow() {
                state
                    .metrics
                    .rate_limited_events
                    .fetch_add(1, Ordering::Relaxed);
                return false;
            }
            send_direct(
                direct_tx,
                &ServerMessage::Pong {
                    seq,
                    client_ts_ms,
                    server_ts_ms: now_ms(),
                },
            );
        }
        ClientMessage::SyncRequest => {
            if !limiters.control.allow() {
                return false;
            }
            state.metrics.sync_requests.fetch_add(1, Ordering::Relaxed);
            if let Some(snap) = room.snapshot_payload() {
                let _ = direct_tx.try_send(Message::Text(snap));
            }
        }
        ClientMessage::LeaveRoom => {
            voluntary_leave.store(true, Ordering::Relaxed);
            return true;
        }
        ClientMessage::SetReady { ready } => {
            if !limiters.control.allow() {
                return false;
            }
            let (delta, auto_start) = {
                let mut data = room.lock();
                if data.status != RoomStatus::Waiting {
                    return false;
                }
                let host_id = data.host_id;
                let Some(player) = data.players.get_mut(&player_id) else {
                    return false;
                };
                if player.is_spectator || player.ready == ready {
                    return false;
                }
                player.ready = ready;
                let slot = player.slot;
                let connected = player.connected;
                let is_spectator = player.is_spectator;
                let evaluating = player.evaluating;
                let version = data.bump_version();
                let delta = encode_message(&ServerMessage::PlayerState {
                    version,
                    slot,
                    connected,
                    ready,
                    is_spectator,
                    evaluating,
                    new_host_id: host_id,
                });
                (delta, data.all_racers_ready())
            };

            if let Some(p) = delta {
                room.broadcast_delta(p);
            }
            if auto_start {
                begin_countdown(state, room);
            }
        }
        ClientMessage::SetSpectator { spectator } => {
            if !limiters.control.allow() {
                return false;
            }
            let res = {
                let mut data = room.lock();
                if data.status == RoomStatus::InProgress || data.status == RoomStatus::Countdown {
                    return false;
                }
                let current_is_spec = data
                    .players
                    .get(&player_id)
                    .map(|p| p.is_spectator)
                    .unwrap_or(false);
                if current_is_spec == spectator {
                    return false;
                }
                if spectator && data.spectator_count() >= MAX_SPECTATORS {
                    Err("Spectator seats are full.")
                } else if !spectator && data.racer_count() >= data.max_players {
                    Err("Room racer seats are full.")
                } else {
                    if let Some(p) = data.players.get_mut(&player_id) {
                        p.is_spectator = spectator;
                        if spectator {
                            p.ready = false;
                        }
                    }
                    let new_host_id = if spectator && data.host_id == Some(player_id) {
                        data.promote_next_host()
                    } else {
                        data.host_id
                    };
                    let version = data.bump_version();
                    let p = data.players.get(&player_id).unwrap();
                    Ok(encode_message(&ServerMessage::PlayerState {
                        version,
                        slot: p.slot,
                        connected: p.connected,
                        ready: p.ready,
                        is_spectator: p.is_spectator,
                        evaluating: p.evaluating,
                        new_host_id,
                    }))
                }
            };

            match res {
                Ok(Some(p)) => {
                    room.broadcast_delta(p);
                    state.notify_lobby();
                }
                Err(msg) => send_direct_error(direct_tx, msg),
                Ok(None) => {}
            }
        }
        ClientMessage::StartGame => {
            if !limiters.control.allow() {
                return false;
            }
            let is_valid = {
                let data = room.lock();
                data.host_id == Some(player_id) && data.status == RoomStatus::Waiting
            };
            if is_valid {
                begin_countdown(state, room);
            }
        }
        ClientMessage::CancelCountdown => {
            if !limiters.control.allow() {
                return false;
            }
            let payload = {
                let mut data = room.lock();
                if data.host_id != Some(player_id) || data.status != RoomStatus::Countdown {
                    return false;
                }
                data.round_id += 1;
                data.status = RoomStatus::Waiting;
                data.starts_at_ms = None;
                let version = data.bump_version();
                encode_message(&ServerMessage::CountdownCancelled { version })
            };
            if let Some(p) = payload {
                room.broadcast_delta(p);
                state.notify_lobby();
            }
        }
        ClientMessage::Progress {
            seq,
            chars,
            lines,
            cpm,
            typing,
        } => {
            if !limiters.progress.allow() {
                state
                    .metrics
                    .rate_limited_events
                    .fetch_add(1, Ordering::Relaxed);
                return false;
            }
            let should_notify = {
                let mut data = room.lock();
                if data.status != RoomStatus::InProgress {
                    false
                } else if let Some(player) = data.players.get_mut(&player_id) {
                    if player.is_spectator {
                        false
                    } else if seq > 0
                        && player.progress_seq > 0
                        && seq.wrapping_sub(player.progress_seq) >= u32::MAX / 2
                    {
                        false
                    } else {
                        player.progress_seq = seq;
                        player.chars = chars.min(100_000);
                        player.lines = lines.clamp(1, 10_000);
                        player.cpm = cpm.min(3_000);
                        player.typing = typing;
                        player.progress_dirty = true;
                        true
                    }
                } else {
                    false
                }
            };
            if should_notify {
                room.tick_notify.notify_one();
            }
        }
        ClientMessage::SaveDraft { code } => {
            if !limiters.draft.allow() {
                return false;
            }
            let trimmed: String = code.chars().take(MAX_DRAFT_CHARS).collect();
            let mut data = room.lock();
            if data.status == RoomStatus::InProgress {
                if let Some(player) = data.players.get_mut(&player_id) {
                    if !player.is_spectator {
                        player.draft = Some(trimmed);
                    }
                }
            }
        }
        ClientMessage::RunCode { code } => {
            if !limiters.run.allow() {
                state
                    .metrics
                    .rate_limited_events
                    .fetch_add(1, Ordering::Relaxed);
                send_direct_error(direct_tx, "Slow down — wait briefly before running again.");
                return false;
            }
            let challenge = {
                let data = room.lock();
                if data.status != RoomStatus::InProgress {
                    return false;
                }
                match data.players.get(&player_id) {
                    Some(p) if !p.is_spectator => data.challenge.clone(),
                    _ => return false,
                }
            };
            let Ok(permit) = state.eval_semaphore.clone().try_acquire_owned() else {
                send_direct_error(direct_tx, "Judge is busy, retry in a moment.");
                return false;
            };

            state
                .metrics
                .run_checks_total
                .fetch_add(1, Ordering::Relaxed);
            state
                .metrics
                .evals_in_flight
                .fetch_add(1, Ordering::Relaxed);

            let eval_state = state.clone();
            let direct_tx = direct_tx.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let res = tokio::time::timeout(
                    Duration::from_secs(EVAL_TIMEOUT_SECS),
                    tokio::task::spawn_blocking(move || evaluate_submission(&challenge, &code)),
                )
                .await;
                eval_state
                    .metrics
                    .evals_in_flight
                    .fetch_sub(1, Ordering::Relaxed);

                match res {
                    Ok(Ok(eval)) => send_direct(
                        &direct_tx,
                        &ServerMessage::RunResult {
                            passed: eval.passed,
                            total: eval.total,
                            message: eval.message,
                            eval_ms: eval.eval_ms,
                        },
                    ),
                    Ok(Err(_)) => send_direct_error(&direct_tx, "Dry-run task failed."),
                    Err(_) => send_direct_error(&direct_tx, "Dry-run timed out."),
                }
            });
        }
        ClientMessage::SubmitCode { code } => {
            if !limiters.submit.allow() {
                state
                    .metrics
                    .rate_limited_events
                    .fetch_add(1, Ordering::Relaxed);
                send_direct_error(direct_tx, "Please wait a moment before submitting again.");
                return false;
            }

            let eval_ctx = {
                let mut data = room.lock();
                if data.status != RoomStatus::InProgress {
                    return false;
                }
                let round_id = data.round_id;
                let challenge = data.challenge.clone();
                let host_id = data.host_id;
                let Some(player) = data.players.get_mut(&player_id) else {
                    return false;
                };
                if player.is_spectator || player.evaluating {
                    return false;
                }
                player.evaluating = true;
                player.draft = Some(code.chars().take(MAX_DRAFT_CHARS).collect());
                let slot = player.slot;
                let connected = player.connected;
                let ready = player.ready;
                let version = data.bump_version();
                let eval_delta = encode_message(&ServerMessage::PlayerState {
                    version,
                    slot,
                    connected,
                    ready,
                    is_spectator: false,
                    evaluating: true,
                    new_host_id: host_id,
                });
                (round_id, challenge, eval_delta)
            };

            let (round_id, challenge, eval_delta) = eval_ctx;
            let Ok(permit) = state.eval_semaphore.clone().try_acquire_owned() else {
                clear_evaluating(room, player_id);
                send_direct_error(direct_tx, "Judge is busy, retry in a moment.");
                return false;
            };

            if let Some(p) = eval_delta {
                room.broadcast_delta(p);
            }

            state
                .metrics
                .submissions_total
                .fetch_add(1, Ordering::Relaxed);
            state
                .metrics
                .evals_in_flight
                .fetch_add(1, Ordering::Relaxed);

            let eval_state = state.clone();
            let eval_room = Arc::clone(room);
            let direct_tx = direct_tx.clone();
            let name = player_name.to_string();
            let submitted_code = code;

            tokio::spawn(async move {
                let _permit = permit;
                let code_for_eval = submitted_code.clone();
                let result = tokio::time::timeout(
                    Duration::from_secs(EVAL_TIMEOUT_SECS),
                    tokio::task::spawn_blocking(move || {
                        evaluate_submission(&challenge, &code_for_eval)
                    }),
                )
                .await;

                eval_state
                    .metrics
                    .evals_in_flight
                    .fetch_sub(1, Ordering::Relaxed);

                let eval = match result {
                    Ok(Ok(eval)) => eval,
                    Ok(Err(_)) => {
                        clear_evaluating(&eval_room, player_id);
                        send_direct_error(&direct_tx, "Evaluator task failed unexpectedly.");
                        return;
                    }
                    Err(_) => {
                        clear_evaluating(&eval_room, player_id);
                        send_direct_error(&direct_tx, "Evaluation timed out.");
                        return;
                    }
                };

                let (sub_delta, fin_delta, did_win) = {
                    let mut data = eval_room.lock();
                    if data.round_id != round_id || data.status != RoomStatus::InProgress {
                        if let Some(p) = data.players.get_mut(&player_id) {
                            p.evaluating = false;
                        }
                        return;
                    }

                    let won = eval.passed == eval.total && eval.total > 0;
                    let now = now_ms();
                    let elapsed = data.started_at_ms.map(|s| now.saturating_sub(s));
                    let finished_at = if won { Some(now) } else { None };

                    let Some(player) = data.players.get_mut(&player_id) else {
                        return;
                    };
                    player.evaluating = false;
                    player.passed = eval.passed;
                    player.total = eval.total;
                    player.submitted = true;
                    player.typing = false;
                    player.progress_dirty = true;
                    if won {
                        player.finished_at_ms = finished_at;
                        player.elapsed_ms = elapsed;
                    } else if player.elapsed_ms.is_none() && eval.passed > 0 {
                        player.elapsed_ms = elapsed;
                    }
                    let slot = player.slot;

                    let sub_ver = data.bump_version();
                    let sub_delta = encode_message(&ServerMessage::SubmissionResult {
                        version: sub_ver,
                        player_id,
                        slot,
                        name: name.clone(),
                        passed: eval.passed,
                        total: eval.total,
                        message: eval.message,
                        won,
                        eval_ms: eval.eval_ms,
                        elapsed_ms: elapsed,
                    });

                    let fin_delta = if won {
                        data.round_id += 1;
                        data.status = RoomStatus::Finished;
                        data.ends_at_ms = None;
                        data.winner_name = Some(name.clone());
                        let preview: String = submitted_code
                            .chars()
                            .take(MAX_WINNING_CODE_CHARS)
                            .collect();
                        data.winning_code = Some(preview.clone());
                        let fin_ver = data.bump_version();
                        encode_message(&ServerMessage::GameFinished {
                            version: fin_ver,
                            winner_id: Some(player_id),
                            winner_name: Some(name),
                            reason: "First player to pass all checks!".to_string(),
                            winning_code: Some(preview),
                        })
                    } else {
                        None
                    };

                    (sub_delta, fin_delta, won)
                };

                eval_room.tick_notify.notify_one();
                if let Some(p) = sub_delta {
                    eval_room.broadcast_delta(p);
                }
                if let Some(p) = fin_delta {
                    eval_room.broadcast_delta(p);
                }
                if did_win {
                    eval_state.notify_lobby();
                }
            });
        }
        ClientMessage::Chat { text } => {
            if !limiters.chat.allow() {
                state
                    .metrics
                    .rate_limited_events
                    .fetch_add(1, Ordering::Relaxed);
                send_direct_error(direct_tx, "You're chatting too fast.");
                return false;
            }
            let trimmed: String = text.trim().chars().take(300).collect();
            if trimmed.is_empty() {
                return false;
            }
            let is_spectator = room
                .lock()
                .players
                .get(&player_id)
                .map(|p| p.is_spectator)
                .unwrap_or(false);
            room.broadcast(&ServerMessage::Chat {
                from: player_name.to_string(),
                text: trimmed,
                is_spectator,
            });
        }
        ClientMessage::ResetRoom => {
            if !limiters.control.allow() {
                return false;
            }
            let snap = {
                let mut data = room.lock();
                if data.host_id != Some(player_id) {
                    return false;
                }
                if let Some(idx) = state
                    .challenges
                    .iter()
                    .position(|c| c.id == data.challenge.id)
                {
                    let next = (idx + 1) % state.challenges.len();
                    data.challenge = state.challenges[next].clone();
                }
                data.round_id += 1;
                data.bump_version();
                data.status = RoomStatus::Waiting;
                data.starts_at_ms = None;
                data.started_at_ms = None;
                data.ends_at_ms = None;
                data.winner_name = None;
                data.winning_code = None;
                let total = data.challenge.test_count;
                for player in data.players.values_mut() {
                    player.ready = false;
                    player.evaluating = false;
                    player.progress_seq = 0;
                    player.progress_dirty = false;
                    player.chars = 0;
                    player.lines = 1;
                    player.cpm = 0;
                    player.typing = false;
                    player.draft = None;
                    player.passed = 0;
                    player.total = total;
                    player.submitted = false;
                    player.finished_at_ms = None;
                    player.elapsed_ms = None;
                }
                encode_message(&ServerMessage::RoomSnapshot {
                    room: data.to_view(),
                })
            };
            if let Some(p) = snap {
                room.broadcast_raw(p);
                state.notify_lobby();
            }
        }
    }

    false
}

fn clear_evaluating(room: &Arc<Room>, player_id: Uuid) {
    let delta = {
        let mut data = room.lock();
        let host_id = data.host_id;
        let Some(player) = data.players.get_mut(&player_id) else {
            return;
        };
        if !player.evaluating {
            return;
        }
        player.evaluating = false;
        let slot = player.slot;
        let connected = player.connected;
        let ready = player.ready;
        let is_spectator = player.is_spectator;
        let version = data.bump_version();
        encode_message(&ServerMessage::PlayerState {
            version,
            slot,
            connected,
            ready,
            is_spectator,
            evaluating: false,
            new_host_id: host_id,
        })
    };
    if let Some(p) = delta {
        room.broadcast_delta(p);
    }
}

fn begin_countdown(state: &AppState, room: &Arc<Room>) {
    let info = {
        let mut data = room.lock();
        if data.status != RoomStatus::Waiting {
            return;
        }
        let now = now_ms();
        let starts_at_ms = now + COUNTDOWN_MS;
        data.round_id += 1;
        data.status = RoomStatus::Countdown;
        data.starts_at_ms = Some(starts_at_ms);
        data.winner_name = None;
        data.winning_code = None;
        let version = data.bump_version();
        let payload = encode_message(&ServerMessage::CountdownStarted {
            version,
            starts_at_ms,
            server_now_ms: now,
        });
        (data.round_id, payload)
    };

    let (countdown_round_id, payload) = info;
    if let Some(p) = payload {
        room.broadcast_delta(p);
        state.notify_lobby();
    }

    let cd_state = state.clone();
    let cd_room = Arc::clone(room);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(COUNTDOWN_MS)).await;

        let start_info = {
            let mut data = cd_room.lock();
            if data.round_id != countdown_round_id || data.status != RoomStatus::Countdown {
                return;
            }
            let started_at_ms = now_ms();
            let ends_at_ms = started_at_ms + data.round_duration_secs * 1_000;
            data.round_id += 1;
            data.status = RoomStatus::InProgress;
            data.starts_at_ms = None;
            data.started_at_ms = Some(started_at_ms);
            data.ends_at_ms = Some(ends_at_ms);
            let version = data.bump_version();
            let payload = encode_message(&ServerMessage::GameStarted {
                version,
                challenge: data.challenge.to_view(),
                started_at_ms,
                ends_at_ms,
            });
            (data.round_id, data.round_duration_secs, payload)
        };

        let (active_round_id, duration_secs, payload) = start_info;
        if let Some(p) = payload {
            cd_room.broadcast_delta(p);
            cd_state.notify_lobby();
        }

        tokio::time::sleep(Duration::from_secs(duration_secs)).await;
        let fin_payload = {
            let mut data = cd_room.lock();
            if data.round_id != active_round_id || data.status != RoomStatus::InProgress {
                return;
            }
            data.round_id += 1;
            data.status = RoomStatus::Finished;
            data.ends_at_ms = None;

            let leader = data.pick_leader();
            data.winner_name = leader.as_ref().map(|(_, name)| name.clone());
            let winning_code = leader
                .as_ref()
                .and_then(|(id, _)| data.players.get(id))
                .and_then(|p| p.draft.clone())
                .map(|c| c.chars().take(MAX_WINNING_CODE_CHARS).collect());
            data.winning_code = winning_code.clone();

            let (winner_id, winner_name, reason) = match leader {
                Some((id, name)) => (
                    Some(id),
                    Some(name),
                    "Time expired — highest score won!".to_string(),
                ),
                None => (
                    None,
                    None,
                    "Time expired — no passing submissions.".to_string(),
                ),
            };
            let version = data.bump_version();
            encode_message(&ServerMessage::GameFinished {
                version,
                winner_id,
                winner_name,
                reason,
                winning_code,
            })
        };

        if let Some(p) = fin_payload {
            cd_room.broadcast_delta(p);
            cd_state.notify_lobby();
        }
    });
}

fn handle_disconnect(
    state: &AppState,
    room: &Arc<Room>,
    player_id: Uuid,
    epoch: u64,
    voluntary: bool,
) {
    if voluntary {
        remove_player_now(state, room, player_id, Some(epoch));
        return;
    }

    let delta = {
        let mut data = room.lock();
        let Some(player) = data.players.get_mut(&player_id) else {
            return;
        };
        if player.connection_epoch != epoch {
            return;
        }
        player.connected = false;
        player.typing = false;
        player.progress_dirty = true;
        player.kick_tx = None;
        let slot = player.slot;
        let ready = player.ready;
        let is_spectator = player.is_spectator;
        let evaluating = player.evaluating;
        let new_host_id = if data.host_id == Some(player_id) {
            data.promote_next_host()
        } else {
            data.host_id
        };
        let version = data.bump_version();
        encode_message(&ServerMessage::PlayerState {
            version,
            slot,
            connected: false,
            ready,
            is_spectator,
            evaluating,
            new_host_id,
        })
    };

    room.tick_notify.notify_one();
    if let Some(p) = delta {
        room.broadcast_delta(p);
    }

    let grace_state = state.clone();
    let grace_room = Arc::clone(room);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(RECONNECT_GRACE_SECS)).await;
        remove_player_now(&grace_state, &grace_room, player_id, Some(epoch));
    });
}

fn remove_player_now(state: &AppState, room: &Arc<Room>, player_id: Uuid, epoch: Option<u64>) {
    let (room_code, remove_room, delta) = {
        let mut data = room.lock();
        let matches = match (data.players.get(&player_id), epoch) {
            (Some(p), Some(expected)) => p.connection_epoch == expected,
            (Some(_), None) => true,
            (None, _) => false,
        };
        if !matches {
            return;
        }
        data.players.remove(&player_id);
        if data.players.is_empty() {
            (data.code.clone(), true, None)
        } else {
            let new_host_id = if data.host_id == Some(player_id) {
                data.promote_next_host()
            } else {
                data.host_id
            };
            let version = data.bump_version();
            (
                data.code.clone(),
                false,
                encode_message(&ServerMessage::PlayerRemoved {
                    version,
                    player_id,
                    new_host_id,
                }),
            )
        }
    };

    if remove_room {
        // Arc::ptr_eq prevents removing a brand-new room that reused the same code.
        if let Some((_, removed_room)) = state
            .rooms
            .remove_if(&room_code, |_, r| Arc::ptr_eq(r, room) && r.lock().players.is_empty())
        {
            removed_room.close();
        }
    } else if let Some(p) = delta {
        room.broadcast_delta(p);
    }
    state.notify_lobby();
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
