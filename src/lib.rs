//! game-arena — an authoritative, distributed mesh backend for **CE Arena**, a real-time
//! multiplayer orb arena.
//!
//! ## How a game is a mesh app
//!
//! A backend instance ([`run_room`]) connects to the **local CE node** via the `ce-rs` SDK
//! (`CeClient::local()` -> `http://127.0.0.1:8844`, which is the libp2p mesh). It hosts one
//! game **room**:
//!
//! 1. subscribes to the room's input topic `ce-game/arena/<room>/in` and receives player
//!    inputs as authenticated mesh pubsub messages (each carries the verified sender NodeId);
//! 2. runs the authoritative [`sim::Sim`] at a fixed tick rate — the server is the single source
//!    of truth, so clients can never teleport, move too fast, or claim orbs they aren't touching;
//! 3. broadcasts an authoritative [`wire::Snapshot`] every tick on `ce-game/arena/<room>/state`.
//!
//! ## Distributed + scalable
//!
//! The backend is **room-keyed**: every instance owns a disjoint `(arena, room)` topic pair, so
//! many rooms / many backend instances run across the mesh with no shared state. A backend
//! **advertises** its room as a DHT service (`advertise_service`) and clients **discover** the
//! host with `find_service`, so a client can locate the authoritative host of any room.
//!
//! Players are identified by their CE **NodeId** — free, unspoofable auth: the node delivers the
//! authenticated sender id with every message, so the wire payload never carries a player id and
//! a client cannot impersonate another or pick its own color.
//!
//! The library half (`sim`, `wire`, `room`) is pure and fully unit-tested; this module adds the
//! thin mesh I/O loop that the binary drives.

pub mod director;
pub mod leaderboard;
pub mod placement;
pub mod room;
pub mod sim;
pub mod snapshot;
pub mod wire;

use anyhow::{anyhow, Result};
use ce_rs::CeClient;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use room::topics;

/// Configuration for one hosted room.
#[derive(Debug, Clone)]
pub struct RoomConfig {
    /// Room id (shard). Defaults to `"main"`.
    pub room: String,
    /// Authoritative tick rate in Hz.
    pub hz: u32,
    /// How often (ticks) to re-advertise the room service in the DHT.
    pub advertise_every: u64,
    /// **Replication:** how often (ticks) to snapshot authoritative state to a content-addressed
    /// object for crash-recovery/failover. `0` disables replication. At 20 Hz, `100` is every ~5s.
    pub snapshot_every: u64,
    /// **Consensus:** how often (ticks) to seal the leaderboard against the PoW chain and broadcast
    /// the tamper-proof commitment. `0` disables sealing. At 20 Hz, `600` is every ~30s.
    pub seal_every: u64,
}

impl Default for RoomConfig {
    fn default() -> Self {
        RoomConfig {
            room: "main".into(),
            hz: 20,
            advertise_every: 100,
            snapshot_every: 100,
            seal_every: 600,
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Host a room until `shutdown` resolves.
///
/// This is the real authoritative loop:
/// - subscribe to `ce-game/arena/<room>/in` and advertise the room service for discovery;
/// - drain the node's inbound message stream, applying each authenticated input to the [`sim::Sim`];
/// - on a fixed timer, tick the simulation and publish a [`wire::Snapshot`] on the `/state` topic.
///
/// The message stream is reconnected with backoff (the node may restart or the stream may drop),
/// and snapshot/advertise failures are logged but never crash the loop — a transient mesh hiccup
/// must not take the room down.
pub async fn run_room(
    ce: &CeClient,
    cfg: RoomConfig,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<()> {
    use futures_util::StreamExt as _;

    let host_id = ce.status().await.map(|s| s.node_id).unwrap_or_else(|_| "local".to_string());
    let in_topic = topics::input(&cfg.room);
    let state_topic = topics::state(&cfg.room);
    let service = topics::service(&cfg.room);

    ce.subscribe(&in_topic).await?;
    // Best-effort: advertise so clients can discover this host. A node without DHT support just
    // makes this a no-op; the room still works for anyone who knows the topic.
    if let Err(e) = ce.advertise_service(&service).await {
        tracing::warn!(error = %e, "initial advertise_service failed (continuing)");
    }

    let hz = cfg.hz.max(1);
    // REPLICATION / FAILOVER: if a previous host left a replicated snapshot for this room, adopt it
    // so play resumes from that state instead of an empty world. Best-effort — a fresh room or an
    // unreachable replica just starts clean.
    let mut sim = match adopt_latest_snapshot(ce, &cfg.room).await {
        Ok(Some(s)) => {
            tracing::info!(room = %cfg.room, tick = s.tick, players = s.player_count(), "adopted replicated snapshot on startup");
            s
        }
        Ok(None) => sim::Sim::new(),
        Err(e) => {
            tracing::debug!(error = %e, "snapshot adoption failed; starting fresh");
            sim::Sim::new()
        }
    };
    let mut tick_timer = tokio::time::interval(Duration::from_millis((1000 / hz as u64).max(1)));
    tick_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut backoff = Duration::from_millis(250);
    tokio::pin!(shutdown);

    tracing::info!(room = %cfg.room, host = %host_id, hz, in_topic = %in_topic, state_topic = %state_topic, "arena room hosting started");

    loop {
        // (Re)open the inbound message stream.
        let stream = match ce.messages_stream().await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "messages_stream open failed; backing off");
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
                continue;
            }
        };
        backoff = Duration::from_millis(250);
        tokio::pin!(stream);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    tracing::info!(room = %cfg.room, "shutdown requested; stopping room");
                    return Ok(());
                }

                // Fixed-rate authoritative tick + snapshot broadcast.
                _ = tick_timer.tick() => {
                    sim.tick(1.0);
                    let snap = room::build_snapshot(&sim, &host_id, now_ms());
                    match snap.encode() {
                        Ok(bytes) => {
                            if let Err(e) = ce.publish(&state_topic, &bytes).await {
                                tracing::debug!(error = %e, "snapshot publish failed (transient)");
                            }
                        }
                        Err(e) => tracing::warn!(error = %e, "snapshot encode failed"),
                    }
                    // Periodically re-advertise (DHT provider records expire).
                    if sim.tick.is_multiple_of(cfg.advertise_every)
                        && let Err(e) = ce.advertise_service(&service).await
                    {
                        tracing::debug!(error = %e, "re-advertise failed (transient)");
                    }

                    // REPLICATION: periodically snapshot authoritative state to a content-addressed
                    // object (+ advertise it) so a standby host can fail over with bounded loss.
                    // Done off the tick on a clone of the sim so blob I/O never stalls the loop.
                    if cfg.snapshot_every > 0 && sim.tick.is_multiple_of(cfg.snapshot_every) {
                        let ce2 = ce.clone();
                        let room2 = cfg.room.clone();
                        let sim2 = sim.clone();
                        tokio::spawn(async move {
                            if let Err(e) = director::replicate_snapshot(&ce2, &room2, &sim2).await {
                                tracing::debug!(error = %e, "snapshot replication failed (transient)");
                            }
                        });
                    }

                    // CONSENSUS: periodically seal the leaderboard against the PoW chain and
                    // broadcast the tamper-proof commitment, so final scores are verifiable.
                    if cfg.seal_every > 0 && sim.tick.is_multiple_of(cfg.seal_every) && sim.player_count() > 0 {
                        let ce2 = ce.clone();
                        let room2 = cfg.room.clone();
                        let sim2 = sim.clone();
                        let host2 = host_id.clone();
                        tokio::spawn(async move {
                            if let Err(e) = director::seal_leaderboard(&ce2, &room2, &sim2, &host2).await {
                                tracing::debug!(error = %e, "leaderboard seal failed (transient)");
                            }
                        });
                    }
                }

                // Inbound mesh messages: authenticated player inputs.
                item = stream.next() => match item {
                    Some(Ok(m)) => {
                        if m.topic != in_topic {
                            continue; // not our room's input topic
                        }
                        let payload = match m.payload() {
                            Ok(p) => p,
                            Err(e) => { tracing::debug!(error = %e, "bad payload hex"); continue; }
                        };
                        match wire::ClientMsg::decode(&payload) {
                            Ok(msg) => { room::apply_client_msg(&mut sim, &m.from, msg); }
                            Err(e) => tracing::debug!(error = %e, from = %m.from, "undecodable client msg"),
                        }
                    }
                    Some(Err(e)) => { tracing::warn!(error = %e, "message stream error; reconnecting"); break; }
                    None => { tracing::warn!("message stream ended; reconnecting"); break; }
                }
            }
        }
    }
}

/// Discover the NodeId of a backend currently hosting `room`, if any (via the DHT service record).
/// A client uses this to learn who to expect snapshots from; the host's id also appears in every
/// snapshot's `host` field.
pub async fn discover_host(ce: &CeClient, room: &str) -> Result<Option<String>> {
    let providers = ce.find_service(&topics::service(room)).await?;
    Ok(providers.into_iter().next())
}

/// **Replication / failover:** find the freshest replicated snapshot for `room` and restore its
/// [`Sim`], or `None` if no replica is available right now.
///
/// A host announces each snapshot's CID on the room's snapshot topic (see
/// [`director::replicate_snapshot`]). This subscribes to that topic and listens for a short window
/// for the announcement with the highest tick, then fetches and restores that object. If nothing is
/// announced in the window (a cold room, or no live replica), it returns `None` and the caller
/// starts a fresh world — the worst case is starting empty, never a crash.
pub async fn adopt_latest_snapshot(ce: &CeClient, room: &str) -> Result<Option<sim::Sim>> {
    use futures_util::StreamExt as _;

    let topic = director::snapshot_topic(room);
    ce.subscribe(&topic).await?;

    // Listen briefly for snapshot CID announcements and keep the freshest (highest tick).
    let mut best: Option<director::SnapshotAnnounce> = None;
    let listen = async {
        if let Ok(stream) = ce.messages_stream().await {
            tokio::pin!(stream);
            while let Some(Ok(m)) = stream.next().await {
                if m.topic != topic {
                    continue;
                }
                if let Ok(bytes) = m.payload() {
                    if let Ok(ann) = serde_json::from_slice::<director::SnapshotAnnounce>(&bytes) {
                        if best.as_ref().map(|b| ann.tick > b.tick).unwrap_or(true) {
                            best = Some(ann);
                        }
                    }
                }
            }
        }
    };
    // Bounded window: a live host re-announces every snapshot interval (~5s), so 6s is enough to
    // catch one without delaying a cold start unduly.
    let _ = tokio::time::timeout(Duration::from_secs(6), listen).await;

    match best {
        Some(ann) => Ok(Some(director::restore_snapshot(ce, &ann.cid).await?)),
        None => Ok(None),
    }
}

/// Convenience: connect to the local node and host `room` forever (until ctrl-c).
pub async fn host_local(room: &str, hz: u32) -> Result<()> {
    let ce = CeClient::local();
    if !ce.health().await.unwrap_or(false) {
        return Err(anyhow!(
            "local CE node is not reachable at {} — start it with `ce start`",
            ce.base_url()
        ));
    }
    let cfg = RoomConfig { room: room.to_string(), hz, ..Default::default() };
    run_room(&ce, cfg, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_names_are_room_keyed() {
        assert_eq!(topics::input("main"), "ce-game/arena/main/in");
        assert_eq!(topics::state("g2"), "ce-game/arena/g2/state");
        assert_eq!(topics::service("g2"), "ce-game/arena/g2");
        // Distinct rooms get distinct topics -> horizontal scale.
        assert_ne!(topics::input("a"), topics::input("b"));
    }

    #[test]
    fn default_config_is_sane() {
        let c = RoomConfig::default();
        assert_eq!(c.room, "main");
        assert_eq!(c.hz, 20);
        assert!(c.advertise_every > 0);
    }

    #[test]
    fn now_ms_is_nonzero() {
        assert!(now_ms() > 0);
    }
}
