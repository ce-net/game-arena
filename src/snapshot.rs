//! Replication — periodic authoritative state snapshots to **content-addressed blobs**, for
//! crash-recovery and host failover.
//!
//! A room's authoritative state lives in one host's [`Sim`](crate::sim::Sim). If that host crashes,
//! disconnects, or is migrated, the live state is gone — unless it was **replicated**. CE gives the
//! perfect substrate for this for free: the content-addressed object store
//! ([`ce_rs::CeClient::put_object`] / [`get_object`](ce_rs::CeClient::get_object)). The host
//! serializes the full sim to a [`RoomSnapshot`] every few seconds and `put_object`s it; the
//! returned CID is a durable, verifiable handle. Because objects are content-addressed and can be
//! **pinned to multiple nodes**, every node that holds the snapshot is effectively a CDN edge for it
//! — so a new host taking over fetches the latest CID from any of them and resumes with at most one
//! snapshot-interval of state loss.
//!
//! [`RoomSnapshot`] is a faithful, deterministic capture of [`Sim`](crate::sim::Sim): `restore` of
//! `capture(sim)` reproduces the same observable state (positions, scores, orb cooldowns, chat),
//! which is what makes failover seamless. This module is pure; the snapshot-every-N-ticks I/O and
//! the `put_object`/`get_object` round-trip live in [`crate::director`] / [`crate::run_room`].

use serde::{Deserialize, Serialize};

use crate::sim::{ChatLine, Player, Sim};

/// Format version, so a future field change can be migrated rather than mis-read.
pub const SNAPSHOT_VERSION: u32 = 1;

/// A serializable capture of one player's authoritative state, including the fields the live
/// [`Player`] marks `#[serde(skip)]` (target + last-input tick) so a restored host continues motion
/// and TTL accounting exactly where the old host left off.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlayerSnap {
    pub id: String,
    pub name: String,
    pub hue: u32,
    pub x: f32,
    pub y: f32,
    pub r: f32,
    pub score: u32,
    pub tx: f32,
    pub ty: f32,
    pub last_input_tick: u64,
}

/// A full, deterministic snapshot of a room's authoritative [`Sim`]. Stored as a content-addressed
/// object; its CID is the failover handle. Round-trips faithfully: `restore(&capture(&s))` observes
/// the same state as `s`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoomSnapshot {
    pub version: u32,
    pub tick: u64,
    pub players: Vec<PlayerSnap>,
    /// Orb cells on respawn cooldown: `(cx, cy, collected_at_tick)`.
    pub collected: Vec<(i32, i32, u64)>,
    pub chat: Vec<ChatLine>,
}

impl RoomSnapshot {
    /// Capture the full authoritative state of `sim`. Players are emitted in id order so the bytes
    /// (and hence the CID) are reproducible for identical state.
    pub fn capture(sim: &Sim) -> Self {
        let mut players: Vec<PlayerSnap> = sim
            .players
            .iter()
            .map(|(id, p)| PlayerSnap {
                id: id.clone(),
                name: p.name.clone(),
                hue: p.hue,
                x: p.x,
                y: p.y,
                r: p.r,
                score: p.score,
                tx: p.tx,
                ty: p.ty,
                last_input_tick: p.last_input_tick,
            })
            .collect();
        players.sort_by(|a, b| a.id.cmp(&b.id));

        let mut collected: Vec<(i32, i32, u64)> =
            sim.collected_cells().into_iter().map(|((cx, cy), t)| (cx, cy, t)).collect();
        collected.sort();

        RoomSnapshot {
            version: SNAPSHOT_VERSION,
            tick: sim.tick,
            players,
            collected,
            chat: sim.chat.clone(),
        }
    }

    /// Rebuild a [`Sim`] from this snapshot — what a new host calls after fetching the latest CID,
    /// so play resumes from the replicated state instead of an empty world.
    pub fn restore(&self) -> Sim {
        let mut sim = Sim::new();
        sim.tick = self.tick;
        sim.chat = self.chat.clone();
        for p in &self.players {
            sim.players.insert(
                p.id.clone(),
                Player::from_snap(p.name.clone(), p.hue, p.x, p.y, p.r, p.score, p.tx, p.ty, p.last_input_tick),
            );
        }
        sim.set_collected(self.collected.iter().map(|&(cx, cy, t)| ((cx, cy), t)));
        sim
    }

    /// Serialize for `put_object`.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Deserialize from `get_object` bytes.
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let snap: RoomSnapshot = serde_json::from_slice(bytes)?;
        if snap.version != SNAPSHOT_VERSION {
            anyhow::bail!("unsupported room snapshot version {}", snap.version);
        }
        Ok(snap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::room::apply_client_msg;
    use crate::wire::ClientMsg;

    /// Build a non-trivial live sim: players that moved, scored, and chatted, plus orb cooldowns.
    fn busy_sim() -> Sim {
        let mut s = Sim::new();
        apply_client_msg(&mut s, "nodeA", ClientMsg::Join { name: "Alice".into() });
        apply_client_msg(&mut s, "nodeB", ClientMsg::Join { name: "Bob".into() });
        // Drop Alice onto a live orb so she scores (creating a cooldown entry).
        let orb = (0..200)
            .flat_map(|cx| (0..200).map(move |cy| (cx, cy)))
            .find_map(|(cx, cy)| crate::sim::orb_in_cell(cx, cy))
            .unwrap();
        if let Some(p) = s.players.get_mut("nodeA") {
            p.x = orb.x;
            p.y = orb.y;
            p.tx = orb.x;
            p.ty = orb.y;
        }
        apply_client_msg(&mut s, "nodeA", ClientMsg::Move { x: orb.x, y: orb.y, name: None });
        apply_client_msg(&mut s, "nodeB", ClientMsg::Move { x: 1000.0, y: 2000.0, name: None });
        apply_client_msg(&mut s, "nodeA", ClientMsg::Chat { text: "first!".into() });
        s.tick(1.0);
        s.tick(1.0);
        s
    }

    #[test]
    fn capture_then_restore_is_faithful() {
        let original = busy_sim();
        let snap = RoomSnapshot::capture(&original);
        let restored = snap.restore();

        // Tick, players, scores, positions, chat, and cooldowns all survive the round-trip.
        assert_eq!(restored.tick, original.tick);
        assert_eq!(restored.player_count(), original.player_count());
        for (id, p) in &original.players {
            let q = restored.players.get(id).expect("player restored");
            assert_eq!(q.score, p.score);
            assert_eq!(q.name, p.name);
            assert_eq!(q.hue, p.hue);
            assert!((q.x - p.x).abs() < 1e-3 && (q.y - p.y).abs() < 1e-3);
            assert_eq!(q.last_input_tick, p.last_input_tick);
        }
        assert_eq!(restored.chat, original.chat);
        // Cooldown set identical (so the same orbs read as collected after failover).
        let mut a: Vec<_> = original.collected_cells().into_iter().collect();
        let mut b: Vec<_> = restored.collected_cells().into_iter().collect();
        a.sort();
        b.sort();
        assert_eq!(a, b);
    }

    #[test]
    fn restored_sim_continues_deterministically() {
        // The strong property for failover: a restored host advancing the sim produces the SAME
        // future as the original would have. Snapshot at tick T, then both advance K ticks; equal.
        let mut original = busy_sim();
        let snap = RoomSnapshot::capture(&original);
        let mut restored = snap.restore();
        for _ in 0..30 {
            original.tick(1.0);
            restored.tick(1.0);
        }
        assert_eq!(original.tick, restored.tick);
        let cap_a = RoomSnapshot::capture(&original);
        let cap_b = RoomSnapshot::capture(&restored);
        assert_eq!(cap_a, cap_b, "restored host must evolve identically to the original");
    }

    #[test]
    fn encode_roundtrips_and_cid_is_stable() {
        let snap = RoomSnapshot::capture(&busy_sim());
        let bytes = snap.encode().unwrap();
        assert_eq!(RoomSnapshot::decode(&bytes).unwrap(), snap);
        // Same state -> same bytes (so put_object yields the same CID): re-capture matches.
        let again = RoomSnapshot::capture(&snap.restore());
        assert_eq!(again.encode().unwrap(), bytes);
    }

    #[test]
    fn decode_rejects_wrong_version() {
        let mut snap = RoomSnapshot::capture(&busy_sim());
        snap.version = 999;
        let bytes = snap.encode().unwrap();
        assert!(RoomSnapshot::decode(&bytes).is_err());
    }
}
