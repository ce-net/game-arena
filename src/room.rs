//! Room glue: turn authenticated mesh messages into simulation intents, and turn the
//! authoritative [`Sim`] into a wire [`Snapshot`]. This layer is still pure (no mesh I/O) so
//! the input -> sim -> snapshot pipeline is unit-testable end to end.

use crate::sim::{Sim, Intent, WORLD};
use crate::wire::{ChatView, ClientMsg, PlayerView, Snapshot, SnapshotTag};

/// Topic naming. A room is identified by `(game, room)`; many rooms scale horizontally because
/// each backend instance owns a disjoint set of `(game, room)` topics. The discovery service name
/// lets a client find a host that is actually running a given room.
pub mod topics {
    /// The game namespace.
    pub const GAME: &str = "arena";

    /// Topic a client publishes inputs on.
    pub fn input(room: &str) -> String {
        format!("ce-game/{GAME}/{room}/in")
    }

    /// Topic the host broadcasts authoritative snapshots on.
    pub fn state(room: &str) -> String {
        format!("ce-game/{GAME}/{room}/state")
    }

    /// DHT service name a backend advertises so clients can discover the host of a room.
    pub fn service(room: &str) -> String {
        format!("ce-game/{GAME}/{room}")
    }
}

/// Derive a stable, unspoofable hue (0..360) from a player's NodeId hex. The NodeId is
/// authenticated by the node, so the color cannot be faked. FNV-1a over the id bytes, matching
/// the frontend's hashing so a client's self-rendered color agrees with the authoritative one.
pub fn hue_for(node_id: &str) -> u32 {
    let mut h: u32 = 2166136261;
    for b in node_id.bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(16777619);
    }
    h % 360
}

/// Apply one authenticated client message from `from` to the simulation. `from` is the verified
/// sender NodeId; the wire payload never carries a player id, so identity is trusted from the
/// node, not the message. Returns `true` if the message was a `Bye` (the caller may drop state).
pub fn apply_client_msg(sim: &mut Sim, from: &str, msg: ClientMsg) -> bool {
    let hue = hue_for(from);
    match msg {
        ClientMsg::Join { name } => {
            sim.join(from, &name, hue);
        }
        ClientMsg::Move { x, y, name } => {
            sim.apply_intent(
                from,
                Intent { target: Some((x, y)), name, hue: Some(hue) },
                hue,
            );
        }
        ClientMsg::Chat { text } => {
            sim.chat(from, &text);
        }
        ClientMsg::Bye => {
            sim.leave(from);
            return true;
        }
    }
    false
}

/// Build the wire snapshot for the current authoritative state. `host` is this backend's NodeId;
/// `now_ms` is the host wall clock so clients can estimate RTT.
pub fn build_snapshot(sim: &Sim, host: &str, now_ms: u64) -> Snapshot {
    let mut players: Vec<PlayerView> = sim
        .players
        .iter()
        .map(|(id, p)| PlayerView {
            id: id.clone(),
            name: p.name.clone(),
            hue: p.hue,
            x: p.x.round().clamp(0.0, WORLD) as i32,
            y: p.y.round().clamp(0.0, WORLD) as i32,
            r: p.r.round() as i32,
            score: p.score,
        })
        .collect();
    // Deterministic ordering keeps snapshots stable across hosts and makes tests reliable.
    players.sort_by(|a, b| a.id.cmp(&b.id));

    let chat = sim
        .chat
        .iter()
        .map(|c| ChatView { name: c.name.clone(), text: c.text.clone() })
        .collect();

    let cooldown = sim.cooldown_cells().into_iter().map(|(cx, cy, _)| [cx, cy]).collect();

    Snapshot {
        t: SnapshotTag::St,
        host: host.to_string(),
        tick: sim.tick,
        players,
        chat,
        cooldown,
        ts: now_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hue_is_stable_and_bounded() {
        let a = hue_for("deadbeef");
        assert_eq!(a, hue_for("deadbeef"));
        assert!(a < 360);
        assert_ne!(hue_for("aaaa"), hue_for("bbbb"));
    }

    #[test]
    fn join_move_chat_flow_produces_snapshot() {
        let mut sim = Sim::new();
        apply_client_msg(&mut sim, "playerA", ClientMsg::Join { name: "Alice".into() });
        apply_client_msg(
            &mut sim,
            "playerA",
            ClientMsg::Move { x: 2100.0, y: 1900.0, name: None },
        );
        apply_client_msg(&mut sim, "playerA", ClientMsg::Chat { text: "hello".into() });
        sim.tick(1.0);

        let snap = build_snapshot(&sim, "hostNode", 123_456);
        assert_eq!(snap.host, "hostNode");
        assert_eq!(snap.tick, 1);
        assert_eq!(snap.players.len(), 1);
        let pv = &snap.players[0];
        assert_eq!(pv.id, "playerA");
        assert_eq!(pv.name, "Alice");
        // Hue is the authoritative one, not anything the client supplied.
        assert_eq!(pv.hue, hue_for("playerA"));
        assert_eq!(snap.chat.len(), 1);
        assert_eq!(snap.chat[0].text, "hello");
        assert_eq!(snap.ts, 123_456);
    }

    #[test]
    fn bye_removes_player_and_is_signalled() {
        let mut sim = Sim::new();
        apply_client_msg(&mut sim, "p", ClientMsg::Join { name: "P".into() });
        assert_eq!(sim.player_count(), 1);
        let was_bye = apply_client_msg(&mut sim, "p", ClientMsg::Bye);
        assert!(was_bye);
        assert_eq!(sim.player_count(), 0);
    }

    #[test]
    fn snapshot_player_order_is_deterministic() {
        let mut sim = Sim::new();
        apply_client_msg(&mut sim, "zeta", ClientMsg::Join { name: "Z".into() });
        apply_client_msg(&mut sim, "alpha", ClientMsg::Join { name: "A".into() });
        sim.tick(1.0);
        let snap = build_snapshot(&sim, "h", 0);
        let ids: Vec<&str> = snap.players.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, vec!["alpha", "zeta"]);
    }

    #[test]
    fn client_cannot_spoof_hue_via_move_name() {
        let mut sim = Sim::new();
        // Even though apply_intent receives a hue, apply_client_msg forces the NodeId-derived
        // hue, so a client cannot pick its own color.
        apply_client_msg(
            &mut sim,
            "p",
            ClientMsg::Move { x: 1.0, y: 1.0, name: Some("nm".into()) },
        );
        sim.tick(1.0);
        let snap = build_snapshot(&sim, "h", 0);
        assert_eq!(snap.players[0].hue, hue_for("p"));
    }
}
