//! Wire protocol between the arena frontend and the authoritative backend.
//!
//! Two pubsub topics per room (see [`crate::topics`]):
//!
//! - `ce-game/arena/<room>/in`  — clients publish [`ClientMsg`] (move / join / chat / bye).
//! - `ce-game/arena/<room>/state` — the host publishes [`Snapshot`] every tick.
//!
//! Messages are JSON. The node delivers each pubsub message with the **authenticated sender
//! NodeId** (`AppMessage.from`), so the player identity is free and unspoofable — the wire
//! payload never carries a player id, and a client cannot impersonate another. The host
//! derives each player's color hue from that NodeId, so even the color is unspoofable.
//!
//! JSON (not bincode) is deliberate: the browser publishes/decodes these directly through the
//! same-origin node bridge with no codec, and arena state is small enough that JSON-per-tick is
//! fine. Every type is `#[serde(...)]`-tagged so the frontend's `t` field selects the variant.

use serde::{Deserialize, Serialize};

/// A message a client publishes on the room's `/in` topic. The player id is **not** carried in
/// the payload: the node authenticates it as `AppMessage.from`, so spoofing is impossible.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "t")]
pub enum ClientMsg {
    /// Announce presence / set name. `hue` is advisory; the host overrides it with a value
    /// derived from the player's NodeId so the color is unspoofable.
    #[serde(rename = "join")]
    Join { name: String },

    /// The point in world coordinates the player wants to move toward this input. The host
    /// clamps both the target and the per-tick travel distance.
    #[serde(rename = "move")]
    Move { x: f32, y: f32, name: Option<String> },

    /// A chat line. The host attributes it to the authenticated sender's current name.
    #[serde(rename = "chat")]
    Chat { text: String },

    /// Explicit leave.
    #[serde(rename = "bye")]
    Bye,
}

/// One player as broadcast in a [`Snapshot`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PlayerView {
    /// Player NodeId (hex) — the authenticated id the host saw.
    pub id: String,
    pub name: String,
    pub hue: u32,
    /// Quantized to whole world units to keep snapshots compact.
    pub x: i32,
    pub y: i32,
    /// Radius, quantized.
    pub r: i32,
    pub score: u32,
}

/// One chat line in a snapshot.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChatView {
    pub name: String,
    pub text: String,
}

/// The authoritative state the host broadcasts each tick on the `/state` topic.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Snapshot {
    /// Constant frame tag so the frontend can switch on `t`.
    #[serde(rename = "t")]
    pub t: SnapshotTag,
    /// Host NodeId (hex) — who authored this snapshot.
    pub host: String,
    /// Authoritative tick number.
    pub tick: u64,
    /// Every live player.
    pub players: Vec<PlayerView>,
    /// Recent chat (rolling window).
    pub chat: Vec<ChatView>,
    /// Orb cells currently on respawn cooldown: `[cx, cy]` pairs. Clients dim these orbs.
    pub cooldown: Vec<[i32; 2]>,
    /// Host wall-clock millis when the snapshot was produced (clients estimate RTT from it).
    pub ts: u64,
}

/// The single snapshot tag value (`"st"`), kept as a unit enum so it serializes to a fixed
/// string and round-trips, matching the frontend's `t === "st"` check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum SnapshotTag {
    #[serde(rename = "st")]
    #[default]
    St,
}

impl ClientMsg {
    /// Decode a client message from raw JSON bytes.
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// Encode to JSON bytes.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }
}

impl Snapshot {
    /// Encode to JSON bytes for publishing on the `/state` topic.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Decode a snapshot from raw JSON bytes.
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_join_roundtrips() {
        let m = ClientMsg::Join { name: "Alice".into() };
        let bytes = m.encode().unwrap();
        assert_eq!(ClientMsg::decode(&bytes).unwrap(), m);
        // Tag is present so the frontend can dispatch.
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "join");
    }

    #[test]
    fn client_move_roundtrips_with_optional_name() {
        let m = ClientMsg::Move { x: 12.5, y: -3.0, name: Some("Bob".into()) };
        let bytes = m.encode().unwrap();
        assert_eq!(ClientMsg::decode(&bytes).unwrap(), m);
        // name omitted still decodes.
        let no_name = serde_json::from_str::<ClientMsg>(r#"{"t":"move","x":1.0,"y":2.0}"#).unwrap();
        assert_eq!(no_name, ClientMsg::Move { x: 1.0, y: 2.0, name: None });
    }

    #[test]
    fn client_chat_and_bye_roundtrip() {
        for m in [ClientMsg::Chat { text: "gg".into() }, ClientMsg::Bye] {
            let bytes = m.encode().unwrap();
            assert_eq!(ClientMsg::decode(&bytes).unwrap(), m);
        }
    }

    #[test]
    fn decode_rejects_garbage() {
        assert!(ClientMsg::decode(b"not json").is_err());
        assert!(ClientMsg::decode(br#"{"t":"unknown"}"#).is_err());
    }

    #[test]
    fn snapshot_roundtrips_and_tags_correctly() {
        let snap = Snapshot {
            t: SnapshotTag::St,
            host: "host123".into(),
            tick: 42,
            players: vec![PlayerView {
                id: "p1".into(),
                name: "Alice".into(),
                hue: 120,
                x: 2000,
                y: 1500,
                r: 20,
                score: 5,
            }],
            chat: vec![ChatView { name: "Alice".into(), text: "hi".into() }],
            cooldown: vec![[3, 4], [5, 6]],
            ts: 1_700_000_000_000,
        };
        let bytes = snap.encode().unwrap();
        assert_eq!(Snapshot::decode(&bytes).unwrap(), snap);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "st", "frontend switches on t === 'st'");
        assert_eq!(v["players"][0]["score"], 5);
    }
}
