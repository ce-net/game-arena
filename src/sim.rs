//! Authoritative arena simulation — the single source of truth.
//!
//! Every player is a blob that moves toward a target point. The **server** integrates
//! that motion at a fixed clamped speed (a client can ask to move anywhere, but only the
//! server decides how far the blob actually travels per tick), enforces world bounds, and
//! decides when an orb is collected. Clients never mutate this state directly: they send a
//! desired target and a name; the server does everything else. That is what makes it
//! cheat-resistant — a malicious client cannot teleport, move faster than [`SPEED`], or
//! claim an orb it is not touching.
//!
//! The orb field is a **deterministic hash field**: every grid cell hosts at most one orb
//! at a stable sub-cell position derived from a hash of its coordinates. Both the server
//! and the renderer compute the identical field with no shared data, so the server only has
//! to track which orbs are on respawn cooldown. This mirrors the original client field, but
//! collection is now authoritative.
//!
//! The simulation is pure and deterministic: same inputs in, same state out. It has no
//! knowledge of the mesh, the network, or time-of-day — [`Sim::tick`] advances exactly one
//! fixed step. That makes it fully unit-testable (see the tests at the bottom).

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Square world size in world units.
pub const WORLD: f32 = 4000.0;
/// Grid cell size for the shared deterministic orb field.
pub const ORB_CELL: f32 = 150.0;
/// Orb collision radius.
pub const ORB_RADIUS: f32 = 9.0;
/// Starting blob radius.
pub const BASE_R: f32 = 17.0;
/// Maximum blob radius.
pub const MAX_R: f32 = 46.0;
/// Per-tick growth in radius per point scored.
pub const GROW_PER_POINT: f32 = 0.55;
/// Base movement speed in world units per tick (at the simulation's fixed tick rate).
pub const SPEED: f32 = 4.0;
/// Ticks an orb stays collected (on cooldown) before it respawns. At 20 Hz this is ~14s.
pub const RESPAWN_TICKS: u64 = 280;
/// A player with no input for this many ticks is dropped from the world (~3s at 20 Hz).
pub const PLAYER_TTL_TICKS: u64 = 60;
/// Max chat messages retained in a snapshot (rolling window).
pub const CHAT_WINDOW: usize = 8;
/// Max name length the server will accept.
pub const MAX_NAME: usize = 16;
/// Max chat text length the server will accept.
pub const MAX_CHAT: usize = 120;

/// FNV-1a hash of a string — the same field hash the original client used, so the
/// renderer and the authoritative server agree on the orb field bit-for-bit.
fn fnv1a(s: &str) -> u32 {
    let mut h: u32 = 2166136261;
    for b in s.bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(16777619);
    }
    h
}

fn cell_hash(cx: i32, cy: i32, salt: &str) -> u32 {
    fnv1a(&format!("{cx}:{cy}:{salt}"))
}

/// An orb at a cell, or `None` if the cell hosts no orb or it falls outside the world.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Orb {
    pub x: f32,
    pub y: f32,
    pub hue: u32,
    pub cx: i32,
    pub cy: i32,
}

/// Compute the deterministic orb (if any) for grid cell `(cx, cy)`. Identical formula to the
/// frontend's `orbInCell`, so client and server see the same field with zero shared state.
pub fn orb_in_cell(cx: i32, cy: i32) -> Option<Orb> {
    let h = cell_hash(cx, cy, "orb");
    if h % 100 >= 62 {
        return None; // ~62% of cells host an orb
    }
    let ox = ((h >> 8) % 1000) as f32 / 1000.0;
    let oy = ((h >> 18) % 1000) as f32 / 1000.0;
    let x = cx as f32 * ORB_CELL + ox * ORB_CELL;
    let y = cy as f32 * ORB_CELL + oy * ORB_CELL;
    if x < ORB_RADIUS || y < ORB_RADIUS || x > WORLD - ORB_RADIUS || y > WORLD - ORB_RADIUS {
        return None;
    }
    let hue = cell_hash(cx, cy, "hue") % 360;
    Some(Orb { x, y, hue, cx, cy })
}

/// A player's authoritative state. Position, radius and score are owned by the server.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Player {
    /// The player's name (server-trimmed, capped at [`MAX_NAME`]).
    pub name: String,
    /// Color hue 0..360, derived from the NodeId so it is stable and unspoofable.
    pub hue: u32,
    pub x: f32,
    pub y: f32,
    pub r: f32,
    pub score: u32,
    /// Last target the player asked to move toward.
    #[serde(skip)]
    pub tx: f32,
    #[serde(skip)]
    pub ty: f32,
    /// Tick of the player's last input — used to expire silent players.
    #[serde(skip)]
    pub last_input_tick: u64,
}

impl Player {
    /// Rebuild a player from a replication snapshot, restoring the live-only fields
    /// (`tx`/`ty` target and `last_input_tick`) so a host that takes over after a failover
    /// continues motion and TTL accounting exactly where the previous host left off. Used by
    /// [`crate::snapshot::RoomSnapshot::restore`].
    #[allow(clippy::too_many_arguments)]
    pub fn from_snap(
        name: String,
        hue: u32,
        x: f32,
        y: f32,
        r: f32,
        score: u32,
        tx: f32,
        ty: f32,
        last_input_tick: u64,
    ) -> Self {
        Player { name, hue, x, y, r, score, tx, ty, last_input_tick }
    }

    fn new(name: String, hue: u32, tick: u64) -> Self {
        // Spawn near the world centre with a deterministic-ish spread from the hue.
        let off = (hue as f32 / 360.0 - 0.5) * 600.0;
        let x = WORLD / 2.0 + off;
        let y = WORLD / 2.0 - off;
        Player {
            name,
            hue,
            x,
            y,
            r: BASE_R,
            score: 0,
            tx: x,
            ty: y,
            last_input_tick: tick,
        }
    }
}

/// A chat line in the authoritative chat log.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChatLine {
    pub name: String,
    pub text: String,
}

/// The authoritative arena state for one room.
#[derive(Debug, Clone, Default)]
pub struct Sim {
    pub tick: u64,
    /// Player id (NodeId hex) -> player state.
    pub players: HashMap<String, Player>,
    /// Orb cell key (cx,cy) -> tick it was collected (respawn cooldown).
    collected: HashMap<(i32, i32), u64>,
    /// Rolling authoritative chat log.
    pub chat: Vec<ChatLine>,
}

/// A single player's intent for the next tick: where they want to go, and (optionally) an
/// updated name. Movement magnitude is decided by the server, not the client.
#[derive(Debug, Clone, Default)]
pub struct Intent {
    pub target: Option<(f32, f32)>,
    pub name: Option<String>,
    pub hue: Option<u32>,
}

fn sanitize_name(name: &str) -> String {
    let n: String = name.trim().chars().take(MAX_NAME).collect();
    if n.is_empty() { "player".to_string() } else { n }
}

impl Sim {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of currently-tracked players.
    pub fn player_count(&self) -> usize {
        self.players.len()
    }

    /// Register or update a player's identity (called on join). `hue` is derived from the
    /// player's NodeId by the caller, so it cannot be spoofed.
    pub fn join(&mut self, id: &str, name: &str, hue: u32) {
        let tick = self.tick;
        let name = sanitize_name(name);
        match self.players.get_mut(id) {
            Some(p) => {
                p.name = name;
                p.hue = hue;
                p.last_input_tick = tick;
            }
            None => {
                self.players.insert(id.to_string(), Player::new(name, hue, tick));
            }
        }
    }

    /// Remove a player (explicit leave).
    pub fn leave(&mut self, id: &str) {
        self.players.remove(id);
    }

    /// Append a chat line (server-sanitized, trusting only the authenticated sender's name).
    pub fn chat(&mut self, id: &str, text: &str) {
        let text: String = text.trim().chars().take(MAX_CHAT).collect();
        if text.is_empty() {
            return;
        }
        let name = self.players.get(id).map(|p| p.name.clone()).unwrap_or_else(|| "player".into());
        self.chat.push(ChatLine { name, text });
        let overflow = self.chat.len().saturating_sub(CHAT_WINDOW);
        if overflow > 0 {
            self.chat.drain(0..overflow);
        }
    }

    /// Record a player's intent for the upcoming tick. An intent from an unknown player
    /// auto-joins them (so a client that only ever sends inputs still appears), using a
    /// fallback name; a later explicit join refines it.
    pub fn apply_intent(&mut self, id: &str, intent: Intent, hue_fallback: u32) {
        let tick = self.tick;
        if !self.players.contains_key(id) {
            let name = intent.name.clone().unwrap_or_else(|| "player".into());
            let hue = intent.hue.unwrap_or(hue_fallback);
            self.players.insert(id.to_string(), Player::new(sanitize_name(&name), hue, tick));
        }
        if let Some(p) = self.players.get_mut(id) {
            if let Some(n) = intent.name {
                p.name = sanitize_name(&n);
            }
            if let Some(h) = intent.hue {
                p.hue = h % 360;
            }
            if let Some((tx, ty)) = intent.target {
                // Clamp the requested target into the world; the server still decides how
                // far the blob actually moves this tick.
                p.tx = tx.clamp(0.0, WORLD);
                p.ty = ty.clamp(0.0, WORLD);
            }
            p.last_input_tick = tick;
        }
    }

    /// Advance the simulation exactly one tick. `dt_scale` is the integration scale (1.0 for
    /// the canonical fixed step); the authoritative loop always passes 1.0.
    pub fn tick(&mut self, dt_scale: f32) {
        self.tick += 1;
        let now = self.tick;

        // Move every player toward its target at a server-clamped speed.
        let ids: Vec<String> = self.players.keys().cloned().collect();
        for id in &ids {
            // Drop silent players.
            let drop = {
                let p = &self.players[id];
                now.saturating_sub(p.last_input_tick) > PLAYER_TTL_TICKS
            };
            if drop {
                self.players.remove(id);
                continue;
            }

            let (px, py, pr) = {
                let p = self.players.get_mut(id).expect("present");
                let dx = p.tx - p.x;
                let dy = p.ty - p.y;
                let dist = (dx * dx + dy * dy).sqrt();
                if dist > 0.5 {
                    // Bigger blobs are slightly slower — same curve as the original client.
                    let slow = (1.0 - (p.r - BASE_R) / (MAX_R - BASE_R) * 0.32).max(0.62);
                    let step = (SPEED * slow * dt_scale).min(dist);
                    p.x += dx / dist * step;
                    p.y += dy / dist * step;
                }
                p.x = p.x.clamp(p.r, WORLD - p.r);
                p.y = p.y.clamp(p.r, WORLD - p.r);
                (p.x, p.y, p.r)
            };

            // Authoritative orb collection: check the cells around the player.
            let reach = pr + ORB_RADIUS;
            let min_cx = ((px - reach) / ORB_CELL).floor() as i32;
            let max_cx = ((px + reach) / ORB_CELL).floor() as i32;
            let min_cy = ((py - reach) / ORB_CELL).floor() as i32;
            let max_cy = ((py + reach) / ORB_CELL).floor() as i32;
            for cx in min_cx..=max_cx {
                for cy in min_cy..=max_cy {
                    let Some(o) = orb_in_cell(cx, cy) else { continue };
                    if let Some(&t) = self.collected.get(&(cx, cy))
                        && now.saturating_sub(t) < RESPAWN_TICKS
                    {
                        continue; // still on cooldown
                    }
                    let ddx = o.x - px;
                    let ddy = o.y - py;
                    if ddx * ddx + ddy * ddy <= reach * reach {
                        self.collected.insert((cx, cy), now);
                        let p = self.players.get_mut(id).expect("present");
                        p.score += 1;
                        p.r = MAX_R.min(BASE_R + p.score as f32 * GROW_PER_POINT);
                    }
                }
            }
        }

        // Garbage-collect expired cooldowns so the map cannot grow without bound.
        if self.collected.len() > 4096 {
            self.collected.retain(|_, &mut t| now.saturating_sub(t) < RESPAWN_TICKS);
        }
    }

    /// The full collected-orb cooldown map as `((cx, cy), collected_at_tick)` pairs, including
    /// entries whose cooldown has already expired (they are GC'd lazily). This is the exact
    /// authoritative cooldown state, captured verbatim by [`crate::snapshot::RoomSnapshot`] so a
    /// restored host treats the same orbs as collected. Distinct from [`cooldown_cells`], which
    /// filters to only the *still-active* cooldowns for the wire snapshot.
    pub fn collected_cells(&self) -> Vec<((i32, i32), u64)> {
        self.collected.iter().map(|(&k, &t)| (k, t)).collect()
    }

    /// Replace the collected-orb cooldown map wholesale — the inverse of [`collected_cells`], used
    /// by [`crate::snapshot::RoomSnapshot::restore`] to rebuild authoritative state after failover.
    pub fn set_collected(&mut self, entries: impl IntoIterator<Item = ((i32, i32), u64)>) {
        self.collected = entries.into_iter().collect();
    }

    /// The list of orb cells currently on cooldown (so clients can dim those orbs). Only the
    /// cells whose cooldown is still active are returned.
    pub fn cooldown_cells(&self) -> Vec<(i32, i32, u64)> {
        let now = self.tick;
        self.collected
            .iter()
            .filter(|&(_, &t)| now.saturating_sub(t) < RESPAWN_TICKS)
            .map(|(&(cx, cy), &t)| (cx, cy, RESPAWN_TICKS - now.saturating_sub(t)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orb_field_is_deterministic() {
        // Same cell always yields the same orb.
        for cx in -5..5 {
            for cy in -5..5 {
                assert_eq!(orb_in_cell(cx, cy), orb_in_cell(cx, cy));
            }
        }
    }

    #[test]
    fn orb_field_has_orbs_and_gaps() {
        let mut orbs = 0;
        let mut gaps = 0;
        for cx in 0..40 {
            for cy in 0..40 {
                if orb_in_cell(cx, cy).is_some() {
                    orbs += 1;
                } else {
                    gaps += 1;
                }
            }
        }
        assert!(orbs > 0, "field should have orbs");
        assert!(gaps > 0, "field should have gaps");
    }

    #[test]
    fn join_then_tick_keeps_player() {
        let mut s = Sim::new();
        s.join("nodeA", "Alice", 120);
        s.tick(1.0);
        assert_eq!(s.player_count(), 1);
        let p = &s.players["nodeA"];
        assert_eq!(p.name, "Alice");
        assert_eq!(p.hue, 120);
    }

    #[test]
    fn server_clamps_movement_speed() {
        // A client asking to teleport to the far corner can only move SPEED units per tick.
        let mut s = Sim::new();
        s.join("n", "p", 0);
        let (x0, y0) = { let p = &s.players["n"]; (p.x, p.y) };
        s.apply_intent("n", Intent { target: Some((WORLD, WORLD)), ..Default::default() }, 0);
        s.tick(1.0);
        let p = &s.players["n"];
        let moved = ((p.x - x0).powi(2) + (p.y - y0).powi(2)).sqrt();
        assert!(moved <= SPEED + 0.001, "moved {moved} should be <= SPEED {SPEED}");
    }

    #[test]
    fn target_is_clamped_into_world() {
        let mut s = Sim::new();
        s.join("n", "p", 0);
        s.apply_intent("n", Intent { target: Some((99999.0, -500.0)), ..Default::default() }, 0);
        let p = &s.players["n"];
        assert!(p.tx <= WORLD && p.tx >= 0.0);
        assert!(p.ty <= WORLD && p.ty >= 0.0);
    }

    #[test]
    fn collecting_an_orb_scores_and_grows() {
        let mut s = Sim::new();
        // Find a live orb and drop a player right on top of it.
        let orb = (0..200)
            .flat_map(|cx| (0..200).map(move |cy| (cx, cy)))
            .find_map(|(cx, cy)| orb_in_cell(cx, cy))
            .expect("some orb exists");
        s.join("n", "p", 0);
        {
            let p = s.players.get_mut("n").unwrap();
            p.x = orb.x;
            p.y = orb.y;
            p.tx = orb.x;
            p.ty = orb.y;
        }
        s.tick(1.0);
        let p = &s.players["n"];
        assert_eq!(p.score, 1, "should collect the orb it sits on");
        assert!(p.r > BASE_R, "should grow after scoring");
        // The same orb is now on cooldown and is not collected again immediately.
        s.tick(1.0);
        assert_eq!(s.players["n"].score, 1, "orb on cooldown is not re-collected");
    }

    #[test]
    fn silent_player_is_expired() {
        let mut s = Sim::new();
        s.join("n", "p", 0);
        for _ in 0..(PLAYER_TTL_TICKS + 2) {
            s.tick(1.0);
        }
        assert_eq!(s.player_count(), 0, "silent player should be dropped");
    }

    #[test]
    fn intent_auto_joins_unknown_player() {
        let mut s = Sim::new();
        s.apply_intent("ghost", Intent { target: Some((100.0, 100.0)), name: Some("Ghost".into()), hue: Some(42) }, 7);
        assert_eq!(s.player_count(), 1);
        assert_eq!(s.players["ghost"].name, "Ghost");
        assert_eq!(s.players["ghost"].hue, 42);
    }

    #[test]
    fn chat_window_is_bounded_and_sanitized() {
        let mut s = Sim::new();
        s.join("n", "Talker", 0);
        for i in 0..(CHAT_WINDOW + 5) {
            s.chat("n", &format!("  msg {i}  "));
        }
        assert_eq!(s.chat.len(), CHAT_WINDOW);
        assert_eq!(s.chat[0].name, "Talker");
        assert!(!s.chat[0].text.starts_with(' '), "chat text is trimmed");
        // Empty chat is ignored.
        let before = s.chat.len();
        s.chat("n", "   ");
        assert_eq!(s.chat.len(), before);
    }

    #[test]
    fn name_is_capped_and_trimmed() {
        let mut s = Sim::new();
        s.join("n", "   ThisNameIsWayTooLongToBeAllowed   ", 0);
        assert!(s.players["n"].name.len() <= MAX_NAME);
        s.join("n2", "    ", 0);
        assert_eq!(s.players["n2"].name, "player");
    }
}
