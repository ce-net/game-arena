//! Placement — **distribution** and **latency optimization** for arena rooms.
//!
//! A room's authoritative simulation does not have to run on the node a player happens to be
//! using. The whole point of CE as a "global supercomputer" is that the authoritative cell runs on
//! the *best* node for it. This module is the pure decision layer that picks where:
//!
//! * **Sharding (concurrency):** [`shard_for`] maps a room name to a host with a
//!   **rendezvous hash** (a.k.a. highest-random-weight, HRW). Every node computes the same winner
//!   for a given `(room, candidate-set)` with no coordinator, so the rooms of a busy arena spread
//!   evenly across the mesh and rebalance minimally when a node joins or leaves — the substrate for
//!   running *many independent room cells at once*.
//!
//! * **Latency-aware placement:** when several hosts are capable of a room, [`best_host`] prefers
//!   the **lowest-latency** one, folding the node's measured latency graph
//!   ([`ce_rs::CeClient::netgraph`]) and the capacity atlas ([`ce_rs::CeClient::atlas`]) into a
//!   single score. A player, symmetrically, uses [`nearest_host`] to pick the room host closest to
//!   *them*.
//!
//! Everything here is **pure** (no mesh I/O) so the host-selection math is unit-tested without a
//! running node. The thin I/O that gathers the atlas/netgraph and calls `mesh_deploy` lives in
//! [`crate::director`].

use std::collections::HashMap;

/// FNV-1a over bytes — the same hash family the sim's orb field and the room hue use, so the whole
/// crate hashes consistently. 64-bit here for a wide rendezvous-weight space.
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// The rendezvous weight of placing `room` on `node_id`: a hash of the pair. The node with the
/// highest weight owns the room. Mixing the two hashes (rather than concatenating strings) keeps it
/// cheap and avoids a per-call allocation.
pub fn rendezvous_weight(room: &str, node_id: &str) -> u64 {
    let a = fnv1a64(room.as_bytes());
    let b = fnv1a64(node_id.as_bytes());
    // A simple, well-mixed combiner (xor then multiply-mix), so weights are well distributed and a
    // node id that is "close" to another in bytes does not produce a close weight.
    let mut h = a ^ b.wrapping_mul(0x9e3779b97f4a7c15);
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h
}

/// Rendezvous-hash shard assignment: of `candidates`, return the node id that should host `room`.
/// Deterministic and coordinator-free — every node computes the same answer for the same candidate
/// set, so rooms shard evenly and only `~1/N` of rooms move when the set changes by one node.
/// Returns `None` only if `candidates` is empty.
pub fn shard_for<'a>(room: &str, candidates: &'a [String]) -> Option<&'a str> {
    candidates
        .iter()
        .max_by_key(|c| rendezvous_weight(room, c))
        .map(String::as_str)
}

/// A candidate host with the inputs that decide placement: how capable it is and how far away.
#[derive(Debug, Clone, PartialEq)]
pub struct HostCandidate {
    pub node_id: String,
    /// Free CPU cores the node advertises (capacity).
    pub cpu_cores: u32,
    /// Memory the node advertises, MB (capacity).
    pub mem_mb: u32,
    /// Jobs already running on the node (load — fewer is better).
    pub running_jobs: u32,
    /// Round-trip latency to the node in milliseconds, if the local node has a measurement for it.
    /// `None` means "unknown" and is scored as a moderate penalty rather than excluded.
    pub rtt_ms: Option<f64>,
    /// True if the node advertises that it can host an arena cell (a capability self-tag).
    pub can_host: bool,
}

impl HostCandidate {
    /// Minimum capacity to host a room cell: at least one core and a little memory.
    pub fn is_capable(&self, min_cores: u32, min_mem_mb: u32) -> bool {
        self.can_host && self.cpu_cores >= min_cores && self.mem_mb >= min_mem_mb
    }

    /// A single placement score — **higher is better**. Lower latency dominates (it is what players
    /// feel), then spare capacity, then lighter load. Unknown latency is treated as a fixed
    /// middling RTT so an un-probed-but-capable node is still usable, just not preferred over a
    /// measured-close one.
    pub fn score(&self) -> f64 {
        let rtt = self.rtt_ms.unwrap_or(120.0).max(0.0);
        // 1000/(40+rtt): 0ms -> 25, 60ms -> 10, 200ms -> ~4. Latency is the headline term.
        let latency = 1000.0 / (40.0 + rtt);
        // Spare capacity and idleness are gentle multipliers so they break ties between
        // similar-latency hosts without ever letting a far node win on raw core count.
        let capacity = 1.0 + (self.cpu_cores as f64).min(32.0) / 32.0;
        let idle = 1.0 / (1.0 + self.running_jobs as f64 * 0.25);
        latency * capacity * idle
    }
}

/// Pick the best host to **place** a room's authoritative cell on: among capable candidates, the
/// highest [`HostCandidate::score`] (latency-first). Ties — including the all-equal case — are
/// broken by the lexicographically smallest node id, so the choice is deterministic and every node
/// agrees. Returns `None` if no candidate is capable.
pub fn best_host(candidates: &[HostCandidate], min_cores: u32, min_mem_mb: u32) -> Option<&HostCandidate> {
    candidates
        .iter()
        .filter(|c| c.is_capable(min_cores, min_mem_mb))
        .max_by(|a, b| {
            a.score()
                .total_cmp(&b.score())
                // Tie-break: smaller node id wins, so flip the cmp (max_by keeps the greater).
                .then_with(|| b.node_id.cmp(&a.node_id))
        })
}

/// A client's view: pick the **nearest** room host to render from, given the set of node ids
/// currently advertising the room and the client's measured latency to each. The closest measured
/// host wins; hosts with no measurement are considered only if nothing is measured (then the
/// lexicographically smallest, for determinism). Returns `None` if `hosts` is empty.
pub fn nearest_host<'a>(hosts: &'a [String], rtt: &HashMap<String, f64>) -> Option<&'a str> {
    if hosts.is_empty() {
        return None;
    }
    // Prefer measured hosts by ascending RTT; fall back to the smallest id among unmeasured.
    let measured = hosts
        .iter()
        .filter_map(|h| rtt.get(h).map(|r| (h, *r)))
        .min_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)));
    if let Some((h, _)) = measured {
        return Some(h.as_str());
    }
    hosts.iter().min().map(String::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(id: &str, cores: u32, mem: u32, jobs: u32, rtt: Option<f64>, host: bool) -> HostCandidate {
        HostCandidate { node_id: id.into(), cpu_cores: cores, mem_mb: mem, running_jobs: jobs, rtt_ms: rtt, can_host: host }
    }

    #[test]
    fn rendezvous_is_deterministic_and_id_sensitive() {
        assert_eq!(rendezvous_weight("eu1", "nodeA"), rendezvous_weight("eu1", "nodeA"));
        assert_ne!(rendezvous_weight("eu1", "nodeA"), rendezvous_weight("eu1", "nodeB"));
        assert_ne!(rendezvous_weight("eu1", "nodeA"), rendezvous_weight("us1", "nodeA"));
    }

    #[test]
    fn shard_picks_a_stable_winner() {
        let nodes: Vec<String> = ["a", "b", "c", "d", "e"].iter().map(|s| s.to_string()).collect();
        let w1 = shard_for("room-x", &nodes).unwrap().to_string();
        // Same inputs -> same winner.
        assert_eq!(shard_for("room-x", &nodes), Some(w1.as_str()));
        // Empty set -> no winner.
        assert_eq!(shard_for("room-x", &[]), None);
    }

    #[test]
    fn shard_spreads_rooms_across_nodes() {
        // Many rooms over a handful of nodes should use more than one node (no single hot host),
        // which is the concurrency story: independent room cells distributed across the mesh.
        let nodes: Vec<String> = (0..6).map(|i| format!("node{i}")).collect();
        let mut used = std::collections::HashSet::new();
        for r in 0..200 {
            used.insert(shard_for(&format!("room{r}"), &nodes).unwrap().to_string());
        }
        assert!(used.len() >= 4, "rooms should spread across most nodes, used {}", used.len());
    }

    #[test]
    fn shard_is_minimally_disruptive_on_node_removal() {
        // Removing one node should only reassign the rooms that lived on it (HRW's whole point):
        // far fewer than a naive modulo hash, which reshuffles almost everything.
        let full: Vec<String> = (0..8).map(|i| format!("n{i}")).collect();
        let removed = "n3";
        let reduced: Vec<String> = full.iter().filter(|n| *n != removed).cloned().collect();
        let mut moved = 0;
        let total = 400;
        for r in 0..total {
            let room = format!("g{r}");
            let before = shard_for(&room, &full).unwrap().to_string();
            let after = shard_for(&room, &reduced).unwrap().to_string();
            if before != after {
                moved += 1;
                // Anything that moved must have previously been on the removed node.
                assert_eq!(before, removed, "only rooms on the removed node should move");
            }
        }
        // ~1/8 of rooms moved, not most of them.
        assert!(moved < total / 3, "HRW should move ~1/N rooms, moved {moved}/{total}");
    }

    #[test]
    fn best_host_prefers_low_latency_capable_node() {
        let cands = vec![
            cand("fardc", 32, 64000, 0, Some(220.0), true), // huge but far
            cand("nearby", 4, 8000, 1, Some(15.0), true),   // small but close
            cand("tiny", 1, 256, 0, Some(10.0), true),      // close but under-capacity
        ];
        // tiny lacks memory for our min; between fardc and nearby, latency wins -> nearby.
        let best = best_host(&cands, 2, 1000).unwrap();
        assert_eq!(best.node_id, "nearby");
    }

    #[test]
    fn best_host_excludes_incapable_and_non_hosts() {
        let cands = vec![
            cand("nothost", 32, 64000, 0, Some(5.0), false), // closest+biggest but won't host
            cand("ok", 2, 2000, 0, Some(80.0), true),
        ];
        assert_eq!(best_host(&cands, 2, 1000).unwrap().node_id, "ok");
        // Nobody capable -> None.
        let none = vec![cand("x", 1, 100, 0, Some(1.0), true)];
        assert!(best_host(&none, 4, 8000).is_none());
    }

    #[test]
    fn best_host_tie_breaks_deterministically() {
        // Two identical-score hosts -> the smaller id wins, every time.
        let cands = vec![
            cand("zzz", 4, 4000, 0, Some(50.0), true),
            cand("aaa", 4, 4000, 0, Some(50.0), true),
        ];
        assert_eq!(best_host(&cands, 1, 1000).unwrap().node_id, "aaa");
    }

    #[test]
    fn unknown_latency_is_usable_but_not_preferred() {
        let cands = vec![
            cand("measured", 4, 4000, 0, Some(30.0), true),
            cand("unknown", 4, 4000, 0, None, true),
        ];
        assert_eq!(best_host(&cands, 1, 1000).unwrap().node_id, "measured");
        // But an unknown-latency host is still chosen when it is the only capable one.
        let only = vec![cand("unknown", 4, 4000, 0, None, true)];
        assert_eq!(best_host(&only, 1, 1000).unwrap().node_id, "unknown");
    }

    #[test]
    fn nearest_host_picks_closest_measured() {
        let hosts: Vec<String> = ["h1", "h2", "h3"].iter().map(|s| s.to_string()).collect();
        let mut rtt = HashMap::new();
        rtt.insert("h1".to_string(), 90.0);
        rtt.insert("h2".to_string(), 12.0);
        rtt.insert("h3".to_string(), 45.0);
        assert_eq!(nearest_host(&hosts, &rtt), Some("h2"));
    }

    #[test]
    fn nearest_host_falls_back_when_unmeasured() {
        let hosts: Vec<String> = ["zeta", "alpha"].iter().map(|s| s.to_string()).collect();
        let rtt = HashMap::new();
        // No measurements -> deterministic smallest id.
        assert_eq!(nearest_host(&hosts, &rtt), Some("alpha"));
        assert_eq!(nearest_host(&[], &rtt), None);
    }
}
