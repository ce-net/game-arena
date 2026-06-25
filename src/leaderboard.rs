//! Consensus — a **tamper-proof leaderboard** anchored to the PoW chain.
//!
//! Scores are simulated authoritatively, but "authoritative" only means *the host can't be
//! cheated by a client*. It does not stop a dishonest **host** from rewriting history, nor give a
//! third party a way to verify a final score. CRDTs can't fix this: a Merged/RMap converges, but
//! any writer can fabricate an entry and there is no single agreed truth. That is exactly the gap
//! [CE's PoW chain] fills — global uniqueness and tamper-evidence.
//!
//! The mechanism is a **content-addressed, beacon-anchored commitment**:
//!
//! 1. Reduce the room's final standings to a canonical, deterministic [`Leaderboard`].
//! 2. Serialize it; its CID (sha256, via [`ce_rs::CeClient::put_object`]) *is* a tamper-evident
//!    fingerprint — change one score and the CID changes.
//! 3. Bind that CID to the current **PoW beacon** ([`ce_rs::CeClient::beacon`] — the tip height +
//!    hash, globally agreed and unpredictable) to form a [`Commitment`]. The beacon proves *when*
//!    (against which global chain state) the standings were sealed; the CID proves *what*.
//!
//! A [`Commitment`] is then published on the room's `seal` topic. Anyone can re-fetch the object by
//! CID, recompute the digest, and check the height/hash against the chain — so a final score is
//! **verifiable by a stranger and unforgeable by the host** (a host that edits a sealed board
//! produces a different CID, breaking the published commitment). This is the property a leaderboard
//! genuinely needs and a CRDT provably cannot give.
//!
//! Pure and unit-tested end to end; the thin I/O (put_object / beacon / publish) is in
//! [`crate::director`].

use serde::{Deserialize, Serialize};

/// One canonical standing in a sealed leaderboard. Quantized/owned values only, so the encoding is
/// byte-stable across hosts and the CID is reproducible.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Standing {
    /// Player NodeId (hex) — the authenticated identity, the unit of one-per-identity uniqueness.
    pub id: String,
    pub name: String,
    pub score: u32,
}

/// A canonical, deterministically-ordered snapshot of a room's standings, ready to be sealed. Built
/// with [`Leaderboard::from_scores`] so two honest hosts of the same standings produce the
/// **identical** bytes (hence the identical CID) regardless of internal map order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Leaderboard {
    /// Room id this board is for (part of the committed bytes, so a commitment is room-scoped).
    pub room: String,
    /// Authoritative tick at which the standings were taken.
    pub tick: u64,
    /// Standings, ordered by score desc then id asc — the canonical order.
    pub standings: Vec<Standing>,
}

impl Leaderboard {
    /// Build a canonical board from arbitrary `(id, name, score)` rows. Ordering is total and
    /// deterministic: score descending, then NodeId ascending. This is what makes the serialized
    /// bytes — and thus the CID commitment — reproducible by any honest party.
    pub fn from_scores(room: &str, tick: u64, rows: impl IntoIterator<Item = (String, String, u32)>) -> Self {
        let mut standings: Vec<Standing> =
            rows.into_iter().map(|(id, name, score)| Standing { id, name, score }).collect();
        standings.sort_by(|a, b| b.score.cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
        Leaderboard { room: room.to_string(), tick, standings }
    }

    /// Canonical bytes to store as a content-addressed object. JSON of the already-canonical
    /// struct: deterministic because field order is fixed and `standings` is pre-sorted.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Decode bytes produced by [`encode`](Self::encode).
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// A short, stable digest of the standings for display and cross-checking (FNV-1a/64 over the
    /// canonical bytes). The *CID* is the cryptographic commitment; this digest is a cheap human
    /// fingerprint that two parties can compare without fetching the whole object.
    pub fn digest(&self) -> u64 {
        let bytes = self.encode().unwrap_or_default();
        let mut h: u64 = 0xcbf29ce484222325;
        for b in &bytes {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }

    /// The champion (top standing), if any.
    pub fn champion(&self) -> Option<&Standing> {
        self.standings.first()
    }
}

/// A leaderboard **sealed against the PoW chain**: the object CID of the canonical board, bound to
/// the chain tip it was sealed at. Published so anyone can verify a final score.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Commitment {
    /// Constant tag so the frontend can switch on it.
    #[serde(rename = "t")]
    pub t: CommitTag,
    /// Room the commitment is for.
    pub room: String,
    /// Authoritative tick sealed.
    pub tick: u64,
    /// Content id (sha256) of the canonical [`Leaderboard`] bytes — the tamper-evident fingerprint.
    pub cid: String,
    /// Cheap FNV digest of the same bytes (for display / quick mismatch detection).
    pub digest: u64,
    /// PoW chain tip height the board was sealed at (the global ordering anchor).
    pub height: u64,
    /// PoW tip block hash (64 hex) — proves *which* global chain state sealed it.
    pub beacon_hash: String,
    /// Host NodeId that produced the seal (authenticated by the mesh on delivery).
    pub host: String,
}

/// The single commitment tag value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum CommitTag {
    #[serde(rename = "seal")]
    #[default]
    Seal,
}

impl Commitment {
    /// Seal `board` against a beacon `(height, hash)` and the object `cid` it was stored under.
    pub fn seal(board: &Leaderboard, cid: &str, height: u64, beacon_hash: &str, host: &str) -> Self {
        Commitment {
            t: CommitTag::Seal,
            room: board.room.clone(),
            tick: board.tick,
            cid: cid.to_string(),
            digest: board.digest(),
            height,
            beacon_hash: beacon_hash.to_string(),
            host: host.to_string(),
        }
    }

    /// Verify that `board` is the one this commitment seals: it must be byte-identical (same digest)
    /// to what was committed, and — when the verifier fetched it by `self.cid` — the bytes hash to
    /// that CID by construction of the content-addressed store. A mismatching digest means the host
    /// (or a relay) tampered with the standings after sealing.
    pub fn verifies(&self, board: &Leaderboard) -> bool {
        self.room == board.room && self.tick == board.tick && self.digest == board.digest()
    }

    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows() -> Vec<(String, String, u32)> {
        vec![
            ("nodeB".into(), "Bob".into(), 7),
            ("nodeA".into(), "Alice".into(), 12),
            ("nodeC".into(), "Cara".into(), 7),
        ]
    }

    #[test]
    fn board_is_canonically_ordered() {
        let lb = Leaderboard::from_scores("eu1", 100, rows());
        // 12 first; then the 7s tie-broken by id ascending: nodeB before nodeC.
        let order: Vec<&str> = lb.standings.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(order, vec!["nodeA", "nodeB", "nodeC"]);
        assert_eq!(lb.champion().unwrap().name, "Alice");
    }

    #[test]
    fn ordering_is_independent_of_input_order() {
        // The keystone: the same standings in any input order produce the SAME canonical bytes (and
        // therefore the same CID/commitment) — what makes the seal reproducible across honest hosts.
        let a = Leaderboard::from_scores("eu1", 100, rows());
        let mut shuffled = rows();
        shuffled.reverse();
        let b = Leaderboard::from_scores("eu1", 100, shuffled);
        assert_eq!(a, b);
        assert_eq!(a.encode().unwrap(), b.encode().unwrap());
        assert_eq!(a.digest(), b.digest());
    }

    #[test]
    fn encode_roundtrips() {
        let lb = Leaderboard::from_scores("g1", 5, rows());
        let bytes = lb.encode().unwrap();
        assert_eq!(Leaderboard::decode(&bytes).unwrap(), lb);
    }

    #[test]
    fn digest_changes_when_a_score_changes() {
        let honest = Leaderboard::from_scores("g1", 5, rows());
        let mut tampered_rows = rows();
        tampered_rows[0].2 = 999; // inflate Bob
        let tampered = Leaderboard::from_scores("g1", 5, tampered_rows);
        assert_ne!(honest.digest(), tampered.digest(), "any score edit must change the digest");
    }

    #[test]
    fn commitment_verifies_only_the_sealed_board() {
        let board = Leaderboard::from_scores("g1", 42, rows());
        let c = Commitment::seal(&board, "cid_abc", 1000, "ff".repeat(32).as_str(), "hostX");
        assert!(c.verifies(&board), "the exact sealed board verifies");
        assert_eq!(c.tick, 42);
        assert_eq!(c.height, 1000);

        // A board with one score changed does NOT verify against the commitment — tamper detected.
        let mut bad_rows = rows();
        bad_rows[1].2 += 1;
        let tampered = Leaderboard::from_scores("g1", 42, bad_rows);
        assert!(!c.verifies(&tampered));

        // A board for a different tick/room also fails.
        let other_tick = Leaderboard::from_scores("g1", 43, rows());
        assert!(!c.verifies(&other_tick));
        let other_room = Leaderboard::from_scores("g2", 42, rows());
        assert!(!c.verifies(&other_room));
    }

    #[test]
    fn commitment_roundtrips_and_tags() {
        let board = Leaderboard::from_scores("g1", 9, rows());
        let c = Commitment::seal(&board, "cidZ", 77, "ab".repeat(32).as_str(), "h");
        let bytes = c.encode().unwrap();
        assert_eq!(Commitment::decode(&bytes).unwrap(), c);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "seal", "frontend switches on t === 'seal'");
        assert_eq!(v["height"], 77);
    }

    #[test]
    fn empty_board_seals_and_has_no_champion() {
        let board = Leaderboard::from_scores("g1", 0, std::iter::empty());
        assert!(board.champion().is_none());
        let c = Commitment::seal(&board, "cid0", 1, "00".repeat(32).as_str(), "h");
        assert!(c.verifies(&board));
    }
}
