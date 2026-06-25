//! Director — the thin **mesh I/O** layer that turns the pure decision modules
//! ([`crate::placement`], [`crate::snapshot`], [`crate::leaderboard`]) into real CE SDK calls.
//!
//! Everything testable lives in those pure modules; this module is deliberately small and is the
//! one place that touches the network, so the showcase capabilities map to concrete `ce-rs` calls:
//!
//! | Showcase | What the director does | SDK call |
//! |---|---|---|
//! | **Distribution** | place a room's authoritative cell on a chosen node | [`CeClient::mesh_deploy`] |
//! | **Latency** | gather capacity + latency, score, pick the closest capable host | [`CeClient::atlas`], [`CeClient::netgraph`] |
//! | **Concurrency** | rendezvous-hash a room to a host so many rooms spread across the mesh | (pure: [`crate::placement::shard_for`]) |
//! | **Replication** | snapshot authoritative state to a content-addressed object, advertise its CID | [`CeClient::put_object`], [`CeClient::advertise_service`] |
//! | **Consensus** | seal the leaderboard's CID against the PoW beacon, broadcast the commitment | [`CeClient::put_object`], [`CeClient::beacon`], [`CeClient::publish`] |
//!
//! These functions are `async` and hit the local node, so they are not unit-tested here (the
//! deterministic logic they wrap is). Failures are returned to the caller, which logs and continues
//! — a transient mesh hiccup must never take a room down.

use anyhow::{Context, Result};
use ce_rs::{Amount, BidSpec, CeClient};
use std::collections::HashMap;

use crate::leaderboard::{Commitment, Leaderboard};
use crate::placement::{best_host, nearest_host, shard_for, HostCandidate};
use crate::room::topics;
use crate::sim::Sim;
use crate::snapshot::RoomSnapshot;

/// Minimum capacity the director requires of a host before it will place a room cell there.
pub const MIN_CORES: u32 = 1;
/// Minimum memory (MB) the director requires of a host before placing a room cell.
pub const MIN_MEM_MB: u32 = 128;

/// Build the [`HostCandidate`] set from the live node view: the capacity atlas (cores/mem/load and
/// the `arena` self-tag that signals "I can host a room cell") joined with the latency graph (RTT
/// per peer). This is the **latency + distribution** input — `best_host`/`nearest_host`/`shard_for`
/// all consume what this returns.
///
/// The atlas is keyed by NodeId and the netgraph by libp2p PeerId; where a node also advertises its
/// id under a form the netgraph exposes, the RTT is attached, otherwise latency is left `None` (the
/// scorer treats unknown latency as a moderate penalty rather than excluding the host).
pub async fn gather_candidates(ce: &CeClient) -> Result<Vec<HostCandidate>> {
    let atlas = ce.atlas().await.context("atlas")?;
    // Latency graph: map any id we can to an RTT. Keyed by PeerId; we index by the raw string so an
    // atlas entry whose node_id matches a netgraph peer string picks up its measured RTT.
    let rtt: HashMap<String, f64> = match ce.netgraph().await {
        Ok(edges) => edges.into_iter().map(|e| (e.peer, e.rtt_ms)).collect(),
        Err(e) => {
            tracing::debug!(error = %e, "netgraph unavailable; placing without measured latency");
            HashMap::new()
        }
    };

    Ok(atlas
        .into_iter()
        .map(|a| HostCandidate {
            rtt_ms: rtt.get(&a.node_id).copied(),
            // A node advertises hostability with the `arena` capability self-tag; absent that we
            // still consider any general-purpose node capable (docker/linux), so a fresh mesh with
            // no arena-tagged nodes can still host.
            can_host: a.has_tag("arena") || a.has_tag("docker") || a.has_tag("linux") || a.tags.is_empty(),
            node_id: a.node_id,
            cpu_cores: a.cpu_cores,
            mem_mb: a.mem_mb,
            running_jobs: a.running_jobs,
        })
        .collect())
}

/// Decide where a room's authoritative cell **should** run, latency-first, over the live mesh.
/// Returns the chosen host NodeId, or `None` if no candidate is capable (the caller then hosts the
/// room locally as a fallback). This is the distribution+latency decision; [`deploy_room_cell`]
/// acts on it.
pub async fn choose_host(ce: &CeClient, _room: &str) -> Result<Option<String>> {
    let cands = gather_candidates(ce).await?;
    Ok(best_host(&cands, MIN_CORES, MIN_MEM_MB).map(|c| c.node_id.clone()))
}

/// Coordinator-free shard assignment: of the currently-capable hosts, which one owns `room` by
/// rendezvous hash. Every node computes the same answer, so a busy arena's rooms spread evenly
/// across the mesh with no scheduler (the **concurrency** story). Falls back to `None` if no host
/// is capable.
pub async fn shard_owner(ce: &CeClient, room: &str) -> Result<Option<String>> {
    let cands = gather_candidates(ce).await?;
    let ids: Vec<String> = cands
        .into_iter()
        .filter(|c| c.is_capable(MIN_CORES, MIN_MEM_MB))
        .map(|c| c.node_id)
        .collect();
    Ok(shard_for(room, &ids).map(|s| s.to_string()))
}

/// **Distribution:** place the arena cell that hosts `room` on `node_id` over the mesh
/// (`mesh_deploy`). The deployed cell runs `game-arena --room <room>` — the very binary this crate
/// builds — so the authoritative simulation runs on the chosen node, not on the client's machine.
///
/// `image` is the container image carrying the `game-arena` binary; `grant` is an optional CE
/// capability token authorizing the deploy on the target. Returns the host-assigned job id.
pub async fn deploy_room_cell(
    ce: &CeClient,
    node_id: &str,
    room: &str,
    image: &str,
    duration_secs: u64,
    bid: Amount,
    grant: Option<&str>,
) -> Result<String> {
    let spec = BidSpec {
        image: image.to_string(),
        cmd: vec!["game-arena".into(), "--room".into(), room.to_string()],
        cpu_cores: MIN_CORES,
        mem_mb: MIN_MEM_MB as u64,
        duration_secs,
        bid,
    };
    let job_id = ce
        .mesh_deploy(node_id, &spec, grant)
        .await
        .with_context(|| format!("mesh_deploy room {room} on {node_id}"))?;
    tracing::info!(room, node_id, job_id, "deployed authoritative arena cell on chosen host");
    Ok(job_id)
}

/// A client's latency-aware host pick: of the nodes currently advertising `room` in the DHT, the
/// **nearest** one to this client (lowest measured RTT). Returns `None` if nobody hosts the room.
pub async fn nearest_room_host(ce: &CeClient, room: &str) -> Result<Option<String>> {
    let hosts = ce.find_service(&topics::service(room)).await.context("find_service")?;
    if hosts.is_empty() {
        return Ok(None);
    }
    let rtt: HashMap<String, f64> = match ce.netgraph().await {
        Ok(edges) => edges.into_iter().map(|e| (e.peer, e.rtt_ms)).collect(),
        Err(_) => HashMap::new(),
    };
    Ok(nearest_host(&hosts, &rtt).map(|s| s.to_string()))
}

/// **Replication:** snapshot the authoritative `sim` to a content-addressed object and return its
/// CID. The CID is durable and verifiable; because objects are content-addressed and any node that
/// fetches one holds (caches) it, advertising the CID's service name lets standby hosts find and
/// pull the latest state — every holder is effectively a CDN edge for it.
///
/// After storing, this advertises the room's **snapshot service** so a recovering host can discover
/// who has a recent snapshot (`replication discovery`). Returns the snapshot CID.
pub async fn replicate_snapshot(ce: &CeClient, room: &str, sim: &Sim) -> Result<String> {
    let snap = RoomSnapshot::capture(sim);
    let bytes = snap.encode().context("encode snapshot")?;
    let cid = ce.put_object(&bytes).await.context("put_object snapshot")?;
    // Advertise that this node holds a recent snapshot for the room, so a standby host can discover
    // a replica to restore from. (Best-effort: a node without DHT just no-ops.)
    if let Err(e) = ce.advertise_service(&snapshot_service(room)).await {
        tracing::debug!(error = %e, room, "snapshot-service advertise failed (continuing)");
    }
    // Announce the new CID + tick on the room's snapshot topic so a recovering host listening there
    // learns the freshest replica to fetch without a central index. The CID is the failover handle.
    let ann = SnapshotAnnounce { cid: cid.clone(), tick: snap.tick };
    if let Ok(bytes) = serde_json::to_vec(&ann)
        && let Err(e) = ce.publish(&snapshot_topic(room), &bytes).await
    {
        tracing::debug!(error = %e, room, "snapshot CID announce failed (continuing)");
    }
    tracing::debug!(room, cid, tick = snap.tick, "replicated authoritative snapshot to blob store");
    Ok(cid)
}

/// Restore a room's [`Sim`] from a replicated snapshot object by CID — what a host that has just
/// taken over a room calls so play resumes from the last replicated state with at most one
/// snapshot-interval of loss, instead of an empty world.
pub async fn restore_snapshot(ce: &CeClient, cid: &str) -> Result<Sim> {
    let bytes = ce.get_object(cid).await.with_context(|| format!("get_object {cid}"))?;
    let snap = RoomSnapshot::decode(&bytes).context("decode snapshot")?;
    tracing::info!(cid, tick = snap.tick, players = snap.players.len(), "restored room from replicated snapshot");
    Ok(snap.restore())
}

/// The DHT service name under which holders of a room's latest replicated snapshot advertise, so a
/// recovering host can discover a replica to fetch. Distinct from the room's live-host service.
pub fn snapshot_service(room: &str) -> String {
    format!("{}/snap", topics::service(room))
}

/// The pubsub topic on which a host announces each freshly-replicated snapshot's CID, so a
/// recovering host can learn the newest replica to fetch without a central index.
pub fn snapshot_topic(room: &str) -> String {
    format!("{}/snap", topics::service(room))
}

/// An announcement that a fresh snapshot exists: its content id and the authoritative tick it
/// captures. Published on [`snapshot_topic`] after each [`replicate_snapshot`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SnapshotAnnounce {
    /// Content id of the [`RoomSnapshot`] object — fetch with [`restore_snapshot`].
    pub cid: String,
    /// Authoritative tick the snapshot captures (higher = fresher).
    pub tick: u64,
}

/// **Consensus:** seal the room's current standings against the PoW chain and broadcast the
/// commitment, so a final score is verifiable by a stranger and unforgeable by the host.
///
/// 1. Reduce the sim to a canonical [`Leaderboard`] (deterministic bytes -> reproducible CID).
/// 2. `put_object` the canonical bytes — the CID is a tamper-evident fingerprint of the standings.
/// 3. Bind that CID to the current PoW [`beacon`](CeClient::beacon) (tip height + hash) to form a
///    [`Commitment`], proving *what* was sealed and *against which global chain state*.
/// 4. Publish the commitment on the room's `seal` topic for clients to display and verify.
///
/// Returns the published commitment (also useful for tests/inspection).
pub async fn seal_leaderboard(ce: &CeClient, room: &str, sim: &Sim, host: &str) -> Result<Commitment> {
    let rows = sim
        .players
        .iter()
        .map(|(id, p)| (id.clone(), p.name.clone(), p.score));
    let board = Leaderboard::from_scores(room, sim.tick, rows);
    let bytes = board.encode().context("encode leaderboard")?;
    let cid = ce.put_object(&bytes).await.context("put_object leaderboard")?;
    let beacon = ce.beacon().await.context("beacon")?;
    let commitment = Commitment::seal(&board, &cid, beacon.height, &beacon.hash, host);
    let frame = commitment.encode().context("encode commitment")?;
    ce.publish(&seal_topic(room), &frame).await.context("publish seal")?;
    tracing::info!(
        room,
        cid,
        height = beacon.height,
        digest = commitment.digest,
        "sealed tamper-proof leaderboard against the PoW chain"
    );
    Ok(commitment)
}

/// The room's leaderboard-seal topic: where the host broadcasts [`Commitment`]s and clients listen
/// to render the verified, chain-anchored standings.
pub fn seal_topic(room: &str) -> String {
    format!("{}/seal", topics::service(room))
}

#[cfg(test)]
mod tests {
    use super::*;

    // The director's logic is wired SDK I/O; the deterministic decisions it composes are tested in
    // their own modules (placement, snapshot, leaderboard). These tests pin the pure string/topic
    // helpers the director owns, which clients and standby hosts must agree on exactly.

    #[test]
    fn seal_topic_is_room_scoped_and_stable() {
        assert_eq!(seal_topic("eu1"), "ce-game/arena/eu1/seal");
        assert_ne!(seal_topic("a"), seal_topic("b"));
    }

    #[test]
    fn snapshot_service_is_distinct_from_host_service() {
        assert_eq!(snapshot_service("g1"), "ce-game/arena/g1/snap");
        assert_ne!(snapshot_service("g1"), topics::service("g1"));
    }
}
