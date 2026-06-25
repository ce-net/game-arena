# game-arena — flagship distributed mesh backend for CE Arena

A real, distributed, scalable backend for **CE Arena**, a real-time multiplayer orb arena, built to
**demonstrate that CE is a global supercomputer** — not one shallow server. The authoritative
simulation runs as a **cell placed on another mesh node**, many rooms run **concurrently** across the
mesh, the host is chosen for **lowest latency**, scores are committed to the **PoW chain** so they
are tamper-proof, and authoritative state is **replicated** to content-addressed blobs for failover.

It is a CE **mesh app**: it talks to the world only through the local CE node's libp2p mesh
(`ce-rs` -> `CeClient::local()` -> `http://127.0.0.1:8844`), never a central server. The frontend
(`web/demos/arena/`) talks to the backend **only** over the same-origin node bridge
(`window.__ceNode` or `/ce`) via `/mesh/publish`, `/mesh/subscribe`, and the
`/mesh/messages/stream` SSE — it never contacts `ce-net.com`, `/db`, `/rt`, or any remote origin.

## What each CE capability buys, and where it is wired

| Showcase | Where (module / fn) | SDK call(s) | What a live multi-node mesh shows |
|---|---|---|---|
| **DISTRIBUTION** — authoritative sim runs as a cell on *another* node | `director::choose_host` + `director::deploy_room_cell`; CLI `game-arena place` | `atlas`, `netgraph`, `mesh_deploy` | `place --room eu1` selects a remote host and deploys `game-arena --room eu1` there; the room's truth now runs on that box, not the client. |
| **LATENCY** — atlas-guided, lowest-latency capable host; clients pick nearest | `placement::best_host`, `placement::nearest_host` + `director::nearest_room_host` | `atlas`, `netgraph`, `find_service` | Among capable hosts, the closest (by measured RTT) wins placement; a client renders from the nearest live host advertising the room. |
| **CONCURRENCY** — many independent room cells at once | `placement::shard_for` (rendezvous hash) + `director::shard_owner`; one process can host many `--room`s | `atlas` | Many rooms spread evenly across the mesh with no coordinator; removing a node only moves *its* `~1/N` rooms (HRW), so the arena scales horizontally. |
| **CONSENSUS** — tamper-proof leaderboard on-chain | `leaderboard::{Leaderboard,Commitment}` + `director::seal_leaderboard` | `put_object`, `beacon`, `publish` | Every ~30s the host seals the canonical standings: their content-id is bound to the PoW tip (height+hash). Anyone can re-fetch by CID and re-check the chain; a host that edits a sealed board produces a different CID and breaks the published commitment. CRDTs provably cannot give this (any writer can fabricate an entry). |
| **REPLICATION** — periodic authoritative snapshot for failover | `snapshot::RoomSnapshot` + `director::{replicate_snapshot,restore_snapshot}`; `adopt_latest_snapshot` on startup | `put_object`, `get_object`, `advertise_service`, `publish` | Every ~5s the host `put_object`s a faithful snapshot, advertises the holder, and announces the fresh CID. A new host adopts the latest CID on startup and resumes with at most one snapshot-interval of loss. Content-addressed = every holder is a CDN edge for the state. |
| **AUTH** — players are CE NodeIds | `room::apply_client_msg` / `wire` | (pubsub `AppMessage.from`) | The node delivers the authenticated sender NodeId with every input; the wire payload never carries a player id, so a client cannot impersonate another or pick its own color (the hue is derived from the NodeId). No central auth server. |
| **REALTIME** — SSE push, not polling | `run_room` ingest loop; frontend `/mesh/messages/stream` | `messages_stream`, `subscribe`, `publish` | Inputs and 20 Hz authoritative snapshots flow over gossipsub via the node's SSE stream — no polling latency. |

## Architecture

```
  browsers (web/demos/arena)                 backend cell (game-arena, on the chosen node)
  ──────────────────────────                 ─────────────────────────────────────────────
  same-origin node bridge                    ce-rs -> CeClient::local()  (= the libp2p mesh)
        │ publish ce-game/arena/<room>/in ──▶ subscribe(/in): authenticated inputs
        │ (join / move / chat / bye)          run authoritative Sim @ 20 Hz (the only truth)
        │◀── subscribe …/state ────────────── publish(/state): Snapshot every tick
        │◀── subscribe …/seal  ─────────────── publish(/seal): chain-sealed Commitment (~30s)
        │                                      put_object(...): RoomSnapshot every ~5s  (replication)
        │                                      advertise_service(…): discovery for clients + standbys
```

A room is identified by `(arena, <room>)`. Each backend instance owns a disjoint topic pair, so many
rooms / many backend processes run with no shared state — the horizontal-scale substrate. Placement
decides *which node* a room cell runs on; rendezvous hashing decides *which node owns* a room name so
the decision is coordinator-free and stable.

## Crate layout

| Module | Role | Tested |
|---|---|---|
| `src/sim.rs` | Pure authoritative simulation (clamped movement, bounds, deterministic orb field, collection, scoring, expiry, chat). | unit |
| `src/wire.rs` | JSON wire types (`ClientMsg`, `Snapshot`) + round-trips. | unit |
| `src/room.rs` | Glue: authenticated mesh msg -> `Intent`; `Sim` -> wire `Snapshot`; topic names; NodeId->hue. | unit |
| `src/placement.rs` | **Distribution/latency/concurrency** decisions: rendezvous-hash sharding, latency-first host scoring, nearest-host client pick. Pure. | unit |
| `src/leaderboard.rs` | **Consensus**: canonical `Leaderboard` + chain-anchored `Commitment` (CID bound to PoW beacon), tamper-detection. Pure. | unit |
| `src/snapshot.rs` | **Replication**: faithful `RoomSnapshot` capture/restore of the sim; deterministic so failover is seamless. Pure. | unit |
| `src/director.rs` | The thin mesh-I/O layer wiring the pure modules to real `ce-rs` calls (`atlas`/`netgraph`/`mesh_deploy`/`put_object`/`beacon`/`publish`/`find_service`). | topic-helper unit |
| `src/lib.rs` | The authoritative loop `run_room` (ingest inputs, tick, broadcast, replicate, seal), discovery, snapshot adoption. | unit |
| `src/main.rs` | Binary: `host`, `place`, `shard`, `nearest` subcommands. | — |

The deterministic cores (sim tick, rendezvous-hash sharding, CRDT-free canonical leaderboard +
commitment verification, snapshot (de)serialization & restore-determinism) are **really implemented
and unit-tested**. The mesh-I/O in `director` and `run_room` is real `ce-rs` against the local node;
its end-to-end multi-node behavior (a cell actually placed on a second box, a client electing the
nearest host, a standby adopting a snapshot after a host vanishes) **requires a running multi-node
mesh to observe** — the code paths exist and are exercised, but the cross-node demo needs two nodes.

## Running

```bash
ce start                                          # the local CE node (the mesh) must be up
game-arena host --room main                       # host the default room here
game-arena host --room eu1 --room us1 --hz 30     # two shards from one process, faster tick
game-arena place --room eu1 --image ce-net/game-arena:latest   # atlas-guided: deploy the cell on the best host
game-arena shard --room eu1                       # which node rendezvous-hash assigns this room to
game-arena nearest --room eu1                     # the nearest live host of this room (client view)
```

## Testing

Built and tested on Hetzner (the dev laptop disk is tiny — never `cargo` locally):

```bash
cd ~/ce-net && tools/remote-test.sh game-arena --clippy
```

## Deferred (documented, not faked)

- **Explicit multi-node pinning (`ce-pin`)**: replication uses `put_object` + holder
  `advertise_service` + a CID announcement on the `/snap` topic, so any node that fetches a snapshot
  caches it and a standby can discover and restore the freshest one. A *directed* "pin this CID on N
  named nodes for guaranteed redundancy" API is not yet in the `ce-rs` SDK; when it lands,
  `director::replicate_snapshot` is the one place to add the explicit pin call.
- **Payment channels per-tick hosting fee**: the economy/marketplace angle (a client paying the
  hosting node per tick via `channel_open`/`sign_receipt`/`channel_close`) is a clean follow-up; the
  `place` path already routes a `bid` through `mesh_deploy`, which is the funded-deploy primitive.
- **Client-side prediction/reconciliation**: the frontend renders snapshots with light smoothing;
  full input prediction is a follow-up. Delta snapshots (vs. full-each-tick) would cut bandwidth for
  very large rooms.
- **Capability-gated rooms**: `place` accepts a `--grant` CE capability token for the deploy;
  gating *room access* (who may publish inputs) behind `ce-cap` is the next hardening step.
