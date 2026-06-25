//! game-arena binary — host CE Arena rooms over the mesh, or **place** a room's authoritative
//! cell on the best mesh node.
//!
//! Connects to the local CE node (`http://127.0.0.1:8844`) which is the libp2p mesh.
//!
//! ```text
//! ce start                               # the local node must be running
//! game-arena host --room main            # host the default room here
//! game-arena host --room eu1 --room us1  # host two shards from one process
//! game-arena place --room eu1 --image ce-net/game-arena:latest
//!                                        # atlas-guided: pick the best host and deploy the cell there
//! game-arena shard --room eu1            # show which node rendezvous-hash assigns this room to
//! game-arena nearest --room eu1          # show the nearest live host of this room (client view)
//! ```

use anyhow::{anyhow, Result};
use ce_rs::{Amount, CeClient};
use clap::{Parser, Subcommand};
use game_arena::{director, run_room, RoomConfig};

#[derive(Parser, Debug)]
#[command(name = "game-arena", about = "Authoritative, distributed mesh backend for CE Arena")]
struct Args {
    /// Override the local node base URL (defaults to the SDK's 127.0.0.1:8844).
    #[arg(long, env = "CE_BASE_URL", global = true)]
    base_url: Option<String>,

    #[command(subcommand)]
    cmd: Option<Cmd>,

    /// Back-compat: `game-arena --room X` with no subcommand hosts room(s) locally.
    #[arg(long = "room", global = true)]
    rooms: Vec<String>,

    /// Authoritative tick rate (Hz). Used by `host`.
    #[arg(long, default_value_t = 20, global = true)]
    hz: u32,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Host one or more rooms locally (authoritative simulation runs in this process).
    Host {
        /// Room(s) to host. Repeat to host several shards from one process.
        #[arg(long = "room", default_values_t = vec!["main".to_string()])]
        rooms: Vec<String>,
        /// Authoritative tick rate (Hz).
        #[arg(long, default_value_t = 20)]
        hz: u32,
    },
    /// DISTRIBUTION + LATENCY: pick the best mesh host (lowest latency, capable) and deploy the
    /// room's authoritative cell there over the mesh.
    Place {
        /// Room to place.
        #[arg(long, default_value = "main")]
        room: String,
        /// Container image carrying the `game-arena` binary to run as the cell.
        #[arg(long, default_value = "ce-net/game-arena:latest")]
        image: String,
        /// How long the deployed cell should run (seconds).
        #[arg(long, default_value_t = 3600)]
        duration_secs: u64,
        /// Credits to fund the deploy with.
        #[arg(long, default_value_t = 100)]
        bid: u64,
        /// Optional CE capability token authorizing the deploy on the target host.
        #[arg(long)]
        grant: Option<String>,
    },
    /// CONCURRENCY: print the node that rendezvous-hash assigns this room to (coordinator-free).
    Shard {
        #[arg(long, default_value = "main")]
        room: String,
    },
    /// LATENCY (client view): print the nearest live host of this room.
    Nearest {
        #[arg(long, default_value = "main")]
        room: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let ce = match &args.base_url {
        Some(url) => CeClient::new(url.clone()),
        None => CeClient::local(),
    };

    if !ce.health().await.unwrap_or(false) {
        return Err(anyhow!(
            "local CE node is not reachable at {} — start it with `ce start` first",
            ce.base_url()
        ));
    }

    match args.cmd {
        // Default / back-compat: host the requested rooms (or `main`).
        None => {
            let rooms = if args.rooms.is_empty() { vec!["main".to_string()] } else { args.rooms.clone() };
            host_rooms(&ce, rooms, args.hz).await
        }
        Some(Cmd::Host { rooms, hz }) => host_rooms(&ce, rooms, hz).await,
        Some(Cmd::Place { room, image, duration_secs, bid, grant }) => {
            let host = director::choose_host(&ce, &room)
                .await?
                .ok_or_else(|| anyhow!("no capable host found in the atlas for room {room}"))?;
            let job_id = director::deploy_room_cell(
                &ce,
                &host,
                &room,
                &image,
                duration_secs,
                Amount::from_credits(bid),
                grant.as_deref(),
            )
            .await?;
            println!("placed room {room} on host {host} (job {job_id})");
            Ok(())
        }
        Some(Cmd::Shard { room }) => {
            match director::shard_owner(&ce, &room).await? {
                Some(owner) => println!("room {room} -> shard owner {owner}"),
                None => println!("room {room}: no capable host in the atlas"),
            }
            Ok(())
        }
        Some(Cmd::Nearest { room }) => {
            match director::nearest_room_host(&ce, &room).await? {
                Some(host) => println!("room {room}: nearest live host {host}"),
                None => println!("room {room}: no live host advertising the room"),
            }
            Ok(())
        }
    }
}

/// Host every requested room concurrently; ctrl-c shuts all of them down. Each room runs its own
/// authoritative loop (independent shard), replicates snapshots, and seals its leaderboard.
async fn host_rooms(ce: &CeClient, rooms: Vec<String>, hz: u32) -> Result<()> {
    let shutdown = tokio_shutdown();
    let mut handles = Vec::new();
    for room in rooms {
        let ce = ce.clone();
        let mut sd = shutdown.clone();
        handles.push(tokio::spawn(async move {
            let cfg = RoomConfig { room: room.clone(), hz, ..Default::default() };
            if let Err(e) = run_room(&ce, cfg, async move { sd.changed().await.ok(); }).await {
                tracing::error!(room = %room, error = %e, "room exited with error");
            }
        }));
    }
    for h in handles {
        let _ = h.await;
    }
    Ok(())
}

/// A broadcast that fires once on ctrl-c, so every room task can await its own receiver.
fn tokio_shutdown() -> tokio::sync::watch::Receiver<bool> {
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(true);
    });
    rx
}
