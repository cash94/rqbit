//! Incoming connections leave nothing in the peer table once they are over: each comes from
//! a port of its own, so a peer that keeps coming back would add an entry per visit.

use std::time::Duration;

use anyhow::bail;

use super::{
    fake_peer::{
        ClientOpts, FakePeer, Fixture, SeederOpts, peer_id, run, start_client, start_seeder,
    },
    test_util::wait_until,
};

const VISITS: u32 = 5;

async fn visits_leave_no_entries(f: &Fixture) -> anyhow::Result<()> {
    let live = f.handle.live().expect("the torrent is live");
    let stats = || live.stats_snapshot().peer_stats;
    let before = stats().seen;
    for _ in 0..VISITS {
        let peer = FakePeer::connect(f.addr(), f.info_hash, &peer_id(b"-FK0001-")).await?;
        wait_until(
            || match stats() {
                s if s.live == 1 => Ok(()),
                s => bail!("waiting for the peer to be live: {s:?}"),
            },
            Duration::from_secs(5),
        )
        .await?;
        drop(peer);
        wait_until(
            || match stats() {
                s if s.queued + s.connecting + s.live + s.dead + s.not_needed == 0 => Ok(()),
                s => bail!("waiting for the entry to go: {s:?}"),
            },
            Duration::from_secs(5),
        )
        .await?;
    }
    assert_eq!(live.peer_addresses().len(), 0);
    assert_eq!(stats().seen - before, VISITS);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_incoming_peers_leave_the_table_of_a_downloading_torrent() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                ..Default::default()
            },
        )
        .await?;
        visits_leave_no_entries(&client).await
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_incoming_peers_leave_the_table_of_a_finished_torrent() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        visits_leave_no_entries(&seed).await
    })
    .await
}
