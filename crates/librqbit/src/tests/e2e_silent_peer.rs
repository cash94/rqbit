//! A peer that takes our connection and leaves the handshake unanswered, which is also what
//! a network that drops recognized BitTorrent traffic looks like: it is asked again
//! encrypted, then over the other transport, while the first connection stays usable.
use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::Context;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

use super::fake_peer::{
    ClientOpts, Fixture, SeederOpts, handshake_bytes, peer_id, run, start_client, start_seeder,
};
use crate::{
    AddTorrent, AddTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions,
    stream_connect::ConnectionKind, torrent_state::ManagedTorrentHandle,
};

const PLAIN: &[u8] = b"\x13BitTorrent protocol";

#[derive(Clone, Copy)]
enum OnPlaintext {
    Swallow,
    HangUp,
}

/// In front of `seeder`: treats plaintext BitTorrent as told and passes the rest through.
async fn picky_network(seeder: SocketAddr, on_plaintext: OnPlaintext) -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut from, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut first = [0u8; PLAIN.len()];
                from.read_exact(&mut first).await?;
                if first == PLAIN {
                    if let OnPlaintext::Swallow = on_plaintext {
                        tokio::io::copy(&mut from, &mut tokio::io::sink()).await?;
                    }
                    return Ok(());
                }
                let mut to = TcpStream::connect(seeder).await?;
                to.write_all(&first).await?;
                tokio::io::copy_bidirectional(&mut from, &mut to).await?;
                Ok::<_, std::io::Error>(())
            });
        }
    });
    addr
}

/// Takes connections, never answers, and counts them.
async fn silent_listener() -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            held.push(listener.accept().await.unwrap().0);
            counter.fetch_add(1, Ordering::Relaxed);
        }
    });
    (addr, count)
}

async fn start_client_of(seed: &Fixture, peer: SocketAddr) -> anyhow::Result<Fixture> {
    start_client(
        seed,
        ClientOpts {
            initial_peers: vec![peer],
            ..Default::default()
        },
    )
    .await
}

async fn completed_in(handle: &ManagedTorrentHandle, within: Duration) -> anyhow::Result<Duration> {
    let started = Instant::now();
    timeout(within, handle.wait_until_completed())
        .await
        .context("not downloaded in time")??;
    Ok(started.elapsed())
}

/// Whether the client will dial `peer` encrypted from now on.
fn remembered_encrypted(client: &Fixture, peer: SocketAddr) -> bool {
    client.session.connector.prefers_mse(&peer)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_silent_on_plaintext_is_asked_encrypted() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let addr = picky_network(seed.addr(), OnPlaintext::Swallow).await;
        let client = start_client_of(&seed, addr).await?;
        let took = completed_in(&client.handle, Duration::from_secs(8)).await?;
        assert!(
            took >= Duration::from_millis(1500),
            "plaintext still goes first and is given its time: {took:?}"
        );
        assert!(remembered_encrypted(&client, addr));
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_hangs_up_on_plaintext_is_asked_encrypted_at_once() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let addr = picky_network(seed.addr(), OnPlaintext::HangUp).await;
        let client = start_client_of(&seed, addr).await?;
        completed_in(&client.handle, Duration::from_millis(1900)).await?;
        assert!(remembered_encrypted(&client, addr));
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_silent_over_tcp_is_reached_over_utp() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let (addr, tcp_connections) = silent_listener().await;
        let listen = |addr: SocketAddr, mode| ListenerOptions {
            mode,
            listen_addr: addr,
            ipv4_only: true,
            ..Default::default()
        };
        let session = |dir: &TempDir, listen| {
            Session::new_with_opts(
                dir.path().into(),
                SessionOptions {
                    dht: None,
                    persistence: None,
                    listen: Some(listen),
                    ipv4_only: true,
                    disable_local_service_discovery: true,
                    ..Default::default()
                },
            )
        };

        // The same content behind the same port, over uTP alone.
        let empty = TempDir::with_prefix("rqbit_silent_utp_seed")?;
        let utp_seeder = session(&empty, listen(addr, ListenerMode::UtpOnly)).await?;
        utp_seeder
            .add_torrent(
                AddTorrent::from_bytes(seed.torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    output_folder: Some(seed._dir.path().to_str().unwrap().to_owned()),
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("into_handle")?
            .wait_until_completed()
            .await?;

        let dir = TempDir::with_prefix("rqbit_silent_utp_client")?;
        let any = (Ipv4Addr::LOCALHOST, 0).into();
        let client = session(&dir, listen(any, ListenerMode::TcpAndUtp)).await?;
        let handle = client
            .add_torrent(
                AddTorrent::from_bytes(seed.torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![addr]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("into_handle")?;
        completed_in(&handle, Duration::from_secs(9)).await?;
        assert_eq!(
            tcp_connections.load(Ordering::Relaxed),
            2,
            "TCP was tried first, plaintext and encrypted"
        );
        let utp = &client.connector.stats().utp.v4;
        assert_eq!(utp.successes.load(Ordering::Relaxed), 1);
        assert_eq!(
            client.connector.other_transport(ConnectionKind::Utp),
            Some(ConnectionKind::Tcp)
        );
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_on_the_first_connection_still_counts() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let client = start_client_of(&seed, addr).await?;

        let (mut first, _) = listener.accept().await?;
        let mut theirs = [0u8; 68];
        first.read_exact(&mut theirs).await?;
        // The encrypted attempt is out, and stays unanswered.
        let (_second, _) = timeout(Duration::from_secs(4), listener.accept())
            .await
            .context("no second connection")??;
        tokio::time::sleep(Duration::from_millis(500)).await;
        first
            .write_all(&handshake_bytes(seed.info_hash, &peer_id(b"-FK0001-")))
            .await?;
        let mut more = [0u8; 5];
        timeout(Duration::from_secs(3), first.read_exact(&mut more))
            .await
            .context("the first connection was given up")??;
        assert_eq!(more[4], 20, "the extended handshake follows");
        assert!(!remembered_encrypted(&client, addr));
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dead_silent_peer_holds_its_slot_no_longer_than_before() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let (addr, connections) = silent_listener().await;
        let client = start_client_of(&seed, addr).await?;
        let live = client.handle.live().context("live")?;
        let started = Instant::now();
        while live.stats_snapshot().peer_stats.dead == 0 {
            assert!(
                started.elapsed() < Duration::from_secs(12),
                "still holding the slot"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(started.elapsed() > Duration::from_secs(8));
        assert_eq!(
            connections.load(Ordering::Relaxed),
            2,
            "uTP is off: plaintext and encrypted, nothing else"
        );
        Ok(())
    })
    .await
}
