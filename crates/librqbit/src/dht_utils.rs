use std::{collections::HashSet, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::Context;
use buffers::ByteBufOwned;
use futures::{FutureExt, Stream, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use librqbit_core::torrent_metainfo::TorrentMetaV1Info;
use tokio::sync::mpsc::UnboundedReceiver;
use tracing::{Instrument, debug, debug_span};

use crate::{
    peer_connection::PeerConnectionOptions,
    peer_info_reader::{self, TorrentAndInfoBytes},
    session::CheckedIncomingConnection,
    spawn_utils::BlockingSpawner,
    stream_connect::StreamConnector,
    torrent_state::TorrentStateLive,
};
use librqbit_core::hash_id::Id20;

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum ReadMetainfoResult<Rx> {
    Found {
        info: TorrentMetaV1Info<ByteBufOwned>,
        info_bytes: ByteBufOwned,
        rx: Rx,
        seen: HashSet<SocketAddr>,
    },
    ChannelClosed {
        #[allow(dead_code)]
        seen: HashSet<SocketAddr>,
    },
}

/// How long to wait before asking an address again that failed to give us the metadata;
/// the last one repeats. The one seeder of a torrent may well be busy the first time.
const RETRY_AFTER: [Duration; 5] = [
    Duration::from_secs(5),
    Duration::from_secs(15),
    Duration::from_secs(45),
    Duration::from_secs(120),
    Duration::from_secs(300),
];

/// How many peers that dialled us are asked for the metadata at once.
const MAX_INCOMING_READERS: usize = 32;

/// How long the peers that dialled us have, once the torrent is live, to finish what they
/// were sending.
const HAND_OVER_TIMEOUT: Duration = Duration::from_secs(20);

type IncomingRead = anyhow::Result<(TorrentAndInfoBytes, CheckedIncomingConnection)>;

/// The peers that dial us while a magnet has no metadata yet: they are asked for it like
/// the ones we dial, and their connections then go to the torrent.
pub(crate) struct IncomingPeers {
    rx: Option<UnboundedReceiver<CheckedIncomingConnection>>,
    reading: FuturesUnordered<BoxFuture<'static, IncomingRead>>,
    ready: Vec<CheckedIncomingConnection>,
    peer_id: Id20,
    info_hash: Id20,
    announce_port: Option<u16>,
    client_name_and_version: String,
}

impl IncomingPeers {
    pub fn new(
        rx: Option<UnboundedReceiver<CheckedIncomingConnection>>,
        peer_id: Id20,
        info_hash: Id20,
        announce_port: Option<u16>,
        client_name_and_version: String,
    ) -> Self {
        Self {
            rx,
            reading: Default::default(),
            ready: Default::default(),
            peer_id,
            info_hash,
            announce_port,
            client_name_and_version,
        }
    }

    /// The metadata, once one of the peers has sent it; `None` when none is left that
    /// could.
    async fn next(&mut self) -> Option<TorrentAndInfoBytes> {
        loop {
            tokio::select! {
                conn = async { self.rx.as_mut().unwrap().recv().await },
                    if self.rx.is_some() && self.reading.len() < MAX_INCOMING_READERS =>
                {
                    let Some(conn) = conn else {
                        self.rx = None;
                        continue;
                    };
                    let span = debug_span!("read_metainfo_from_incoming", addr = ?conn.addr);
                    self.reading.push(
                        peer_info_reader::read_metainfo_from_incoming(
                            conn,
                            self.peer_id,
                            self.info_hash,
                            self.announce_port,
                            self.client_name_and_version.clone(),
                        )
                        .instrument(span)
                        .boxed(),
                    );
                }
                Some(res) = self.reading.next(), if !self.reading.is_empty() => match res {
                    Ok((info, conn)) => {
                        self.ready.push(conn);
                        return Some(info);
                    }
                    Err(e) => debug!("error reading metainfo from an incoming peer: {e:#}"),
                },
                else => return None,
            }
        }
    }

    /// Give the connections to the torrent, now that it has its metadata.
    pub async fn hand_over(mut self, live: Arc<TorrentStateLive>) {
        let _ = tokio::time::timeout(HAND_OVER_TIMEOUT, async {
            loop {
                for conn in self.ready.drain(..) {
                    if let Err(e) = live.add_incoming_peer(conn) {
                        debug!("error handing over incoming connection: {e:#}");
                    }
                }
                if self.next().await.is_none() {
                    return;
                }
            }
        })
        .await;
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_metainfo_from_peer_receiver<A: Stream<Item = SocketAddr> + Unpin>(
    peer_id: Id20,
    info_hash: Id20,
    initial_addrs: Vec<SocketAddr>,
    addrs_stream: A,
    peer_connection_options: Option<PeerConnectionOptions>,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
    incoming: &mut IncomingPeers,
) -> ReadMetainfoResult<A> {
    let mut seen = HashSet::<SocketAddr>::new();
    let mut addrs = addrs_stream;

    let semaphore = tokio::sync::Semaphore::new(128);

    let read_info_guarded = |addr: SocketAddr, attempt: usize| {
        let semaphore = &semaphore;
        let connector = connector.clone();
        let client_name_and_version = client_name_and_version.clone();
        async move {
            let Ok(token) = semaphore.acquire().await else {
                return (addr, attempt, Err(anyhow::anyhow!("semaphore closed")));
            };
            let ret = peer_info_reader::read_metainfo_from_peer(
                addr,
                peer_id,
                info_hash,
                peer_connection_options,
                // This shouldn't be called anyway as we aren't reading/writing to disk, so it's
                // ok not to use a shared one.
                BlockingSpawner::new(1),
                connector,
                client_name_and_version,
            )
            .instrument(debug_span!("read_metainfo_from_peer", ?addr))
            .await
            .with_context(|| format!("error reading metainfo from {addr}"));
            drop(token);
            (addr, attempt, ret)
        }
    };

    let mut unordered = FuturesUnordered::new();
    let mut retries = FuturesUnordered::new();

    for a in initial_addrs {
        seen.insert(a);
        unordered.push(read_info_guarded(a, 0));
    }

    let mut addrs_completed = false;

    loop {
        if addrs_completed && unordered.is_empty() {
            return ReadMetainfoResult::ChannelClosed { seen };
        }

        tokio::select! {
            done = unordered.next(), if !unordered.is_empty() => {
                match done {
                    Some((_, _, Ok((info, info_bytes)))) => return ReadMetainfoResult::Found { info, info_bytes, seen, rx: addrs },
                    Some((addr, attempt, Err(e))) => {
                        debug!("{:#}", e);
                        // With the list of addresses at its end the caller waits for the
                        // answer that there is no metadata to be had.
                        if !addrs_completed {
                            let wait = RETRY_AFTER[attempt.min(RETRY_AFTER.len() - 1)];
                            retries.push(async move {
                                tokio::time::sleep(wait).await;
                                (addr, attempt + 1)
                            });
                        }
                    },
                    None => unreachable!()
                }
            }

            Some((addr, attempt)) = retries.next(), if !retries.is_empty() => {
                unordered.push(read_info_guarded(addr, attempt));
            }

            Some((info, info_bytes)) = incoming.next() => {
                return ReadMetainfoResult::Found { info, info_bytes, seen, rx: addrs };
            }

            next_addr = addrs.next(), if !addrs_completed => {
                match next_addr {
                    Some(addr) => {
                        if seen.insert(addr) {
                            unordered.push(read_info_guarded(addr, 0));
                        }
                        continue;
                    },
                    None => {
                        addrs_completed = true;
                    },
                }
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use dht::{DhtBuilder, Id20};
    use librqbit_core::peer_id::generate_peer_id;

    use super::*;
    use std::{
        str::FromStr,
        sync::{Arc, Once},
    };

    static LOG_INIT: Once = Once::new();

    fn init_logging() {
        #[allow(unused_must_use)]
        LOG_INIT.call_once(|| {
            // pretty_env_logger::try_init();
        })
    }

    #[tokio::test]
    #[ignore]
    async fn read_metainfo_from_dht() {
        init_logging();

        let info_hash = Id20::from_str("cab507494d02ebb1178b38f2e9d7be299c86b862").unwrap();
        let dht = DhtBuilder::new().await.unwrap();

        let peer_rx = dht.get_peers(info_hash, None);
        let peer_id = generate_peer_id(b"-xx1234-");
        match read_metainfo_from_peer_receiver(
            peer_id,
            info_hash,
            Vec::new(),
            peer_rx,
            None,
            Arc::new(StreamConnector::new(Default::default()).await.unwrap()),
            crate::client_name_and_version().to_owned(),
            &mut IncomingPeers::new(None, peer_id, info_hash, None, String::new()),
        )
        .await
        {
            ReadMetainfoResult::Found { info, .. } => dbg!(info),
            ReadMetainfoResult::ChannelClosed { .. } => todo!("should not have happened"),
        };
    }
}
