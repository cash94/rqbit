use std::{
    collections::{HashSet, VecDeque},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use buffers::ByteBufOwned;
use futures::{FutureExt, Stream, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use librqbit_core::torrent_metainfo::TorrentMetaV1Info;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, debug_span};

use crate::{
    peer_connection::PeerConnectionOptions,
    peer_info_reader::{self, TorrentAndInfoBytes},
    session::CheckedIncomingConnection,
    stream_connect::StreamConnector,
    torrent_state::{TorrentStateLive, live::AddIncomingPeerResult},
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

/// How many peers are dialled for the metadata at once.
const MAX_DIALS: usize = 128;

/// How long the connections still being made for the metadata have, once the torrent is
/// live, to join it.
const HAND_OVER_TIMEOUT: Duration = Duration::from_secs(20);

type Asked = anyhow::Result<(Option<TorrentAndInfoBytes>, CheckedIncomingConnection)>;

/// The peers asked for the metadata of a magnet: those we dial, and those that dial us
/// meanwhile. When one of them has sent it, the connections to all of them go to the
/// torrent. Hanging up instead would cost it every peer it has, and the round trips it
/// took to reach them, right when the first bytes are waited for.
pub(crate) struct MetadataPeers {
    rx: Option<UnboundedReceiver<CheckedIncomingConnection>>,
    reading: FuturesUnordered<BoxFuture<'static, Asked>>,
    dialling: FuturesUnordered<BoxFuture<'static, (SocketAddr, usize, Asked)>>,
    /// Named by somebody and not dialled yet, with how many times they have failed.
    waiting: VecDeque<(SocketAddr, usize)>,
    /// Failed, and to be dialled again.
    retries: FuturesUnordered<BoxFuture<'static, (SocketAddr, usize)>>,
    /// Failed, and not connected since.
    failed: HashSet<SocketAddr>,
    ready: Vec<CheckedIncomingConnection>,
    found: CancellationToken,
    peer_id: Id20,
    info_hash: Id20,
    announce_port: Option<u16>,
    client_name_and_version: String,
    peer_opts: Option<PeerConnectionOptions>,
    connector: Arc<StreamConnector>,
}

impl MetadataPeers {
    pub fn new(
        rx: Option<UnboundedReceiver<CheckedIncomingConnection>>,
        peer_id: Id20,
        info_hash: Id20,
        announce_port: Option<u16>,
        client_name_and_version: String,
        peer_opts: Option<PeerConnectionOptions>,
        connector: Arc<StreamConnector>,
    ) -> Self {
        Self {
            rx,
            reading: Default::default(),
            dialling: Default::default(),
            waiting: Default::default(),
            retries: Default::default(),
            failed: Default::default(),
            ready: Default::default(),
            found: CancellationToken::new(),
            peer_id,
            info_hash,
            announce_port,
            client_name_and_version,
            peer_opts,
            connector,
        }
    }

    fn dial_waiting(&mut self) {
        while self.dialling.len() < MAX_DIALS
            && let Some((addr, attempt)) = self.waiting.pop_front()
        {
            let (peer_id, info_hash) = (self.peer_id, self.info_hash);
            let (opts, connector) = (self.peer_opts, self.connector.clone());
            let (port, client) = (self.announce_port, self.client_name_and_version.clone());
            let found = self.found.clone();
            self.dialling.push(
                async move {
                    let asked = async {
                        let conn =
                            peer_info_reader::dial(addr, peer_id, info_hash, opts, connector)
                                .await?;
                        peer_info_reader::read_metainfo_from_incoming(
                            conn, peer_id, info_hash, port, client, found,
                        )
                        .await
                    };
                    let asked = asked
                        .await
                        .with_context(|| format!("error reading metainfo from {addr}"));
                    (addr, attempt, asked)
                }
                .instrument(debug_span!("read_metainfo_from_peer", ?addr))
                .boxed(),
            );
        }
    }

    fn settle(&mut self, asked: Asked) -> Option<TorrentAndInfoBytes> {
        match asked {
            Ok((info, conn)) => {
                self.failed.remove(&conn.addr);
                self.ready.push(conn);
                info
            }
            Err(e) => {
                debug!("{e:#}");
                None
            }
        }
    }

    /// Waits for something to come of one of the peers: the metadata, or else `None`, and
    /// then there may be nobody left to wait for.
    async fn step(&mut self) -> Option<TorrentAndInfoBytes> {
        self.dial_waiting();
        tokio::select! {
            conn = async { self.rx.as_mut().unwrap().recv().await },
                if self.rx.is_some() && self.reading.len() < MAX_INCOMING_READERS =>
            {
                self.accept(conn);
                None
            }
            Some(asked) = self.reading.next(), if !self.reading.is_empty() => self.settle(asked),
            Some((addr, attempt, asked)) = self.dialling.next(), if !self.dialling.is_empty() => {
                if asked.is_err() {
                    self.failed.insert(addr);
                    let wait = RETRY_AFTER[attempt.min(RETRY_AFTER.len() - 1)];
                    self.retries.push(
                        async move {
                            tokio::time::sleep(wait).await;
                            (addr, attempt + 1)
                        }
                        .boxed(),
                    );
                }
                self.settle(asked)
            }
            Some(again) = self.retries.next(), if !self.retries.is_empty() => {
                self.waiting.push_back(again);
                None
            }
            else => std::future::pending().await,
        }
    }

    fn accept(&mut self, conn: Option<CheckedIncomingConnection>) {
        let Some(conn) = conn else {
            self.rx = None;
            return;
        };
        let span = debug_span!("read_metainfo_from_incoming", addr = ?conn.addr);
        self.reading.push(
            peer_info_reader::read_metainfo_from_incoming(
                conn,
                self.peer_id,
                self.info_hash,
                self.announce_port,
                self.client_name_and_version.clone(),
                self.found.clone(),
            )
            .instrument(span)
            .boxed(),
        );
    }

    /// Give the connections to the torrent, now that it has its metadata: the ones there
    /// are at once, and the others as they are made.
    ///
    /// The addresses nobody has answered at go last. The torrent would dial all of them
    /// right away, and have no slots left for the connections.
    pub async fn hand_over(mut self, live: Arc<TorrentStateLive>) {
        self.found.cancel();
        let join = |conn: CheckedIncomingConnection| {
            let (addr, dialled) = (conn.addr, conn.dialled);
            match live.add_incoming_peer(conn) {
                Ok(AddIncomingPeerResult::ConcurrencyLimitReached) if dialled => {
                    let _ = live.add_peer_if_not_seen(addr);
                }
                Ok(_) => {}
                Err(e) => debug!("error handing over a connection: {e:#}"),
            }
        };
        // Those being asked give up at once, and only then is it known who is left.
        let mut ready = std::mem::take(&mut self.ready);
        while let Some(Some(asked)) = self.reading.next().now_or_never() {
            ready.extend(asked.ok().map(|(_, conn)| conn));
        }
        while let Some(Some((addr, _, asked))) = self.dialling.next().now_or_never() {
            match asked {
                Ok((_, conn)) => ready.push(conn),
                Err(_) => {
                    self.failed.insert(addr);
                }
            }
        }
        // There may be fewer places than connections: they go to the nearest peers, as they
        // do when a torrent dials and the first to answer take them.
        ready.sort_by_key(|conn| conn.answered_in);
        ready.into_iter().for_each(join);
        let waiting = std::mem::take(&mut self.waiting);
        for addr in waiting
            .into_iter()
            .map(|(addr, _)| addr)
            .chain(self.failed.drain())
        {
            let _ = live.add_peer_if_not_seen(addr);
        }

        let _ = tokio::time::timeout(HAND_OVER_TIMEOUT, async {
            loop {
                let asked = tokio::select! {
                    conn = async { self.rx.as_mut().unwrap().recv().await }, if self.rx.is_some() => {
                        self.accept(conn);
                        continue;
                    }
                    Some(asked) = self.reading.next(), if !self.reading.is_empty() => asked,
                    Some((addr, _, asked)) = self.dialling.next(), if !self.dialling.is_empty() => {
                        if asked.is_err() {
                            let _ = live.add_peer_if_not_seen(addr);
                        }
                        asked
                    }
                    else => return,
                };
                match asked {
                    Ok((_, conn)) => join(conn),
                    Err(e) => debug!("{e:#}"),
                }
            }
        })
        .await;
    }
}

pub(crate) async fn read_metainfo_from_peer_receiver<A: Stream<Item = SocketAddr> + Unpin>(
    mut addrs: A,
    peers: &mut MetadataPeers,
) -> ReadMetainfoResult<A> {
    let mut seen = HashSet::<SocketAddr>::new();
    let mut addrs_completed = false;

    loop {
        // With the list of addresses at its end the caller waits for the answer that there
        // is no metadata to be had.
        if addrs_completed && peers.dialling.is_empty() && peers.waiting.is_empty() {
            return ReadMetainfoResult::ChannelClosed { seen };
        }

        tokio::select! {
            info = peers.step() => if let Some((info, info_bytes)) = info {
                return ReadMetainfoResult::Found { info, info_bytes, seen, rx: addrs };
            },
            next_addr = addrs.next(), if !addrs_completed => match next_addr {
                Some(addr) => {
                    if seen.insert(addr) {
                        peers.waiting.push_back((addr, 0));
                    }
                }
                None => addrs_completed = true,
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
        let connector = Arc::new(StreamConnector::new(Default::default()).await.unwrap());
        let client = crate::client_name_and_version().to_owned();
        let mut peers = MetadataPeers::new(None, peer_id, info_hash, None, client, None, connector);
        match read_metainfo_from_peer_receiver(peer_rx, &mut peers).await {
            ReadMetainfoResult::Found { info, .. } => dbg!(info),
            ReadMetainfoResult::ChannelClosed { .. } => todo!("should not have happened"),
        };
    }
}
