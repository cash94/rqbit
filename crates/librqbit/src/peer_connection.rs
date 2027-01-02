use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{Error, Result, session::CheckedIncomingConnection, stream_connect::ConnectionKind};
use buffers::{ByteBuf, ByteBufOwned};
use futures::TryFutureExt;
use librqbit_core::{
    hash_id::Id20,
    lengths::{ChunkInfo, ValidPieceIndex},
    peer_id::try_decode_peer_id,
};
use parking_lot::RwLock;
use peer_binary_protocol::{
    Handshake, MAX_MSG_LEN, Message,
    extended::{
        ExtendedMessage, PeerExtendedMessageIds, handshake::ExtendedHandshake,
        ut_holepunch::UtHolepunch, ut_metadata::UtMetadata, ut_pex::UtPex,
    },
    serialize_piece_preamble,
};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use tokio::time::timeout;
use tracing::{Instrument, debug, trace, trace_span};

use crate::{
    read_buf::ReadBuf,
    spawn_utils::BlockingSpawner,
    stream_connect::StreamConnector,
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
};

pub trait PeerConnectionHandler {
    fn on_connected(&self, _connection_time: Duration) {}
    /// The peer took us encrypted (MSE), after hanging up on plaintext or not answering it.
    fn on_encrypted_only(&self) {}
    /// Nothing is asked of the peer (no requests in flight), so its silence is
    /// not a stall: see [`ReadBuf::read_message_patient`].
    fn is_idle(&self) -> bool {
        false
    }
    fn should_send_bitfield(&self) -> bool;
    fn serialize_bitfield_message_to_buf(&self, buf: &mut [u8]) -> anyhow::Result<usize>;
    fn on_handshake(&self, handshake: Handshake, ckind: ConnectionKind) -> anyhow::Result<()>;
    fn on_extended_handshake(
        &self,
        extended_handshake: &ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()>;
    async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()>;
    fn should_transmit_have(&self, id: ValidPieceIndex) -> bool;
    fn on_uploaded_bytes(&self, bytes: u32);
    fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()>;
    fn update_my_extended_handshake(
        &self,
        _handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn client_name_and_version(&self) -> &str {
        crate::client_name_and_version()
    }
}

#[derive(Debug)]
pub enum WriterRequest {
    Message(Message<'static>),
    /// A Have that goes out only if `should_transmit_have` still agrees when the writer
    /// gets to it - the same check the Have broadcast gets.
    Have(ValidPieceIndex),
    UtMetadata(UtMetadata<ByteBufOwned>),
    UtPex(UtPex<ByteBufOwned>),
    UtHolepunch(UtHolepunch),
    ReadChunkRequest(ChunkInfo),
    Disconnect(anyhow::Result<()>),
}

#[serde_as]
#[derive(Default, Debug, Copy, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct PeerConnectionOptions {
    #[serde_as(as = "Option<serde_with::DurationSeconds>")]
    pub connect_timeout: Option<Duration>,

    #[serde_as(as = "Option<serde_with::DurationSeconds>")]
    pub read_write_timeout: Option<Duration>,

    #[serde_as(as = "Option<serde_with::DurationSeconds>")]
    pub keep_alive_interval: Option<Duration>,

    /// The most chunk requests to keep outstanding per peer (default 128, and
    /// never more than the peer's reqq). A newly needed piece, such as the
    /// one at a stream's read position after a seek, is requested only after
    /// those, so a smaller window makes streams react faster to seeks.
    pub max_request_window: Option<usize>,

    /// Keep about half a second of requests outstanding with each peer, whatever
    /// its speed, with `max_request_window` as the limit (default `false`: always
    /// `max_request_window`). Streams then react to seeks faster and a slow peer
    /// is not handed work it takes many seconds to deliver.
    pub paced_requests: bool,
}

/// How long a peer we ask nothing of may stay silent: peers send keep-alives
/// every 2 minutes.
const IDLE_PEER_TIMEOUT: Duration = Duration::from_secs(180);

pub(crate) struct PeerConnection<H> {
    handler: H,
    addr: SocketAddr,
    info_hash: Id20,
    peer_id: Id20,
    options: PeerConnectionOptions,
    spawner: BlockingSpawner,
    connector: Arc<StreamConnector>,
    upload_enabled: Option<tokio::sync::watch::Receiver<bool>>,
    utp_only: bool,
}

/// How long a dial through a NAT may take: the first SYNs open the way and are lost.
const HOLEPUNCH_CONNECT_TIMEOUT: Duration = Duration::from_secs(8);

/// How long a connected peer may leave our handshake unanswered before it is asked
/// another way: see [`PeerConnection::greet`].
const HANDSHAKE_SILENCE: Duration = Duration::from_secs(2);

/// Block requests are 17 bytes each; this many still fit in one packet.
const MAX_REQUESTS_PER_WRITE: usize = 64;
/// How many messages of a peer are handled in a row at most.
const YIELD_EVERY: u32 = 8;

type Socket = (ConnectionKind, BoxAsyncReadVectored, BoxAsyncWrite);

/// A connection with the handshakes swapped, and what was read past the peer's.
type Greeted = (
    ConnectionKind,
    BoxAsyncReadVectored,
    BoxAsyncWrite,
    ReadBuf,
    Handshake,
    Box<[u8; MAX_MSG_LEN]>,
);

fn hung_up(e: &Error) -> bool {
    matches!(
        e,
        Error::PeerDisconnectedReadingHandshake
            | Error::ReadHandshake(_)
            | Error::WriteHandshake(_)
    )
}

#[cfg(not(feature = "miri"))]
pub(crate) async fn with_timeout<T>(
    name: &'static str,
    timeout_value: Duration,
    fut: impl std::future::Future<Output = Result<T>>,
) -> crate::Result<T> {
    match timeout(timeout_value, fut).await {
        Ok(v) => v,
        Err(_) => Err(Error::Timeout(name)),
    }
}

#[cfg(feature = "miri")]
pub(crate) async fn with_timeout<T>(
    _name: &'static str,
    _timeout_value: Duration,
    fut: impl std::future::Future<Output = Result<T>>,
) -> crate::Result<T> {
    fut.await
}

/// The upload switch's next value, or never: for a connection following no switch, and
/// for one whose session has gone, which forgets the receiver so it is not asked again.
async fn upload_switch_flipped(
    upload_enabled: &mut Option<tokio::sync::watch::Receiver<bool>>,
) -> bool {
    if let Some(rx) = upload_enabled {
        match rx.changed().await {
            Ok(()) => return *rx.borrow_and_update(),
            Err(_) => *upload_enabled = None,
        }
    }
    std::future::pending().await
}

struct ManagePeerArgs {
    handshake_supports_extended: bool,
    read_buf: ReadBuf,
    write_buf: Box<[u8; MAX_MSG_LEN]>,
    read: BoxAsyncReadVectored,
    write: BoxAsyncWrite,
    outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
    have_broadcast: tokio::sync::broadcast::Receiver<ValidPieceIndex>,
}

impl<H: PeerConnectionHandler> PeerConnection<H> {
    pub fn new(
        addr: SocketAddr,
        info_hash: Id20,
        peer_id: Id20,
        handler: H,
        options: Option<PeerConnectionOptions>,
        spawner: BlockingSpawner,
        connector: Arc<StreamConnector>,
    ) -> Self {
        PeerConnection {
            handler,
            addr,
            info_hash,
            peer_id,
            spawner,
            options: options.unwrap_or_default(),
            connector,
            upload_enabled: None,
            utp_only: false,
        }
    }

    /// Dial over uTP only, as a hole through a NAT is punched.
    pub fn with_utp_only(mut self, utp_only: bool) -> Self {
        self.utp_only = utp_only;
        self
    }

    /// Follow the session's upload switch (`Session::set_upload_enabled`): unchoke the
    /// peer only while it is on, and send Choke/Unchoke as it moves. Without one the
    /// peer is unchoked at connect and left so.
    pub fn with_upload_switch(
        mut self,
        upload_enabled: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Self {
        self.upload_enabled = upload_enabled;
        self
    }

    // By the time this is called:
    // read_buf should start with valuable data. The handshake should be removed from it.
    pub async fn manage_peer_incoming(
        &self,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
        mut incoming: CheckedIncomingConnection,
        have_broadcast: tokio::sync::broadcast::Receiver<ValidPieceIndex>,
    ) -> Result<()> {
        use tokio::io::AsyncWriteExt;

        let rwtimeout = self
            .options
            .read_write_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        if incoming.handshake.info_hash != self.info_hash {
            return Err(Error::WrongInfoHash);
        }

        if incoming.handshake.peer_id == self.peer_id {
            return Err(Error::ConnectingToOurselves);
        }

        trace!(
            "incoming connection: id={:?}",
            try_decode_peer_id(incoming.handshake.peer_id)
        );

        let mut write_buf = Box::new([0u8; MAX_MSG_LEN]);
        if !incoming.greeted {
            let my_handshake = Handshake::new(self.info_hash, self.peer_id);
            let hlen = my_handshake.serialize_unchecked_len(&mut *write_buf);
            with_timeout(
                "writing handshake",
                rwtimeout,
                incoming
                    .writer
                    .write_all(&write_buf[..hlen])
                    .map_err(Error::WriteHandshake),
            )
            .await?;
        }

        // What the peer supports is in the peer's handshake, not in ours.
        let handshake_supports_extended = incoming.handshake.supports_extended();

        self.handler
            .on_handshake(incoming.handshake, incoming.kind)
            .map_err(Error::Anyhow)?;

        self.manage_peer(ManagePeerArgs {
            handshake_supports_extended,
            read_buf: incoming.read_buf,
            write_buf,
            read: incoming.reader,
            write: incoming.writer,
            outgoing_chan,
            have_broadcast,
        })
        .await
    }

    /// Connects over the given transport, or whichever answers first if there is none.
    async fn open(&self, kind: Option<ConnectionKind>) -> Result<Socket> {
        let connect_timeout = self
            .options
            .connect_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        let now = Instant::now();
        let socket = if self.utp_only {
            with_timeout(
                "connecting",
                connect_timeout.max(HOLEPUNCH_CONNECT_TIMEOUT),
                self.connector.connect_utp(self.addr),
            )
            .await?
        } else {
            with_timeout("connecting", connect_timeout, async {
                match kind {
                    Some(kind) => self.connector.connect_over(kind, self.addr).await,
                    None => self.connector.connect(self.addr).await,
                }
            })
            .await?
        };
        self.handler.on_connected(now.elapsed());
        Ok(socket)
    }

    /// Swaps handshakes over a new connection, encrypted (MSE) or not.
    async fn handshake(&self, socket: Socket, encrypted: bool) -> Result<Greeted> {
        use tokio::io::AsyncWriteExt;
        let rwtimeout = self.rwtimeout();
        let (ckind, mut read, mut write) = socket;

        if encrypted {
            let e = crate::mse::initiate(
                read,
                write,
                self.info_hash,
                crate::mse::CRYPTO_PLAIN | crate::mse::CRYPTO_RC4,
                rwtimeout,
            )
            .await
            .map_err(Error::Anyhow)?;
            read = e.reader;
            write = e.writer;
        }

        let mut write_buf = Box::new([0u8; MAX_MSG_LEN]);
        let handshake = Handshake::new(self.info_hash, self.peer_id);
        let hsz = handshake.serialize_unchecked_len(&mut *write_buf);
        with_timeout(
            "writing",
            rwtimeout,
            write
                .write_all(&write_buf[..hsz])
                .map_err(Error::WriteHandshake),
        )
        .await?;

        let mut read_buf = ReadBuf::new();
        let h = read_buf.read_handshake(&mut read, rwtimeout).await?;
        Ok((ckind, read, write, read_buf, h, write_buf))
    }

    fn rwtimeout(&self) -> Duration {
        self.options
            .read_write_timeout
            .unwrap_or_else(|| Duration::from_secs(10))
    }

    /// Another connection to a silent peer, encrypted and `delay` from now.
    async fn retry_silent(&self, kind: ConnectionKind, delay: Duration) -> Result<Greeted> {
        tokio::time::sleep(delay).await;
        let _permit = self.connector.handshake_retries.acquire().await;
        let socket = self.open(Some(kind)).await?;
        self.handshake(socket, true).await
    }

    /// Plaintext first. A peer that hangs up on it may take only encrypted connections
    /// (MSE): ask again encrypted, and remember it for next time.
    ///
    /// Silence is what a network that drops BitTorrent it recognizes looks like, so then
    /// more connections go out next to the first: encrypted, and a little later encrypted
    /// over the other transport. The first stays, as the peer may only be slow, and the
    /// time it is given is all the time there is: a dead peer holds its slot no longer.
    async fn greet(&self) -> Result<Greeted> {
        let mse_first = self.connector.prefers_mse(&self.addr);
        let socket = self.open(None).await?;
        let kind = socket.0;
        let first = self.handshake(socket, mse_first);
        tokio::pin!(first);

        let early = tokio::select! {
            r = &mut first => Some(r),
            _ = tokio::time::sleep(HANDSHAKE_SILENCE) => None,
        };
        let res = match early {
            Some(Err(e)) if !mse_first && hung_up(&e) => {
                let retry = async {
                    let socket = self.open(None).await?;
                    self.handshake(socket, true).await
                };
                return match retry.await {
                    Ok(r) => {
                        self.took_encrypted();
                        Ok(r)
                    }
                    Err(_) => Err(e),
                };
            }
            Some(r) => return r,
            None => {
                let mut retries = Vec::with_capacity(2);
                if !mse_first {
                    retries.push(Box::pin(self.retry_silent(kind, Duration::ZERO)));
                }
                if !self.utp_only
                    && let Some(other) = self.connector.other_transport(kind)
                {
                    let delay = if mse_first {
                        Duration::ZERO
                    } else {
                        HANDSHAKE_SILENCE
                    };
                    retries.push(Box::pin(self.retry_silent(other, delay)));
                }
                if retries.is_empty() {
                    return first.await;
                }
                let retries = with_timeout(
                    "handshake retry",
                    self.rwtimeout(),
                    futures::future::select_ok(retries).map_ok(|(r, _)| r),
                );
                tokio::pin!(retries);
                tokio::select! {
                    biased;
                    r = &mut first => match r {
                        Err(e) if hung_up(&e) => retries.await.map_err(|_| e),
                        r => return r,
                    },
                    r = &mut retries => match r {
                        Ok(r) => Ok(r),
                        Err(_) => return first.await,
                    },
                }
            }
        };
        if res.is_ok() && !mse_first {
            self.took_encrypted();
        }
        res
    }

    fn took_encrypted(&self) {
        self.connector.remember_mse(self.addr);
        self.handler.on_encrypted_only();
    }

    pub async fn manage_peer_outgoing(
        &self,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
        have_broadcast: tokio::sync::broadcast::Receiver<ValidPieceIndex>,
    ) -> Result<()> {
        let (ckind, read, write, read_buf, h, write_buf) = self.greet().await?;

        async move {
            let handshake_supports_extended = h.supports_extended();
            trace!(
                peer_id=?h.peer_id,
                decoded_id=?try_decode_peer_id(h.peer_id),
                "connected",
            );
            if h.info_hash != self.info_hash {
                return Err(Error::WrongInfoHash);
            }

            if h.peer_id == self.peer_id {
                return Err(Error::ConnectingToOurselves);
            }

            self.handler.on_handshake(h, ckind).map_err(Error::Anyhow)?;

            self.manage_peer(ManagePeerArgs {
                handshake_supports_extended,
                read_buf,
                write_buf,
                read,
                write,
                outgoing_chan,
                have_broadcast,
            })
            .await
        }
        .instrument(trace_span!("", kind=%ckind))
        .await
    }

    /// Connect and swap handshakes, and leave the rest to whoever gets the connection.
    pub async fn dial_for_metadata(&self) -> Result<CheckedIncomingConnection> {
        let started = Instant::now();
        let (kind, reader, writer, read_buf, handshake, _) = self.greet().await?;
        if handshake.info_hash != self.info_hash {
            return Err(Error::WrongInfoHash);
        }
        if handshake.peer_id == self.peer_id {
            return Err(Error::ConnectingToOurselves);
        }
        Ok(CheckedIncomingConnection {
            kind,
            addr: self.addr,
            reader,
            writer,
            read_buf,
            handshake,
            greeted: true,
            dialled: true,
            answered_in: started.elapsed(),
        })
    }

    async fn manage_peer(&self, args: ManagePeerArgs) -> Result<()> {
        let ManagePeerArgs {
            handshake_supports_extended,
            mut read_buf,
            mut write_buf,
            mut read,
            mut write,
            mut outgoing_chan,
            mut have_broadcast,
        } = args;

        use tokio::io::AsyncWriteExt;

        let rwtimeout = self
            .options
            .read_write_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        let extended_handshake: RwLock<Option<PeerExtendedMessageIds>> = RwLock::new(None);
        let extended_handshake_ref = &extended_handshake;
        let supports_extended = handshake_supports_extended;

        if supports_extended {
            let mut my_extended = ExtendedHandshake::new();
            my_extended.v = Some(ByteBuf(self.handler.client_name_and_version().as_bytes()));
            my_extended.yourip = Some(self.addr.ip().into());
            self.handler
                .update_my_extended_handshake(&mut my_extended)
                .map_err(Error::Anyhow)?;
            let my_extended = Message::Extended(ExtendedMessage::Handshake(my_extended));
            trace!("sending extended handshake: {:?}", &my_extended);
            let esz = my_extended.serialize(&mut *write_buf, &Default::default)?;
            with_timeout(
                "writing extended handshake",
                rwtimeout,
                write.write_all(&write_buf[..esz]).map_err(Error::Write),
            )
            .await?;
        }

        let writer = async move {
            let keep_alive_interval = self
                .options
                .keep_alive_interval
                .unwrap_or_else(|| Duration::from_secs(120));

            if self.handler.should_send_bitfield() {
                let len = self
                    .handler
                    .serialize_bitfield_message_to_buf(&mut *write_buf)
                    .map_err(Error::Anyhow)?;
                with_timeout(
                    "writing bitfield",
                    rwtimeout,
                    write.write_all(&write_buf[..len]).map_err(Error::Write),
                )
                .await?;
                trace!("sent bitfield");
            }

            // A peer starts out choked (BEP-3), and stays so while the session's upload
            // switch is off. Read after the bitfield and marked seen, so that a flip from
            // here on wakes the arm in the loop below rather than being missed between
            // the read and the loop.
            let mut upload_enabled = self.upload_enabled.clone();
            let mut am_choking = !upload_enabled
                .as_mut()
                .is_none_or(|rx| *rx.borrow_and_update());
            if !am_choking {
                let len = Message::Unchoke.serialize(&mut *write_buf, &Default::default)?;
                with_timeout(
                    "writing",
                    rwtimeout,
                    write.write_all(&write_buf[..len]).map_err(Error::Write),
                )
                .await?;
                trace!("sent unchoke");
            }

            let mut broadcast_closed = false;
            // Taken off the channel while collecting block requests, and next in turn.
            let mut held: Option<WriterRequest> = None;

            loop {
                let req = loop {
                    if let Some(req) = held.take() {
                        break req;
                    }
                    break tokio::select! {
                        r = have_broadcast.recv(), if !broadcast_closed => match r {
                            Ok(id) => {
                                if self.handler.should_transmit_have(id) {
                                     WriterRequest::Message(Message::Have(id.get()))
                                } else {
                                    continue
                                }
                            },
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                broadcast_closed = true;
                                debug!("broadcast channel closed, will not poll it anymore");
                                continue
                            },
                            _ => continue
                        },
                        enabled = upload_switch_flipped(&mut upload_enabled) => {
                            if enabled == am_choking {
                                am_choking = !enabled;
                                WriterRequest::Message(if am_choking { Message::Choke } else { Message::Unchoke })
                            } else {
                                continue
                            }
                        },
                        r = timeout(keep_alive_interval, outgoing_chan.recv()) => match r {
                            Ok(Some(msg)) => msg,
                            Ok(None) => {
                                return Err(Error::TorrentIsNotLive);
                            }
                            Err(_) => WriterRequest::Message(Message::KeepAlive),
                        }
                    };
                };

                tokio::task::yield_now().await;

                let mut uploaded_add = None;

                trace!("about to send: {:?}", &req);
                let ext_msg_ids = &|| {
                    extended_handshake_ref
                        .read()
                        .as_ref()
                        .map(|e| *e)
                        .unwrap_or_default()
                };

                let collect_requests = matches!(req, WriterRequest::Message(Message::Request(_)));

                let mut len = match req {
                    // Queued by the upload scheduler before the switch went off, and behind
                    // the Choke that told the peer its requests are dropped.
                    WriterRequest::ReadChunkRequest(_) if am_choking => continue,
                    WriterRequest::Message(msg) => msg.serialize(&mut *write_buf, ext_msg_ids)?,
                    WriterRequest::Have(id) => {
                        if !self.handler.should_transmit_have(id) {
                            continue;
                        }
                        Message::Have(id.get()).serialize(&mut *write_buf, ext_msg_ids)?
                    }
                    WriterRequest::UtMetadata(utm) => {
                        Message::Extended(ExtendedMessage::UtMetadata(utm.as_borrowed()))
                            .serialize(&mut *write_buf, ext_msg_ids)?
                    }
                    WriterRequest::UtPex(ut_pex) => {
                        Message::Extended(ExtendedMessage::UtPex(ut_pex.as_borrowed()))
                            .serialize(&mut *write_buf, ext_msg_ids)?
                    }
                    WriterRequest::UtHolepunch(m) => {
                        Message::Extended(ExtendedMessage::UtHolepunch(m))
                            .serialize(&mut *write_buf, ext_msg_ids)?
                    }
                    WriterRequest::ReadChunkRequest(chunk) => {
                        #[allow(unused_mut)]
                        let mut skip_reading_for_e2e_tests = false;

                        #[cfg(test)]
                        {
                            use tracing::warn;
                            // This is poor-mans fault injection for running e2e tests.
                            use crate::tests::test_util::TestPeerMetadata;
                            let tpm = TestPeerMetadata::from_peer_id(self.peer_id);
                            use rand::RngExt;
                            if rand::rng().random_bool(tpm.disconnect_probability()) {
                                return Err(Error::TestDisconnect);
                            }

                            #[allow(clippy::cast_possible_truncation)]
                            let sleep_ms = (rand::rng().random::<f64>()
                                * (tpm.max_random_sleep_ms as f64))
                                as u64;
                            if sleep_ms > 0 {
                                tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                            }

                            if rand::rng().random_bool(tpm.bad_data_probability()) {
                                warn!(
                                    "will NOT actually read the data to simulate a malicious peer that sends garbage"
                                );
                                write_buf.fill(0);
                                skip_reading_for_e2e_tests = true;
                            }
                        }

                        // this whole section is an optimization
                        let preamble_len = serialize_piece_preamble(&chunk, &mut *write_buf);
                        let full_len = preamble_len + chunk.size as usize;
                        if !skip_reading_for_e2e_tests {
                            self.spawner
                                .block_in_place_with_semaphore(|| {
                                    self.handler
                                        .read_chunk(&chunk, &mut write_buf[preamble_len..full_len])
                                })
                                .await
                                .map_err(Error::ReadChunk)?;
                        }

                        uploaded_add = Some(chunk.size);
                        full_len
                    }
                    WriterRequest::Disconnect(res) => {
                        trace!("disconnect requested, closing writer");
                        match res {
                            Ok(()) => return Err(Error::Disconnect),
                            Err(e) => return Err(Error::DisconnectWithSource(e)),
                        }
                    }
                };

                // Without Nagle every write is a packet, and requests come in runs: those
                // already queued go out together.
                if collect_requests {
                    for _ in 1..MAX_REQUESTS_PER_WRITE {
                        match outgoing_chan.try_recv() {
                            Ok(WriterRequest::Message(msg @ Message::Request(_))) => {
                                len += msg.serialize(&mut write_buf[len..], ext_msg_ids)?;
                            }
                            Ok(other) => {
                                held = Some(other);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                }

                with_timeout(
                    "writing",
                    rwtimeout,
                    write.write_all(&write_buf[..len]).map_err(Error::Write),
                )
                .await?;

                if let Some(uploaded_add) = uploaded_add {
                    self.handler.on_uploaded_bytes(uploaded_add)
                }
            }

            // For type inference.
            #[allow(unreachable_code)]
            Ok::<_, Error>(())
        };

        let reader = async move {
            let mut messages = 0u32;
            loop {
                let message = read_buf
                    .read_message_patient(
                        &mut read,
                        rwtimeout,
                        || self.handler.is_idle(),
                        IDLE_PEER_TIMEOUT,
                    )
                    .await?;
                trace!("received: {:?}", &message);

                // Let others run now and then. Not at every message: a wait for the next one
                // comes after most of them anyway, and a yield costs a turn of the scheduler
                // and a poll of every socket.
                messages = messages.wrapping_add(1);
                if messages.is_multiple_of(YIELD_EVERY) {
                    tokio::task::yield_now().await;
                }

                if let Message::Extended(ExtendedMessage::Handshake(h)) = &message {
                    *extended_handshake_ref.write() = Some(h.peer_extended_messages());
                    self.handler
                        .on_extended_handshake(h)
                        .map_err(Error::Anyhow)?;
                } else {
                    self.handler
                        .on_received_message(message)
                        .await
                        .map_err(Error::Anyhow)?;
                }
            }

            // For type inference.
            #[allow(unreachable_code)]
            Ok::<_, Error>(())
        };

        tokio::select! {
            r = reader => {
                if let Err(e) = r.as_ref() {
                    trace!("reader finished with error: {e:#}");
                } else {
                    trace!("reader finished without error");
                }
                r
            }
            r = writer => {
                if let Err(e) = r.as_ref() {
                    trace!("writer finished with error: {e:#}");
                } else {
                    trace!("writer finished without error");
                }
                r
            }
        }
    }
}
