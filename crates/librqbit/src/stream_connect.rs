use std::{net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, bail};
use librqbit_dualstack_sockets::ConnectOpts;
use librqbit_utp::{BindDevice, UtpSocketUdp};
use serde::Serialize;
use tracing::debug;

use crate::{
    Error, PeerConnectionOptions, Result,
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
    vectored_traits::AsyncReadVectoredIntoCompat,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ConnectionKind {
    #[serde(rename = "tcp")]
    Tcp,
    #[serde(rename = "utp")]
    Utp,
    #[serde(rename = "socks")]
    Socks,
}

impl std::fmt::Display for ConnectionKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConnectionKind::Tcp => f.write_str("tcp"),
            ConnectionKind::Utp => f.write_str("uTP"),
            ConnectionKind::Socks => f.write_str("socks"),
        }
    }
}

pub struct ConnectionOptions {
    // socks5://[username:password@]host:port
    // If set, all outgoing connections will go through the proxy over TCP.
    pub proxy_url: Option<String>,
    // TCP outgoing connections are enabled by default
    pub enable_tcp: bool,
    pub peer_opts: Option<PeerConnectionOptions>,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            enable_tcp: true,
            proxy_url: None,
            peer_opts: None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SocksProxyConfig {
    pub host: String,
    pub port: u16,
    pub username_password: Option<(String, String)>,
}

#[derive(Default, Debug, Clone)]
pub(crate) struct StreamConnectorArgs {
    pub enable_tcp: bool,
    pub socks_proxy_config: Option<SocksProxyConfig>,
    pub utp_socket: Option<Arc<UtpSocketUdp>>,
    pub bind_device: Option<BindDevice>,
    pub ipv4_only: bool,
}

impl SocksProxyConfig {
    /// socks5h:// resolves hostnames via the proxy; socks5:// resolves them locally.
    pub fn parse(url: &str) -> anyhow::Result<Self> {
        let url = ::url::Url::parse(url).context("invalid proxy URL")?;
        match url.scheme() {
            "socks5" | "socks5h" => {}
            other => anyhow::bail!("unsupported proxy URL scheme \"{other}\""),
        }
        let host = url.host_str().context("missing host")?;
        let port = url.port().context("missing port")?;
        let up = url
            .password()
            .map(|p| (url.username().to_owned(), p.to_owned()));
        Ok(Self {
            host: host.to_owned(),
            port,
            username_password: up,
        })
    }

    async fn connect(
        &self,
        addr: SocketAddr,
    ) -> tokio_socks::Result<(
        impl tokio::io::AsyncRead + Unpin + 'static,
        impl tokio::io::AsyncWrite + Unpin + 'static,
    )> {
        let proxy_addr = (self.host.as_str(), self.port);

        let stream = if let Some((username, password)) = self.username_password.as_ref() {
            tokio_socks::tcp::Socks5Stream::connect_with_password(
                proxy_addr,
                addr,
                username.as_str(),
                password.as_str(),
            )
            .await?
        } else {
            tokio_socks::tcp::Socks5Stream::connect(proxy_addr, addr).await?
        };

        Ok(tokio::io::split(stream))
    }
}

gen_stats!(SingleStatAtomic SingleStatSnapshot, [
    attempts u64,
    successes u64,
    errors u64
], []);
gen_stats!(PerFamilyAtomic PerFamilySnapshot, [], [
    v4 SingleStatAtomic SingleStatSnapshot,
    v6 SingleStatAtomic SingleStatSnapshot
]);
gen_stats!(ConnectStatsAtomic ConnectStatsSnapshot, [], [
    socks PerFamilyAtomic PerFamilySnapshot,
    tcp PerFamilyAtomic PerFamilySnapshot,
    utp PerFamilyAtomic PerFamilySnapshot
]);

#[derive(Debug)]
pub(crate) struct StreamConnector {
    proxy_config: Option<SocksProxyConfig>,
    enable_tcp: bool,
    bind_device: Option<BindDevice>,
    utp_socket: Option<Arc<librqbit_utp::UtpSocketUdp>>,
    stats: ConnectStatsAtomic,
    ipv4_only: bool,
    /// Peers that took us only encrypted (MSE): dialled encrypted first next time.
    mse_peers: parking_lot::Mutex<std::collections::HashSet<SocketAddr>>,
    dials: std::sync::atomic::AtomicUsize,
    /// Second connections to peers that do not answer the first, over the whole session:
    /// a queue of silent peers must not double the number of open sockets.
    pub handshake_retries: tokio::sync::Semaphore,
}

const MAX_HANDSHAKE_RETRIES: usize = 16;

/// One dial in this many tries uTP before TCP: introductions through NATs (BEP 55) work
/// only over uTP connections, and with TCP always first there would be hardly any.
const UTP_FIRST_EVERY: usize = 4;

/// What the transport that is not preferred waits before it is tried too.
const SECOND_TRANSPORT_DELAY: Duration = Duration::from_millis(250);

/// What TCP waits in a dial that prefers uTP. Over the same path uTP wins with any head
/// start; and a near peer that has no uTP must not wait so long that farther ones take all
/// the places ([`crate::ManagedTorrent::set_live_limit`]): one dial in four did, and now and
/// then it was the one to the fastest peer of the swarm.
const UTP_HEAD_START: Duration = Duration::from_millis(50);

/// The uTP socket sends a SYN once, so a lost one -- and the first one through a NAT
/// usually is -- takes a new attempt.
const UTP_SYN_WAITS: [Duration; 4] = [
    Duration::from_millis(1000),
    Duration::from_millis(1500),
    Duration::from_millis(2000),
    Duration::from_millis(2500),
];

impl StreamConnector {
    pub async fn new(config: StreamConnectorArgs) -> anyhow::Result<Self> {
        #[allow(clippy::single_match)]
        match (
            config.socks_proxy_config.is_some(),
            config.enable_tcp,
            config.utp_socket.is_some(),
        ) {
            (false, false, false) => {
                bail!("no way to connect to peers, enable TCP, uTP or socks proxy")
            }
            _ => {
                // TODO: maybe validate other combinations. For now there's no way to disable TCP
            }
        }

        Ok(Self {
            proxy_config: config.socks_proxy_config,
            enable_tcp: config.enable_tcp,
            utp_socket: config.utp_socket,
            bind_device: config.bind_device,
            stats: Default::default(),
            ipv4_only: config.ipv4_only,
            mse_peers: Default::default(),
            dials: Default::default(),
            handshake_retries: tokio::sync::Semaphore::new(MAX_HANDSHAKE_RETRIES),
        })
    }

    fn get_stat(&self, kind: ConnectionKind, is_v6: bool) -> &SingleStatAtomic {
        let stat = match kind {
            ConnectionKind::Tcp => &self.stats.tcp,
            ConnectionKind::Utp => &self.stats.utp,
            ConnectionKind::Socks => &self.stats.socks,
        };
        if is_v6 { &stat.v6 } else { &stat.v4 }
    }

    async fn with_stat<R, E>(
        &self,
        kind: ConnectionKind,
        is_v6: bool,
        fut: impl Future<Output = std::result::Result<R, E>>,
    ) -> std::result::Result<R, E> {
        let stat = self.get_stat(kind, is_v6);
        stat.attempts(1);
        fut.await
            .inspect(|_| stat.successes(1))
            .inspect_err(|_| stat.errors(1))
    }

    async fn tcp_connect(
        &self,
        addr: SocketAddr,
    ) -> librqbit_dualstack_sockets::Result<tokio::net::TcpStream> {
        self.with_stat(
            ConnectionKind::Tcp,
            addr.is_ipv6(),
            librqbit_dualstack_sockets::tcp_connect(
                addr,
                ConnectOpts {
                    // Setting source port doesn't work with cloudflare warp on linux
                    // source_port: self.tcp_source_port,
                    source_port: None,
                    bind_device: self.bind_device.as_ref(),
                },
            ),
        )
        .await
        .inspect(|s| {
            let _ = s.set_nodelay(true);
        })
    }

    pub fn prefers_mse(&self, addr: &SocketAddr) -> bool {
        self.mse_peers.lock().contains(addr)
    }

    pub fn remember_mse(&self, addr: SocketAddr) {
        let mut g = self.mse_peers.lock();
        if g.len() >= 65536 {
            g.clear();
        }
        g.insert(addr);
    }

    pub fn stats(&self) -> &ConnectStatsAtomic {
        &self.stats
    }

    /// The port uTP dials leave from, if uTP is on.
    pub fn utp_port(&self) -> Option<u16> {
        self.utp_socket.as_ref().map(|s| s.bind_addr().port())
    }

    async fn utp_connect(
        &self,
        sock: &Arc<UtpSocketUdp>,
        addr: SocketAddr,
    ) -> std::result::Result<librqbit_utp::UtpStream, librqbit_utp::Error> {
        self.with_stat(ConnectionKind::Utp, addr.is_ipv6(), async {
            for wait in UTP_SYN_WAITS {
                if let Ok(r) = tokio::time::timeout(wait, sock.connect(addr)).await {
                    return r;
                }
            }
            sock.connect(addr).await
        })
        .await
    }

    /// Over uTP and nothing else: how a peer behind a NAT is reached when a third peer
    /// introduces us (BEP 55).
    pub async fn connect_utp(
        &self,
        addr: SocketAddr,
    ) -> Result<(ConnectionKind, BoxAsyncReadVectored, BoxAsyncWrite)> {
        let sock = self.utp_socket.as_ref().ok_or(Error::ConnectDisabled)?;
        let (r, w) = self
            .utp_connect(sock, addr)
            .await
            .map_err(Error::UtpConnect)?
            .split();
        Ok((ConnectionKind::Utp, Box::new(r), Box::new(w)))
    }

    /// Over the given transport and nothing else.
    pub async fn connect_over(
        &self,
        kind: ConnectionKind,
        addr: SocketAddr,
    ) -> Result<(ConnectionKind, BoxAsyncReadVectored, BoxAsyncWrite)> {
        match kind {
            ConnectionKind::Tcp => {
                let (r, w) = self
                    .tcp_connect(addr)
                    .await
                    .map_err(Error::TcpConnect)?
                    .into_split();
                Ok((kind, Box::new(r), Box::new(w)))
            }
            ConnectionKind::Utp => self.connect_utp(addr).await,
            // With a proxy `connect` knows no other way.
            ConnectionKind::Socks => self.connect(addr).await,
        }
    }

    /// The transport to try when a connection over `kind` stays silent.
    pub fn other_transport(&self, kind: ConnectionKind) -> Option<ConnectionKind> {
        match kind {
            ConnectionKind::Tcp if self.utp_socket.is_some() => Some(ConnectionKind::Utp),
            ConnectionKind::Utp if self.enable_tcp => Some(ConnectionKind::Tcp),
            _ => None,
        }
    }

    pub async fn connect(
        &self,
        addr: SocketAddr,
    ) -> Result<(ConnectionKind, BoxAsyncReadVectored, BoxAsyncWrite)> {
        if addr.port() == 0 {
            return Err(Error::Anyhow(anyhow::anyhow!(
                "invalid peer address (port 0): {}",
                addr
            )));
        }

        if self.ipv4_only && addr.is_ipv6() {
            return Err(Error::Anyhow(anyhow::anyhow!(
                "ipv6 disabled, skipping connection to {}",
                addr
            )));
        }

        if let Some(proxy) = self.proxy_config.as_ref() {
            let (r, w) = self
                .with_stat(ConnectionKind::Socks, addr.is_ipv6(), proxy.connect(addr))
                .await?;
            debug!(?addr, "connected through SOCKS5");
            return Ok((
                ConnectionKind::Socks,
                Box::new(r.into_vectored_compat()),
                Box::new(w),
            ));
        }

        // Try to connect over TCP first. If in SECOND_TRANSPORT_DELAY we haven't connected, try uTP also (if configured).
        // Whoever connects first wins. Some dials go the other way round: UTP_FIRST_EVERY.
        let utp_first = self.enable_tcp
            && self.utp_socket.is_some()
            && self
                .dials
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                % UTP_FIRST_EVERY
                == UTP_FIRST_EVERY - 1;
        let utp_failed_notify = tokio::sync::Notify::new();

        let tcp_connect = async {
            if !self.enable_tcp {
                return Ok(None);
            }
            if utp_first {
                tokio::select! {
                    _ = utp_failed_notify.notified() => {},
                    _ = tokio::time::sleep(UTP_HEAD_START) => {}
                }
            }
            let conn = self.tcp_connect(addr).await?;
            debug!(?addr, "connected over TCP");
            Ok::<_, librqbit_dualstack_sockets::Error>(Some(conn))
        };

        let tcp_failed_notify = tokio::sync::Notify::new();

        let utp_connect = async {
            let sock = match self.utp_socket.as_ref() {
                Some(sock) => sock,
                None => return Ok(None),
            };

            // Give TCP priority as it's more mature and simpler.
            if self.enable_tcp && !utp_first {
                // wait until either SECOND_TRANSPORT_DELAY has passed or TCP failed.
                tokio::select! {
                    _ = tcp_failed_notify.notified() => {},
                    _ = tokio::time::sleep(SECOND_TRANSPORT_DELAY) => {}
                }
            }

            let conn = self.utp_connect(sock, addr).await?;

            debug!(?addr, "connected over uTP");
            Ok(Some(conn))
        };

        tokio::pin!(tcp_connect);
        tokio::pin!(utp_connect);

        let mut tcp_err: Option<Option<librqbit_dualstack_sockets::Error>> = None;
        let mut utp_err: Option<Option<librqbit_utp::Error>> = None;

        // wait until all fail, or one succeeds.
        loop {
            if let (Some(tcp), Some(utp)) = (tcp_err.as_mut(), utp_err.as_mut()) {
                match (tcp.take(), utp.take()) {
                    (Some(tcp), Some(utp)) => return Err(Error::Connect { tcp, utp }),
                    (Some(tcp), None) => return Err(Error::TcpConnect(tcp)),
                    (None, Some(utp)) => return Err(Error::UtpConnect(utp)),
                    (None, None) => return Err(Error::ConnectDisabled),
                }
            }
            tokio::select! {
                tcp_res = &mut tcp_connect, if tcp_err.is_none() => {
                    match tcp_res {
                        Ok(Some(stream)) => {
                            let (r, w) = stream.into_split();
                            return Ok((ConnectionKind::Tcp, Box::new(r), Box::new(w)));
                        },
                        Ok(None) => {
                            tcp_err = Some(None);
                            tcp_failed_notify.notify_waiters();
                        }
                        Err(e) => {
                            tcp_err = Some(Some(e));
                            tcp_failed_notify.notify_waiters();
                        }
                    }
                },
                utp_res = &mut utp_connect, if utp_err.is_none() => {
                    match utp_res {
                        Ok(Some(stream)) => {
                            let (r, w) = stream.split();
                            return Ok((ConnectionKind::Utp, Box::new(r), Box::new(w)));
                        },
                        Ok(None) => {
                            utp_err = Some(None);
                            utp_failed_notify.notify_waiters();
                        }
                        Err(e) => {
                            utp_err = Some(Some(e));
                            utp_failed_notify.notify_waiters();
                        }
                    }
                },
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_socks5() {
        let c = SocksProxyConfig::parse("socks5://myhost:1234").unwrap();
        assert_eq!(c.host, "myhost");
        assert_eq!(c.port, 1234);
        assert_eq!(c.username_password, None);
    }

    #[test]
    fn test_parse_socks5h() {
        let c = SocksProxyConfig::parse("socks5h://myhost:1234").unwrap();
        assert_eq!(c.host, "myhost");
        assert_eq!(c.port, 1234);
    }

    #[test]
    fn test_parse_with_password() {
        let c = SocksProxyConfig::parse("socks5h://user:pass@myhost:1234").unwrap();
        assert_eq!(c.host, "myhost");
        assert_eq!(c.port, 1234);
        assert_eq!(
            c.username_password,
            Some(("user".to_owned(), "pass".to_owned()))
        );
    }

    #[test]
    fn test_parse_rejects_other_schemes() {
        for url in [
            "http://myhost:1234",
            "socks4://myhost:1234",
            "socks4a://myhost:1234",
        ] {
            assert!(SocksProxyConfig::parse(url).is_err(), "should reject {url}");
        }
    }

    #[test]
    fn test_parse_rejects_garbage() {
        assert!(SocksProxyConfig::parse("not a url").is_err());
        assert!(SocksProxyConfig::parse("socks5://").is_err());
    }
}
