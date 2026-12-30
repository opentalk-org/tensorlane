//! One client, from its first byte to its last query.
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use tl_core::{Error, Result, invalid, runtime};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

use super::PgWireConfig;
use super::cancel::Cancels;
use super::codec::{self, StartupPacket, read_startup};
use super::messages::{ClientMessage, read_message};
use super::prepared::Prepared;
use super::query::User;
use super::refusal::Refusal;
use super::rows::Rows;
use crate::backend::GatewayBackend;
use crate::limits::TokenLimits;
use crate::session::GatewaySession;
use crate::sql::SERVER_VERSION;

/// Replies go out in pieces of about this size. A buffer that a large row made much larger is given back.
const KEPT_BUFFER: usize = 1 << 20;
/// For a client to say what it wants, encryption included.
const OPENING_TIMEOUT: Duration = Duration::from_secs(5);

const GREETING: [(&str, &str); 8] = [
    ("server_version", SERVER_VERSION),
    ("server_encoding", "UTF8"),
    ("client_encoding", "UTF8"),
    ("DateStyle", "ISO, MDY"),
    ("integer_datetimes", "on"),
    ("standard_conforming_strings", "on"),
    ("transaction_read_only", "on"),
    ("is_superuser", "off"),
];

/// A stream with the replies that it has not taken yet.
pub(super) struct Connection<S> {
    io: S,
    pub out: BytesMut,
    /// How long the client may take to accept a reply.
    patience: Duration,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Connection<S> {
    pub fn error(&mut self, refusal: &Refusal) -> Result<()> {
        codec::error(&mut self.out, refusal.sqlstate, &refusal.message)
    }

    async fn flush(&mut self) -> Result<()> {
        let write = async {
            self.io.write_all(&self.out).await?;
            self.io.flush().await
        };
        timeout(self.patience, write).await.map_err(runtime)?.map_err(runtime)?;
        self.out.clear();
        if self.out.capacity() > 2 * KEPT_BUFFER {
            self.out = BytesMut::new();
        }
        Ok(())
    }

    /// Send up to `max_rows` rows, or all for zero. Only a lost connection is the outer error.
    pub async fn rows(
        &mut self,
        rows: &mut Rows,
        max_rows: usize,
    ) -> Result<std::result::Result<(), Refusal>> {
        loop {
            match rows.write(&mut self.out, KEPT_BUFFER, max_rows) {
                Ok(true) => self.flush().await?,
                Ok(false) => return Ok(Ok(())),
                Err(error) => return Ok(Err(error.into())),
            }
        }
    }

    /// Say why, and close.
    async fn refuse(mut self, refusal: Refusal) -> Result<()> {
        self.error(&refusal)?;
        self.flush().await
    }
}

/// A client that said what it wants, on a connection that is as safe as it gets.
enum Opened {
    Plain(TcpStream, StartupPacket),
    Tls(Box<TlsStream<TcpStream>>, StartupPacket),
}

pub(super) struct Server<B> {
    pub tls: Option<TlsAcceptor>,
    pub backend: Arc<B>,
    pub config: PgWireConfig,
    /// Places for clients that want more than to cancel a query.
    pub clients: Arc<Semaphore>,
    pub limits: TokenLimits,
    pub cancels: Arc<Cancels>,
}

impl<B: GatewayBackend> Server<B> {
    pub async fn serve(self: Arc<Self>, stream: TcpStream, handshake: OwnedSemaphorePermit) {
        // An error here means that the client left or does not speak the protocol. Nobody is there to tell.
        let _ = self.negotiate(stream, handshake).await;
    }

    fn connection<S>(&self, io: S) -> Connection<S> {
        Connection { io, out: BytesMut::new(), patience: self.config.handshake_timeout }
    }

    /// One step of the handshake, or of the check whether a client is still welcome.
    async fn step<T>(&self, step: impl Future<Output = T>) -> Result<T> {
        timeout(self.config.handshake_timeout, step).await.map_err(runtime)
    }

    async fn negotiate(&self, stream: TcpStream, handshake: OwnedSemaphorePermit) -> Result<()> {
        let patience = self.config.handshake_timeout.min(OPENING_TIMEOUT);
        match timeout(patience, self.open_connection(stream)).await.map_err(runtime)?? {
            Opened::Tls(stream, packet) => self.start(self.connection(stream), packet, handshake).await,
            // Many clients never encrypt a request to cancel. Its key is good for nothing else.
            Opened::Plain(stream, packet)
                if self.tls.is_none() || matches!(packet, StartupPacket::Cancel(_)) =>
            {
                self.start(self.connection(stream), packet, handshake).await
            }
            Opened::Plain(stream, _) => {
                self.connection(stream).refuse(Refusal::new("28000", "SSL connection required")).await
            }
        }
    }

    async fn open_connection(&self, mut stream: TcpStream) -> Result<Opened> {
        stream.set_nodelay(true).map_err(runtime)?;
        // A client may ask for each of the two kinds of encryption before it starts.
        for _ in 0..3 {
            match (read_startup(&mut stream).await?, &self.tls) {
                (StartupPacket::Ssl, Some(tls)) => {
                    stream.write_all(b"S").await.map_err(runtime)?;
                    let mut stream = Box::new(tls.accept(stream).await.map_err(runtime)?);
                    let packet = read_startup(&mut stream).await?;
                    return Ok(Opened::Tls(stream, packet));
                }
                (StartupPacket::Ssl | StartupPacket::GssEncryption, _) => {
                    stream.write_all(b"N").await.map_err(runtime)?;
                }
                (packet, _) => return Ok(Opened::Plain(stream, packet)),
            }
        }
        Err(invalid("a client asks for encryption again and again"))
    }

    /// Do what a client wants, which has to authenticate for anything but a request to cancel.
    async fn start<S>(
        &self,
        mut client: Connection<S>,
        packet: StartupPacket,
        handshake: OwnedSemaphorePermit,
    ) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let parameters = match packet {
            StartupPacket::Startup(parameters) => parameters,
            StartupPacket::Cancel(key) => {
                self.cancels.cancel(key);
                return Ok(());
            }
            StartupPacket::Ssl | StartupPacket::GssEncryption => {
                return client.refuse(Refusal::new("08P01", "unexpected encryption request")).await;
            }
            StartupPacket::Unsupported(code) => {
                let message = format!("unsupported PostgreSQL protocol version {code}");
                return client.refuse(Refusal::new("0A000", message)).await;
            }
        };
        let Ok(_place) = self.clients.clone().try_acquire_owned() else {
            return client.refuse(Refusal::new("53300", "too many connections")).await;
        };
        drop(handshake);
        let database = parameters.get("database").or_else(|| parameters.get("user"));
        codec::ask_password(&mut client.out)?;
        client.flush().await?;
        let Ok(Ok(ClientMessage::Password(token))) = self.step(read_message(&mut client.io)).await else {
            return client.refuse(Refusal::new("28P01", "authentication password required")).await;
        };
        let database = database.map_or("", String::as_str);
        let session = match self.authorize(&token, database).await {
            Ok(session) => session,
            Err(refusal) => return client.refuse(refusal).await,
        };
        let connection = self.cancels.register()?;
        codec::authenticated(&mut client.out)?;
        for (name, value) in GREETING {
            codec::parameter(&mut client.out, name, value)?;
        }
        codec::backend_key(&mut client.out, connection.key)?;
        codec::ready(&mut client.out, false)?;
        client.flush().await?;
        client.patience = self.config.idle_timeout;
        // From here on, the client stays on the branch it connected to.
        let user = User { database: session.database(), usage: self.limits.of(&token), connection, token };
        self.queries(client, &user).await
    }

    /// What a token may read now.
    pub async fn authorize(
        &self,
        token: &str,
        database: &str,
    ) -> std::result::Result<GatewaySession, Refusal> {
        self.step(self.backend.authorize(token, database)).await.flatten().map_err(|error| {
            let sqlstate = match &error {
                Error::PermissionDenied(_) => Some("28P01"),
                Error::NotFound(_) => Some("3D000"),
                _ => None,
            };
            let refusal = Refusal::from(error);
            Refusal { sqlstate: sqlstate.unwrap_or(refusal.sqlstate), ..refusal }
        })
    }

    async fn queries<S>(&self, mut client: Connection<S>, user: &User) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut prepared = Prepared::default();
        // After an error in the extended protocol, everything up to the next Sync belongs to what failed.
        let mut failed = false;
        loop {
            let message = timeout(self.config.idle_timeout, read_message(&mut client.io)).await;
            match message.map_err(runtime)?? {
                ClientMessage::Terminate => return Ok(()),
                ClientMessage::Sync => failed = false,
                _ if failed => continue,
                ClientMessage::Query(sql) => {
                    if !self.answer(&mut client, user, &mut prepared, &sql).await? {
                        codec::ready(&mut client.out, false)?;
                        return client.flush().await;
                    }
                }
                ClientMessage::Flush => {
                    client.flush().await?;
                    continue;
                }
                ClientMessage::Password(_) => {
                    client.error(&Refusal::new("08P01", "unexpected PasswordMessage"))?;
                }
                ClientMessage::Other(tag) => {
                    let message = format!("message {tag:#04x} is not supported");
                    client.error(&Refusal::new("0A000", message))?;
                }
                message => {
                    let session = match self.authorize(&user.token, &user.database).await {
                        Ok(session) => session,
                        Err(refusal) => return client.refuse(refusal).await,
                    };
                    if let Err(refusal) =
                        self.extended(&mut client, &session, user, &mut prepared, message).await?
                    {
                        client.error(&refusal)?;
                        failed = true;
                    }
                    // Replies wait for a Sync or a Flush, so that a pipeline takes few packets.
                    if failed || client.out.len() >= KEPT_BUFFER {
                        client.flush().await?;
                    }
                    continue;
                }
            }
            codec::ready(&mut client.out, prepared.settle())?;
            client.flush().await?;
        }
    }
}
