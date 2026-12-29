//! One client, from its first byte to its last query.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use bytes::BytesMut;
use tl_core::{Error, Result, runtime};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;

use super::PgWireConfig;
use super::codec::{self, ClientMessage, StartupPacket, TEXT, read_message, read_startup};
use super::rows::Reply;
use crate::backend::GatewayBackend;
use crate::limits::{TokenLimits, TokenUsage};
use crate::session::{GatewaySession, enforce_batch_budgets, timed_out};
use crate::sql::{SERVER_VERSION, SqlAction, SqlGuardError, analyze};

/// Replies go out in pieces of about this size. A buffer that a large row made much larger is given back.
const KEPT_BUFFER: usize = 1 << 20;

const GREETING: [(&str, &str); 7] = [
    ("server_version", SERVER_VERSION),
    ("server_encoding", "UTF8"),
    ("client_encoding", "UTF8"),
    ("DateStyle", "ISO, MDY"),
    ("standard_conforming_strings", "on"),
    ("transaction_read_only", "on"),
    ("is_superuser", "off"),
];

/// What a client learns about a failure.
struct Refusal {
    sqlstate: &'static str,
    message: String,
}

impl Refusal {
    fn new(sqlstate: &'static str, message: impl Into<String>) -> Self {
        Self { sqlstate, message: message.into() }
    }
}

impl From<SqlGuardError> for Refusal {
    fn from(error: SqlGuardError) -> Self {
        Self::new(error.sqlstate, error.message)
    }
}

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        let sqlstate = match &error {
            Error::PermissionDenied(_) => "42501",
            Error::NotFound(_) | Error::VersionGone(_) => "42P01",
            Error::Definition(_) | Error::Schema(_) | Error::Planning(_) => "42601",
            Error::RateLimited(_) => "53400",
            Error::Runtime(message) if message.contains("timed out") => "57014",
            Error::Runtime(message) if message.contains("budget exceeded") => "54000",
            Error::Runtime(_) | Error::Call(_) | Error::PlanStale => "XX000",
        };
        Self::new(sqlstate, error.to_string())
    }
}

/// A stream with the replies that it has not taken yet.
struct Connection<S> {
    io: S,
    out: BytesMut,
    /// How long the client may take to accept a reply.
    patience: Duration,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Connection<S> {
    fn error(&mut self, refusal: &Refusal) -> Result<()> {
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

    /// Say why, and close.
    async fn refuse(mut self, refusal: Refusal) -> Result<()> {
        self.error(&refusal)?;
        self.flush().await
    }
}

pub(super) struct Server<B> {
    pub tls: Option<TlsAcceptor>,
    pub backend: Arc<B>,
    pub config: PgWireConfig,
    pub limits: TokenLimits,
}

impl<B: GatewayBackend> Server<B> {
    pub async fn serve(self: Arc<Self>, stream: TcpStream) {
        // An error here means that the client left or does not speak the protocol. Nobody is there to tell.
        let _ = self.negotiate(stream).await;
    }

    fn connection<S>(&self, io: S) -> Connection<S> {
        Connection { io, out: BytesMut::new(), patience: self.config.handshake_timeout }
    }

    /// One step of the handshake, or of the check whether a client is still welcome.
    async fn step<T>(&self, step: impl Future<Output = T>) -> Result<T> {
        timeout(self.config.handshake_timeout, step).await.map_err(runtime)
    }

    async fn negotiate(&self, mut stream: TcpStream) -> Result<()> {
        stream.set_nodelay(true).map_err(runtime)?;
        // A client may ask for each of the two kinds of encryption before it starts.
        for _ in 0..3 {
            match (self.step(read_startup(&mut stream)).await??, &self.tls) {
                (StartupPacket::Ssl, Some(tls)) => {
                    self.step(stream.write_all(b"S")).await?.map_err(runtime)?;
                    let mut stream = self.step(tls.accept(stream)).await?.map_err(runtime)?;
                    let packet = self.step(read_startup(&mut stream)).await??;
                    return self.start(self.connection(stream), packet).await;
                }
                (StartupPacket::Ssl | StartupPacket::GssEncryption, _) => {
                    self.step(stream.write_all(b"N")).await?.map_err(runtime)?;
                }
                (StartupPacket::Startup(_) | StartupPacket::Unsupported(_), Some(_)) => {
                    let refusal = Refusal::new("28000", "SSL connection required");
                    return self.connection(stream).refuse(refusal).await;
                }
                (packet, _) => return self.start(self.connection(stream), packet).await,
            }
        }
        Ok(())
    }

    /// Authenticate a client whose connection is as safe as it gets.
    async fn start<S>(&self, mut client: Connection<S>, packet: StartupPacket) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let parameters = match packet {
            StartupPacket::Startup(parameters) => parameters,
            StartupPacket::Cancel => return Ok(()),
            StartupPacket::Ssl | StartupPacket::GssEncryption => {
                return client.refuse(Refusal::new("08P01", "unexpected encryption request")).await;
            }
            StartupPacket::Unsupported(code) => {
                let message = format!("unsupported PostgreSQL protocol version {code}");
                return client.refuse(Refusal::new("0A000", message)).await;
            }
        };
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
        codec::authenticated(&mut client.out)?;
        for (name, value) in GREETING {
            codec::parameter(&mut client.out, name, value)?;
        }
        codec::backend_key(&mut client.out)?;
        codec::ready(&mut client.out)?;
        client.flush().await?;
        client.patience = self.config.idle_timeout;
        // From here on, the client stays on the branch it connected to.
        self.queries(client, &token, &session.database()).await
    }

    /// What a token may read now.
    async fn authorize(&self, token: &str, database: &str) -> std::result::Result<GatewaySession, Refusal> {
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

    async fn queries<S>(&self, mut client: Connection<S>, token: &str, database: &str) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let usage = self.limits.of(token);
        // After an error in the extended protocol, everything up to the next Sync belongs to what failed.
        let mut failed = false;
        loop {
            let message = timeout(self.config.idle_timeout, read_message(&mut client.io)).await;
            match message.map_err(runtime)?? {
                ClientMessage::Terminate => return Ok(()),
                ClientMessage::Sync => failed = false,
                ClientMessage::Query(sql) => {
                    // A client that goes on with a simple query waits for its answer, not for a Sync.
                    failed = false;
                    // The token may allow less than before, or nothing any more.
                    match self.authorize(token, database).await {
                        Ok(session) => self.answer(&mut client, &session, &usage, &sql).await?,
                        Err(refusal) => {
                            client.error(&refusal)?;
                            codec::ready(&mut client.out)?;
                            return client.flush().await;
                        }
                    }
                }
                _ if failed => continue,
                ClientMessage::Password(_) => {
                    client.error(&Refusal::new("08P01", "unexpected PasswordMessage"))?;
                }
                ClientMessage::Other(tag) => {
                    let message = format!("only simple queries are supported, not message {tag:#04x}");
                    client.error(&Refusal::new("0A000", message))?;
                    failed = b"PBDECH".contains(&tag);
                }
            }
            if !failed {
                codec::ready(&mut client.out)?;
            }
            client.flush().await?;
        }
    }

    /// Reply to one query. Only a lost connection is an error here.
    async fn answer<S>(
        &self,
        client: &mut Connection<S>,
        session: &GatewaySession,
        usage: &Arc<TokenUsage>,
        sql: &str,
    ) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let batches = match self.run(&mut client.out, session, usage, sql).await {
            Ok(Some(batches)) => batches,
            Ok(None) => return Ok(()),
            Err(refusal) => return client.error(&refusal),
        };
        let mut reply = match Reply::start(&mut client.out, &batches, session.quotas.max_query_bytes) {
            Ok(reply) => reply,
            Err(error) => return client.error(&error.into()),
        };
        loop {
            match reply.write(&mut client.out, KEPT_BUFFER) {
                Ok(true) => client.flush().await?,
                Ok(false) => return Ok(()),
                Err(error) => return client.error(&error.into()),
            }
        }
    }

    /// The result of a query, or `None` for one that is already answered in `out`.
    async fn run(
        &self,
        out: &mut BytesMut,
        session: &GatewaySession,
        usage: &Arc<TokenUsage>,
        sql: &str,
    ) -> std::result::Result<Option<Vec<RecordBatch>>, Refusal> {
        let quotas = &session.quotas;
        let limited = |limit| Refusal::new("53300", limit);
        // Even a statement that reads nothing has to be parsed.
        usage.count(quotas.max_qps).map_err(limited)?;
        let statement = match analyze(sql, session)? {
            SqlAction::Query { statement } => statement,
            SqlAction::Empty => {
                codec::empty_query(out)?;
                return Ok(None);
            }
            SqlAction::Probe { column, value } => {
                codec::columns(out, [(column, TEXT)].into_iter())?;
                codec::text_row(out, &value)?;
                codec::selected(out, 1)?;
                return Ok(None);
            }
        };
        let permit = usage.admit(quotas.max_concurrent_queries).map_err(limited)?;
        let limit = Duration::from_millis(quotas.query_timeout_ms.max(1));
        let result = timeout(limit, self.backend.execute_sql(session, &statement, permit)).await;
        let batches = result.map_err(|_| timed_out())??;
        // Other backends may not count.
        enforce_batch_budgets(&batches, quotas)?;
        Ok(Some(batches))
    }
}
