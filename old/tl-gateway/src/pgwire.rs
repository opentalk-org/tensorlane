//! Read-only PostgreSQL wire protocol v3 TCP/TLS server.

use crate::{
    GatewayBackend, GatewaySession, enforce_batch_budgets,
    pgwire_codec::{
        ClientMessage, StartupPacket, encode_auth_cleartext, encode_auth_ok, encode_backend_key,
        encode_batch_rows, encode_command_complete, encode_empty_query, encode_error_response,
        encode_param_status, encode_probe_result, encode_ready_for_query, encode_row_description,
        error_sqlstate, flush_buf, read_message, read_startup,
    },
    pgwire_limits::{TokenLimits, TokenQuotaState},
    sql_guard::{self, SqlAction},
};
use bytes::BytesMut;
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicI32, Ordering},
    },
    time::Duration,
};
use tl_core::{Error, Result, runtime};
use tl_net::TlsAcceptor;
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, watch},
    task::JoinHandle,
    time::timeout,
};

/// Operational bounds for the PostgreSQL wire server.
#[derive(Clone, Debug)]
pub struct PgWireConfig {
    pub max_connections: usize,
    pub handshake_timeout: Duration,
    pub idle_timeout: Duration,
}

impl Default for PgWireConfig {
    fn default() -> Self {
        Self {
            max_connections: 128,
            handshake_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(300),
        }
    }
}

/// Running PostgreSQL wire server handle.
pub struct PgWireServer {
    addr: SocketAddr,
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl PgWireServer {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn shutdown(self) {
        let _ = self.shutdown.send(true);
        let _ = self.task.await;
    }
}

/// Bind and serve the read-only PostgreSQL wire v3 protocol on `listen`.
pub async fn serve_pgwire<B: GatewayBackend>(
    listen: SocketAddr,
    tls: Option<TlsAcceptor>,
    backend: Arc<B>,
    config: PgWireConfig,
) -> Result<PgWireServer> {
    let listener = TcpListener::bind(listen).await.map_err(runtime)?;
    let addr = listener.local_addr().map_err(runtime)?;
    let (shutdown, mut shutdown_rx) = watch::channel(false);
    let permits = Arc::new(Semaphore::new(config.max_connections.max(1)));
    let next_pid = Arc::new(AtomicI32::new(1000));
    let token_limits = Arc::new(TokenLimits::default());

    let task = tokio::spawn(async move {
        let mut active = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _peer)) = accepted else { continue };
                    let _ = stream.set_nodelay(true);
                    let Ok(permit) = permits.clone().try_acquire_owned() else {
                        drop(stream);
                        continue;
                    };
                    let backend = backend.clone();
                    let tls = tls.clone();
                    let cfg = config.clone();
                    let limits = token_limits.clone();
                    let pid = next_pid.fetch_add(1, Ordering::Relaxed);
                    let mut conn_stop = shutdown_rx.clone();
                    active.spawn(async move {
                        let _permit = permit;
                        tokio::select! {
                            _ = conn_stop.changed() => {}
                            _ = handle_tcp(stream, tls, backend, cfg, limits, pid) => {}
                        }
                    });
                }
            }
            while active.try_join_next().is_some() {}
        }
        active.shutdown().await;
    });

    Ok(PgWireServer { addr, shutdown, task })
}

async fn handle_tcp<B: GatewayBackend>(
    mut stream: TcpStream,
    tls: Option<TlsAcceptor>,
    backend: Arc<B>,
    cfg: PgWireConfig,
    limits: Arc<TokenLimits>,
    pid: i32,
) {
    let first = match timeout(cfg.handshake_timeout, read_startup(&mut stream)).await {
        Ok(Ok(Some(pkt))) => pkt,
        _ => return,
    };
    match first {
        StartupPacket::SslRequest => {
            if let Some(acceptor) = tls {
                if stream.write_all(b"S").await.is_err() || stream.flush().await.is_err() {
                    return;
                }
                let Ok(Ok(mut tls_stream)) = timeout(cfg.handshake_timeout, acceptor.accept(stream)).await
                else {
                    return;
                };
                let Ok(Ok(Some(pkt))) = timeout(cfg.handshake_timeout, read_startup(&mut tls_stream)).await
                else {
                    return;
                };
                run_session(&mut tls_stream, pkt, backend, cfg, limits, pid).await;
            } else {
                if stream.write_all(b"N").await.is_err() || stream.flush().await.is_err() {
                    return;
                }
                let Ok(Ok(Some(pkt))) = timeout(cfg.handshake_timeout, read_startup(&mut stream)).await
                else {
                    return;
                };
                run_session(&mut stream, pkt, backend, cfg, limits, pid).await;
            }
        }
        StartupPacket::CancelRequest => {}
        other if tls.is_some() => {
            let _ = other;
            let mut out = BytesMut::with_capacity(128);
            encode_error_response(&mut out, "28000", "SSL connection required");
            let _ = flush_buf(&mut stream, &mut out).await;
        }
        other => run_session(&mut stream, other, backend, cfg, limits, pid).await,
    }
}

async fn run_session<S, B>(
    io: &mut S,
    startup: StartupPacket,
    backend: Arc<B>,
    cfg: PgWireConfig,
    limits: Arc<TokenLimits>,
    pid: i32,
)
where
    S: AsyncRead + AsyncWrite + Unpin,
    B: GatewayBackend,
{
    let mut out = BytesMut::with_capacity(4096);
    let params = match startup {
        StartupPacket::Startup { params } => params,
        StartupPacket::CancelRequest => return,
        StartupPacket::SslRequest => {
            encode_error_response(&mut out, "08P01", "unexpected repeated SSLRequest");
            let _ = flush_buf(io, &mut out).await;
            return;
        }
        StartupPacket::Unsupported(code) => {
            encode_error_response(
                &mut out,
                "0A000",
                &format!("unsupported PostgreSQL protocol version {code}"),
            );
            let _ = flush_buf(io, &mut out).await;
            return;
        }
    };

    let database = params.get("database").or_else(|| params.get("user")).map(String::as_str).unwrap_or("");

    // Request CleartextPassword carrying the Tensorlane bearer/app/share token.
    encode_auth_cleartext(&mut out);
    if flush_buf(io, &mut out).await.is_err() {
        return;
    }

    let password = match timeout(cfg.handshake_timeout, read_message(io)).await {
        Ok(Ok(Some(ClientMessage::Password(pw)))) => pw,
        _ => {
            encode_error_response(&mut out, "28P01", "authentication password required");
            let _ = flush_buf(io, &mut out).await;
            return;
        }
    };

    let session = match backend.authorize(&password, database) {
        Ok(session) => session,
        Err(err) => {
            let sqlstate = match &err {
                Error::PermissionDenied(_) => "28P01",
                Error::NotFound(_) => "3D000",
                other => error_sqlstate(other),
            };
            encode_error_response(&mut out, sqlstate, &err.to_string());
            let _ = flush_buf(io, &mut out).await;
            return;
        }
    };

    send_startup_ready(&mut out, pid);
    if flush_buf(io, &mut out).await.is_err() {
        return;
    }

    let quota_state = limits.for_token(&password, &session.quotas);

    loop {
        let msg = match timeout(cfg.idle_timeout, read_message(io)).await {
            Ok(Ok(Some(msg))) => msg,
            _ => break,
        };
        match msg {
            ClientMessage::Terminate => break,
            ClientMessage::Sync => {
                encode_ready_for_query(&mut out);
                if flush_buf(io, &mut out).await.is_err() {
                    break;
                }
            }
            ClientMessage::Query(sql) => {
                if !backend.is_valid(&password) {
                    encode_error_response(&mut out, "28P01", "authentication token has been revoked");
                    encode_ready_for_query(&mut out);
                    let _ = flush_buf(io, &mut out).await;
                    break;
                }
                handle_query(&mut out, &backend, &session, &quota_state, &sql).await;
                encode_ready_for_query(&mut out);
                if flush_buf(io, &mut out).await.is_err() {
                    break;
                }
            }
            ClientMessage::Password(_) => {
                encode_error_response(&mut out, "08P01", "unexpected PasswordMessage");
                encode_ready_for_query(&mut out);
                if flush_buf(io, &mut out).await.is_err() {
                    break;
                }
            }
            ClientMessage::Other(tag) => {
                encode_error_response(
                    &mut out,
                    "0A000",
                    &format!("unsupported message type '{}' in simple-query gateway", tag as char),
                );
                encode_ready_for_query(&mut out);
                if flush_buf(io, &mut out).await.is_err() {
                    break;
                }
            }
        }
    }
}

fn send_startup_ready(out: &mut BytesMut, pid: i32) {
    encode_auth_ok(out);
    encode_param_status(out, "server_version", "16.0 (Tensorlane)");
    encode_param_status(out, "server_encoding", "UTF8");
    encode_param_status(out, "client_encoding", "UTF8");
    encode_param_status(out, "DateStyle", "ISO, MDY");
    encode_param_status(out, "standard_conforming_strings", "on");
    encode_param_status(out, "transaction_read_only", "on");
    encode_param_status(out, "is_superuser", "off");
    encode_backend_key(out, pid, pid.wrapping_mul(2654435761u32 as i32));
    encode_ready_for_query(out);
}

async fn handle_query<B: GatewayBackend>(
    out: &mut BytesMut,
    backend: &Arc<B>,
    session: &GatewaySession,
    quota_state: &Arc<TokenQuotaState>,
    sql: &str,
) {
    match sql_guard::analyze(sql, session) {
        Ok(SqlAction::Empty) => {
            encode_empty_query(out);
            return;
        }
        Ok(SqlAction::Probe { column, value }) => {
            encode_probe_result(out, column, &value);
            return;
        }
        Err(guard_err) => {
            encode_error_response(out, guard_err.sqlstate, &guard_err.message);
            return;
        }
        Ok(SqlAction::Query) => {}
    }

    if !quota_state.check_qps(session.quotas.max_qps) {
        encode_error_response(out, "53300", "token query rate limit (max_qps) exceeded");
        return;
    }

    let timeout_dur = Duration::from_millis(session.quotas.query_timeout_ms.max(1));
    let _permit = match quota_state.semaphore().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            encode_error_response(out, "53300", "token concurrent query limit exceeded");
            return;
        }
    };

    let batches = match timeout(timeout_dur, backend.execute_sql(session, sql)).await {
        Ok(Ok(batches)) => batches,
        Ok(Err(err)) => {
            encode_error_response(out, error_sqlstate(&err), &err.to_string());
            return;
        }
        Err(_) => {
            encode_error_response(out, "57014", "canceling statement due to statement timeout");
            return;
        }
    };

    if let Err(err) = enforce_batch_budgets(&batches, &session.quotas) {
        encode_error_response(out, error_sqlstate(&err), &err.to_string());
        return;
    }

    if let Some(first) = batches.first() {
        let fields = first.schema().fields().to_vec();
        if let Err(err) = encode_row_description(out, &fields) {
            encode_error_response(out, error_sqlstate(&err), &err.to_string());
            return;
        }
    }

    let mut total_rows = 0usize;
    for batch in &batches {
        if let Err(err) = encode_batch_rows(out, batch) {
            encode_error_response(out, error_sqlstate(&err), &err.to_string());
            return;
        }
        total_rows += batch.num_rows();
    }
    encode_command_complete(out, &format!("SELECT {total_rows}"));
}
