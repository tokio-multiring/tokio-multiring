//! HTTP/1.1 connection driver for `axum::Router` / `tower_service::Service`
//! on top of `tokio-multiring` and `ureq-proto`.

use std::convert::Infallible;
use std::future::poll_fn;
use std::io;
use std::net::{TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use axum::body::Body;
use http::{HeaderValue, Request, Response, StatusCode, header};
use http_body::Body as HttpBody;
use http_body_util::BodyExt;
use tokio::sync::Semaphore;
use tokio_multiring::{BufferPool, MultiRing};
use tower_service::Service;
use ureq_proto::server::state::ProvideResponse;
use ureq_proto::server::{Reply, RequestBody, SendResponseResult};

use crate::conn::{Conn, Filled};
use crate::incoming::{ActiveConn, BodyError, ConnSlot, MultiRingIncoming, read_body_into};
use crate::outgoing::{BodySink, DirectResponseBody};

/// The most bytes of an unread request body that are drained and discarded so
/// a keep-alive connection can be reused. Past this, the connection closes.
const DISCARD_LIMIT: usize = 64 * 1024;

/// Minimum payload size for `IORING_OP_SEND_ZC` on standard `axum::body::Body`
/// `Bytes` frames. Below this, copying in the kernel is cheaper than page
/// pinning and the extra completion notification.
const SEND_BYTES_ZC_THRESHOLD: usize = 64 * 1024;

/// Maximum slice size per `IORING_OP_SEND_ZC` submission on standard `Bytes`
/// frames, capping pinned unacknowledged memory per connection.
const SEND_BYTES_ZC_CHUNK: usize = 1 << 20;

/// Maximum slice size per copying `IORING_OP_SEND` submission (stays well
/// within io_uring's 32-bit length field).
const SEND_BYTES_MAX_CHUNK: usize = 1 << 30;

const BAD_REQUEST: &[u8] =
    b"HTTP/1.1 400 Bad Request\r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
const HEAD_TOO_LARGE: &[u8] = b"HTTP/1.1 431 Request Header Fields Too Large\r\n\
    connection: close\r\ncontent-length: 0\r\n\r\n";
const INTERNAL_ERROR: &[u8] =
    b"HTTP/1.1 500 Internal Server Error\r\nconnection: close\r\ncontent-length: 0\r\n\r\n";

/// Which clients get zero-copy sends on [`BodySink::send_zero_copy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ZeroCopy {
    Never,
    /// Clients on other machines (non-loopback peers).
    Remote,
    /// Loopback clients too. Useful for testing.
    Always,
}

/// Settings for [`Server`].
#[derive(Clone, Debug)]
pub struct Config {
    /// Maximum concurrent connections served at a time.
    pub connections: usize,
    /// Size of each per-connection head buffer (input + output), in bytes.
    /// Must be a multiple of 4096.
    pub head_buffer: usize,
    /// Which clients enable zero-copy sends.
    pub zero_copy: ZeroCopy,
    /// Whether accepted connection tasks are spawned worker-local (pinned to
    /// the accepting worker's io_uring ring) or regular work-stealing tasks.
    pub worker_local_connections: bool,
    /// Optional timeout while waiting for the next request head on a keep-alive
    /// or newly accepted connection.
    pub idle_timeout: Option<Duration>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            connections: 1024,
            head_buffer: 16 * 1024,
            zero_copy: ZeroCopy::Remote,
            worker_local_connections: true,
            idle_timeout: None,
        }
    }
}

struct Shared {
    multiring: MultiRing,
    heads: BufferPool,
    slots: Arc<Semaphore>,
    zero_copy: ZeroCopy,
    worker_local_connections: bool,
    idle_timeout: Option<Duration>,
}

/// Serves an Axum `Router` (or any compatible `tower_service::Service`) over a
/// [`MultiRing`].
#[derive(Clone)]
pub struct Server {
    shared: Arc<Shared>,
}

impl Server {
    /// Creates a new server backed by `multiring`.
    pub fn new(multiring: MultiRing, config: Config) -> io::Result<Self> {
        let invalid = |msg| io::Error::new(io::ErrorKind::InvalidInput, msg);
        if config.connections == 0 {
            return Err(invalid("a server needs room for at least one connection"));
        }
        let heads = BufferPool::new(config.head_buffer, 2 * config.connections)?;
        Ok(Self {
            shared: Arc::new(Shared {
                multiring,
                heads,
                slots: Arc::new(Semaphore::new(config.connections)),
                zero_copy: config.zero_copy,
                worker_local_connections: config.worker_local_connections,
                idle_timeout: config.idle_timeout,
            }),
        })
    }

    /// Starts accepting connections from `listener` on every worker of the
    /// current multi-threaded runtime, driving `service` for every request.
    ///
    /// Puts `listener` into blocking mode as `io_uring` accept requires.
    ///
    /// # Panics
    ///
    /// Panics if called outside a multi-threaded Tokio runtime.
    pub fn listen<S>(&self, listener: TcpListener, service: S) -> io::Result<()>
    where
        S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>
            + Clone
            + Send
            + 'static,
        S::Future: Send,
    {
        listener.set_nonblocking(false)?;
        let listener = Arc::new(OwnedFd::from(listener));
        let shared = self.shared.clone();
        tokio::task::run_on_each_worker(|_| {
            let shared = shared.clone();
            let listener = listener.clone();
            let service = service.clone();
            move || {
                tokio::task::spawn_worker_local(accept_loop(shared, listener, service));
            }
        });
        Ok(())
    }
}

async fn accept_loop<S>(shared: Arc<Shared>, listener: Arc<OwnedFd>, service: S)
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send,
{
    loop {
        let slot = shared
            .slots
            .clone()
            .acquire_owned()
            .await
            .expect("connection semaphore is never closed");
        let socket = match shared.multiring.accept(listener.clone()).await {
            Ok(socket) => socket,
            Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
                return log::error!("cannot accept on listener: {error}");
            }
            Err(error) => {
                drop(slot);
                log::warn!("accept failed: {error}");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };

        let socket = TcpStream::from(socket);
        if let Err(error) = socket.set_nodelay(true) {
            log::debug!("could not disable Nagle's algorithm: {error}");
        }
        let zero_copy = match shared.zero_copy {
            ZeroCopy::Never => false,
            ZeroCopy::Always => true,
            ZeroCopy::Remote => socket
                .peer_addr()
                .is_ok_and(|peer| !peer.ip().to_canonical().is_loopback()),
        };

        // Cancellation completes asynchronously: a closed connection's receive
        // may still own a head buffer after its connection permit is returned.
        // Acquire both atomically and apply bounded backpressure until reclaimed.
        let mut heads = shared.heads.acquire_many(2).await;
        let output = heads.pop().expect("acquired two buffers");
        let input = heads.pop().expect("acquired two buffers");
        let conn = Conn::new(
            shared.multiring.clone(),
            socket.into(),
            input,
            output,
            zero_copy,
        );
        let svc = service.clone();
        let idle_timeout = shared.idle_timeout;
        let fut = async move {
            serve_connection(conn, svc, idle_timeout).await;
            drop(slot);
        };
        if shared.worker_local_connections {
            tokio::task::run_on_any_worker(move || {
                tokio::task::spawn_worker_local(fut);
            });
        } else {
            tokio::spawn(fut);
        }
    }
}

enum Fatal {
    Io(io::Error),
    Protocol(ureq_proto::Error),
}

impl From<io::Error> for Fatal {
    fn from(error: io::Error) -> Self {
        Fatal::Io(error)
    }
}

impl From<ureq_proto::Error> for Fatal {
    fn from(error: ureq_proto::Error) -> Self {
        Fatal::Protocol(error)
    }
}

async fn serve_connection<S>(mut conn: Conn, mut service: S, idle_timeout: Option<Duration>)
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>,
{
    loop {
        match exchange(conn, &mut service, idle_timeout).await {
            Ok(Some(next_conn)) => conn = next_conn,
            Ok(None) => return,
            Err(Fatal::Io(error)) => return log::debug!("connection lost: {error}"),
            Err(Fatal::Protocol(error)) => {
                return log::debug!("connection protocol error: {error}");
            }
        }
    }
}

fn wants_close(request: &Request<()>) -> bool {
    request
        .headers()
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|option| option.trim().eq_ignore_ascii_case("close"))
}

fn has_connection_close(headers: &http::HeaderMap) -> bool {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|option| option.trim().eq_ignore_ascii_case("close"))
}

async fn discard(active: &mut ActiveConn) -> Result<bool, Fatal> {
    let mut scratch = [0u8; 1024];
    let mut discarded = 0usize;
    while discarded <= DISCARD_LIMIT {
        match read_body_into(&mut active.conn, &mut active.body, &mut scratch).await {
            Ok(0) => return Ok(true),
            Ok(produced) => discarded += produced,
            Err(BodyError::Io(err)) => return Err(Fatal::Io(err)),
            Err(BodyError::Malformed(_)) => return Ok(false),
        }
    }
    Ok(false)
}

/// Runs one HTTP/1.1 exchange. Returns `Ok(Some(conn))` when the connection
/// can be reused for another request, or `Ok(None)` once closed cleanly.
async fn exchange<S>(
    mut conn: Conn,
    service: &mut S,
    idle_timeout: Option<Duration>,
) -> Result<Option<Conn>, Fatal>
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>,
{
    let mut reply = Reply::new()?;
    // A HEAD or CONNECT request can be framed with a body like any other.
    // Its bytes are that body, to be read or discarded, and never the start
    // of the next request.
    reply.force_recv_body();
    let head = loop {
        match reply.try_request(conn.pending()) {
            Ok((used, Some(request))) => {
                conn.consume(used);
                break request;
            }
            Ok((_, None)) => {
                let filled = match idle_timeout {
                    Some(limit) => match tokio::time::timeout(limit, conn.fill()).await {
                        Ok(res) => res?,
                        Err(_) => {
                            conn.close().await;
                            return Ok(None);
                        }
                    },
                    None => conn.fill().await?,
                };
                match filled {
                    Filled::Data => {}
                    Filled::Closed => {
                        conn.close().await;
                        return Ok(None);
                    }
                    Filled::Full => {
                        refuse(&mut conn, HEAD_TOO_LARGE).await?;
                        conn.close().await;
                        return Ok(None);
                    }
                }
            }
            Err(_) => {
                refuse(&mut conn, BAD_REQUEST).await?;
                conn.close().await;
                return Ok(None);
            }
        }
    };

    let client_wants_close = wants_close(&head);
    let (incoming, reply) = reply.split().expect("a parsed request can split");
    if !incoming.is_ended() {
        return run_with_body(conn, head, incoming, reply, service, client_wants_close).await;
    }

    // Bodyless requests retain the allocation-free connection fast path.
    let (parts, ()) = head.into_parts();
    let req = Request::from_parts(parts, Body::empty());
    let Ok(()) = poll_fn(|cx| service.poll_ready(cx)).await;
    let Ok(response) = service.call(req).await;
    let keep_alive = respond(&mut conn, reply, response, client_wants_close).await?;
    if keep_alive {
        Ok(Some(conn))
    } else {
        conn.close().await;
        Ok(None)
    }
}

async fn run_with_body<S>(
    conn: Conn,
    head: Request<()>,
    incoming: RequestBody,
    reply: Reply<ProvideResponse>,
    service: &mut S,
    client_wants_close: bool,
) -> Result<Option<Conn>, Fatal>
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>,
{
    let remaining_hint = incoming.remaining();
    let (reader, mut writer) = conn.split();
    let slot = ConnSlot::new(ActiveConn {
        conn: reader,
        body: incoming,
        io_error: false,
    })
    .map_err(|err| match err {
        BodyError::Io(e) => Fatal::Io(e),
        BodyError::Malformed(e) => Fatal::Protocol(e),
    })?;
    let (parts, ()) = head.into_parts();
    let body = Body::new(MultiRingIncoming::new(slot.clone(), remaining_hint));
    let req = Request::from_parts(parts, body);

    let Ok(()) = poll_fn(|cx| service.poll_ready(cx)).await;
    let Ok(mut response) = service.call(req).await;
    // Strip any attached body on `204 No Content` *before* `before_response`
    // inspects `readers.count`, so a handler that forwarded `req.into_body()`
    // into a 204 response does not trigger a spurious `100 Continue` or omit
    // `Connection: close`.
    strip_no_content_body(&mut response);
    let force_close = match slot.before_response(DISCARD_LIMIT).await {
        Ok(close) => close || client_wants_close,
        Err(error) => {
            writer.abort().await;
            return Err(error.into());
        }
    };
    let keep_alive = match respond(&mut writer, reply, response, force_close).await {
        Ok(keep_alive) => keep_alive && !force_close,
        Err(error) => {
            writer.abort().await;
            return Err(error);
        }
    };

    if !keep_alive && let Err(error) = writer.finish_output().await {
        writer.abort().await;
        return Err(error.into());
    }
    // A body retained by another task may still be consuming input. Do not
    // steal its framing state or silently turn a delayed read into EOF.
    slot.wait_for_reader().await;
    let Some(mut active) = slot.take() else {
        writer.abort().await;
        return Ok(None);
    };
    let reusable = if keep_alive && !active.io_error {
        match discard(&mut active).await {
            Ok(ended) => ended,
            Err(error) => {
                writer.abort().await;
                return Err(error);
            }
        }
    } else {
        false
    };
    writer.reunite(active.conn);
    if reusable {
        Ok(Some(writer))
    } else {
        writer.close().await;
        Ok(None)
    }
}

/// A 204 has no content and says nothing about any. A handler that attached a
/// body to one gets the status and its other headers sent.
fn strip_no_content_body(response: &mut Response<Body>) {
    if response.status() == StatusCode::NO_CONTENT {
        response.headers_mut().remove(header::CONTENT_LENGTH);
        response.headers_mut().remove(header::TRANSFER_ENCODING);
        *response.body_mut() = Body::empty();
    }
}

/// Sends `response` over `conn`. Returns `Ok(true)` if the connection can
/// carry another request, or `Ok(false)` if it must close.
async fn respond(
    conn: &mut Conn,
    reply: Reply<ProvideResponse>,
    mut response: Response<Body>,
    force_close: bool,
) -> Result<bool, Fatal> {
    strip_no_content_body(&mut response);
    let (mut parts, mut body) = response.into_parts();

    let direct = body
        .downcast_ref::<DirectResponseBody>()
        .and_then(DirectResponseBody::take_writer);

    if force_close && !has_connection_close(&parts.headers) {
        parts
            .headers
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }

    // Match Hyper's behavior: if the handler didn't specify Content-Length or
    // Transfer-Encoding, populate Content-Length from Body::size_hint().exact()
    // so sized bodies (String, Vec<u8>, Json, empty) don't fall back to chunked.
    if direct.is_none()
        && !parts.headers.contains_key(header::CONTENT_LENGTH)
        && !parts.headers.contains_key(header::TRANSFER_ENCODING)
        && !parts.status.is_informational()
        && parts.status != StatusCode::NO_CONTENT
        && parts.status != StatusCode::NOT_MODIFIED
        && let Some(exact) = body.size_hint().exact()
    {
        parts
            .headers
            .insert(header::CONTENT_LENGTH, HeaderValue::from(exact));
    }

    let head = Response::from_parts(parts, ());
    let mut head_writer = match reply.provide(head) {
        Ok(head_writer) => head_writer,
        // What the handler returned cannot be put on the wire: a final
        // status below 200, say, or headers that contradict each other.
        // Nothing has been sent yet, so the client can be told.
        Err(error) => {
            log::error!("response cannot be sent: {error}");
            refuse(conn, INTERNAL_ERROR).await?;
            return Ok(false);
        }
    };
    while !head_writer.is_finished() {
        let output = conn.output()?;
        let stuck = output.is_empty();
        match head_writer.write(output.spare_capacity_mut()) {
            Ok(used) => output.grow(used),
            // The next header line does not fit in what is left of the
            // buffer: send what is there and go on in an empty one.
            Err(ureq_proto::Error::OutputOverflow) if !stuck => conn.flush().await?,
            Err(ureq_proto::Error::OutputOverflow) => {
                let too_long = "a response header line is longer than the head buffer";
                return Err(io::Error::other(too_long).into());
            }
            Err(error) => return Err(error.into()),
        }
    }

    let cleanup = match head_writer.proceed() {
        SendResponseResult::Cleanup(cleanup) => {
            conn.flush().await?;
            cleanup
        }
        SendResponseResult::SendBody(mut send_body) => {
            if let Some(writer) = direct {
                let mut sink = BodySink::new(conn, &mut send_body);
                writer.write_to(&mut sink).await?;
            } else {
                loop {
                    // Keep coalescing immediately available frames, but flush
                    // before waiting for a producer (which may itself be reading
                    // the request). This also makes small streaming frames visible.
                    let frame = poll_fn(|cx| Poll::Ready(Pin::new(&mut body).poll_frame(cx))).await;
                    let frame = match frame {
                        Poll::Ready(frame) => frame,
                        Poll::Pending => {
                            conn.flush().await?;
                            body.frame().await
                        }
                    };
                    let Some(frame) = frame else { break };
                    let frame = frame.map_err(|e| Fatal::Io(io::Error::other(e)))?;
                    if let Ok(data) = frame.into_data() {
                        if data.is_empty() {
                            continue;
                        }
                        let fits_output = conn.output()?.spare_capacity_mut().len() >= data.len();
                        if !send_body.is_chunked() && !fits_output {
                            conn.flush().await?;
                            let use_zc = conn.zero_copy() && data.len() >= SEND_BYTES_ZC_THRESHOLD;
                            let max_chunk = if use_zc {
                                SEND_BYTES_ZC_CHUNK
                            } else {
                                SEND_BYTES_MAX_CHUNK
                            };
                            if data.len() <= max_chunk {
                                send_body.consume_direct_write(data.len())?;
                                if use_zc {
                                    conn.send_bytes_zc(data).await?;
                                } else {
                                    conn.send_bytes(data).await?;
                                }
                            } else {
                                let mut offset = 0;
                                while offset < data.len() {
                                    let end = (offset + max_chunk).min(data.len());
                                    let chunk = data.slice(offset..end);
                                    send_body.consume_direct_write(chunk.len())?;
                                    if use_zc && chunk.len() >= SEND_BYTES_ZC_THRESHOLD {
                                        conn.send_bytes_zc(chunk).await?;
                                    } else {
                                        conn.send_bytes(chunk).await?;
                                    }
                                    offset = end;
                                }
                            }
                            continue;
                        }
                        let mut rest = data.as_ref();
                        while !rest.is_empty() {
                            let output = conn.output()?;
                            let (used, produced) =
                                send_body.write(rest, output.spare_capacity_mut())?;
                            output.grow(produced);
                            rest = &rest[used..];
                            if used == 0 {
                                conn.flush().await?;
                            }
                        }
                    }
                }
            }

            // Finish chunked or close-delimited body (writes `0\r\n\r\n` for chunked).
            while !send_body.is_finished() {
                let output = conn.output()?;
                let stuck = output.is_empty();
                let (_, produced) = send_body.write(&[], output.spare_capacity_mut())?;
                output.grow(produced);
                if !send_body.is_finished() {
                    if produced == 0 && stuck {
                        return Err(io::Error::other("response body ended short").into());
                    }
                    conn.flush().await?;
                }
            }

            conn.flush().await?;
            send_body.proceed()
        }
    };

    Ok(!cleanup.must_close_connection())
}

async fn refuse(conn: &mut Conn, response: &[u8]) -> Result<(), Fatal> {
    conn.output()?.extend_from_slice(response);
    conn.flush().await?;
    Ok(())
}
