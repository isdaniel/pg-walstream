//! Low-level PostgreSQL connection using pq-sys (raw FFI bindings to libpq)
//!
//! This module provides safe wrappers around libpq functions for logical replication.
//! It relies on libpq and requires the libpq development libraries at build time.
//!
//! # Async I/O Architecture
//!
//! This module implements truly async, non-blocking I/O using tokio's `AsyncFd` wrapper
//! around a dup of libpq's file descriptor. The key design principles are:
//!
//! - **Non-blocking socket operations**: Uses `AsyncFd::readable()` with proper drain pattern
//!   to handle edge-triggered epoll notifications correctly
//! - **Edge-triggered drain**: When the socket becomes readable, ALL available messages are
//!   drained from libpq's buffer before clearing the ready flag, preventing message loss
//! - **Thread release**: When waiting for data, the task is suspended and the thread is
//!   released back to the executor to run other tasks, preventing thread pool starvation
//! - **Cancellation-aware**: All async operations support cancellation tokens for graceful
//!   shutdown without resource leaks
//! - **Graceful COPY termination**: Properly detects and handles COPY stream end
//!
//! ## How it works
//!
//! 1. `get_copy_data_async()` first checks libpq's internal buffer (non-blocking)
//! 2. If no data available, it awaits `AsyncFd::readable()` which yields the task
//! 3. When the socket becomes readable, tokio wakes the task
//! 4. The task calls `PQconsumeInput()` to transfer data from OS socket to libpq's buffer
//! 5. **Critical**: It then drains ALL available messages in a loop before clearing ready flag
//! 6. If no complete message yet, `clear_ready()` is called and the loop repeats
//!
//! This ensures that no thread is blocked waiting for network I/O, maximizing
//! throughput and enabling efficient concurrent processing of multiple replication streams.
use super::commands::server_failure;
use crate::error::{ReplicationError, Result, ServerError};
use crate::types::{BaseBackupOptions, XLogRecPtr};
use bytes::{BufMut, Bytes, BytesMut};
use pq_sys::*;
use sqlstate::SqlState;
use std::collections::VecDeque;
use std::ffi::{CStr, CString};
use std::future::Future;
use std::os::raw::{c_char, c_int, c_void};
use std::os::unix::io::{BorrowedFd, OwnedFd, RawFd};
use std::time::Duration;
use std::{ptr, slice};
use tokio::io::unix::AsyncFd;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// Result of attempting to read from libpq's internal buffer
#[derive(Debug)]
enum ReadResult {
    /// Successfully read complete data (zero-copy Bytes from libpq buffer)
    Data(Bytes),
    /// No complete message available (would block)
    WouldBlock,
    /// COPY stream has ended gracefully
    CopyDone,
    /// COPY stream was ended by a server error: `(response, libpq message)`
    CopyFailed(Option<ServerError>, String),
}

/// Result of draining all available messages from libpq
#[derive(Debug, PartialEq)]
enum DrainResult {
    /// Messages were queued, and/or the end of the COPY stream was latched.
    /// Either way the caller loops: it drains the queue first, then acts on the
    /// latch.
    Progressed,
    /// No complete message available and the stream is still open.
    WouldBlock,
}

/// State of an in-flight COPY, in either direction.
///
/// Lives inside [`CopyMode`] rather than on the connection, so these fields only
/// exist while a COPY actually does. `read_buf` deliberately stays on the
/// connection: it is a reusable scratch buffer allocated once at connect and
/// reused for the connection's life, not per-COPY state.
#[derive(Debug)]
struct CopyStream {
    /// Pre-drained messages waiting to be consumed (drain-loop optimization).
    pending: VecDeque<Bytes>,
    /// `None` while streaming; `Some` once the stream has ended, and sticky
    /// thereafter. See [`CopyEnd`].
    end: Option<CopyEnd>,
}

/// Preallocated to [`MAX_DRAIN_BATCH`], which is what one `drain_buffered_messages`
/// pass can queue.
///
/// This was the allocation `PgReplicationConnection::connect` used to make once,
/// before the queue moved in here; a derived `Default` would start at capacity 0
/// and make the WAL hot path grow the deque a dozen times during warmup. One
/// allocation per COPY, amortized to nothing, and the peak is unchanged.
impl Default for CopyStream {
    fn default() -> Self {
        Self {
            pending: VecDeque::with_capacity(MAX_DRAIN_BATCH),
            end: None,
        }
    }
}

/// Which COPY sub-protocol the connection is currently inside.
///
/// Replaces a pair of booleans (`is_replication_conn` / `copy_out_active`) that
/// between them could represent a fourth, invalid state — both true at once —
/// with nothing in the code checking they stayed mutually exclusive.
///
/// The distinction is not cosmetic: in `Replication` (CopyBoth) the client may
/// send `CopyDone`, and the shutdown path does. In `Out` it must never, because
/// `PQputCopyEnd` returns -1 in `PGRES_COPY_OUT`. Making the two modes separate
/// variants is what stops a future edit from reusing the wrong one.
#[derive(Debug, Default)]
enum CopyMode {
    /// No COPY in progress; the connection accepts ordinary commands.
    #[default]
    Idle,
    /// `START_REPLICATION` / `BASE_BACKUP` — CopyBoth, bidirectional.
    Replication(CopyStream),
    /// `COPY ... TO STDOUT` — CopyOut, server-to-client only.
    Out(CopyStream),
}

impl CopyMode {
    /// The in-flight stream, whichever direction it runs in.
    #[inline]
    fn stream_mut(&mut self) -> Option<&mut CopyStream> {
        match self {
            CopyMode::Idle => None,
            CopyMode::Replication(s) | CopyMode::Out(s) => Some(s),
        }
    }

    #[inline]
    fn is_replication(&self) -> bool {
        matches!(self, CopyMode::Replication(_))
    }

    #[inline]
    fn is_out(&self) -> bool {
        matches!(self, CopyMode::Out(_))
    }
}

/// How the COPY stream ended, latched on the connection.
///
/// `PQgetCopyData` reports the end of the stream only once, and it can do so in
/// the same drain pass that queued messages. Reporting the end immediately would
/// discard those messages, so the terminal state is parked here and surfaces
/// only after the queue is empty. It is sticky rather than consumed: once the
/// stream is over, every subsequent read reports the same reason.
#[derive(Debug, Clone, PartialEq)]
enum CopyEnd {
    /// Graceful CopyDone.
    Done,
    /// The server terminated the stream: `(response, libpq message)`.
    Failed(Option<ServerError>, String),
}

impl CopyEnd {
    /// Both COPY sub-protocols share this wording, so a snapshot
    /// `COPY ... TO STDOUT` that fails mid-stream is reported as "replication
    /// stream terminated by server" although no replication is involved — the
    /// SQLSTATE is right, the prose is not. The native backend words the same
    /// server error "server error during COPY OUT", so the message text is
    /// backend-dependent even where the classification is not; match on the
    /// error, never on its text.
    fn to_error(&self) -> ReplicationError {
        match self {
            CopyEnd::Done => ReplicationError::transient_connection(
                "replication stream ended by server (CopyDone)",
            ),
            CopyEnd::Failed(server, message) => ReplicationError::from_server(
                server.clone(),
                format!("replication stream terminated by server: {message}"),
            ),
        }
    }
}

/// Maximum messages to drain from libpq in a single batch.
/// Prevents unbounded queue growth under extreme throughput.
const MAX_DRAIN_BATCH: usize = 4096;

/// Initial capacity for the reusable read buffer.
///
/// Sized to hold several typical WAL frames without reallocation. Larger than
/// 64 KiB to amortize `PQgetCopyData` → `BytesMut::put_slice` copies under
/// bulk WAL traffic.
const READ_BUF_INITIAL_CAPACITY: usize = 256 * 1024;

/// Largest payload put in a single `PQputCopyData` call.
///
/// A backup manifest is a few hundred KiB; chunking bounds libpq's output buffer and keeps each message far below the server's 1 GiB message limit.
const COPY_IN_CHUNK: usize = 64 * 1024;

/// libpq's `PG_ENCODING_UTF8` (libpq-fe.h), which pq-sys does not export.
const PG_ENCODING_UTF8: i32 = 6;

/// `ptr` as an owned string, `None` when it is NULL.
///
/// # Safety
///
/// `ptr` must be NULL or point to a NUL-terminated string that stays valid for the call.
unsafe fn cstr_lossy(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        None
    } else {
        Some(CStr::from_ptr(ptr).to_string_lossy().into_owned())
    }
}

/// libpq's error text for `conn`, or `fallback` when it has none.
fn conn_error(conn: *mut PGconn, fallback: &str) -> String {
    // SAFETY: libpq returns NULL or a NUL-terminated string owned by the connection, copied out before any further call on it.
    unsafe { cstr_lossy(PQerrorMessage(conn)) }.unwrap_or_else(|| fallback.to_string())
}

/// Where one `PQconnectPoll` attempt connects: libpq's `host`, `hostaddr` and `port` for a single server.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ConnectTarget {
    host: Option<String>,
    hostaddr: Option<String>,
    port: Option<String>,
}

/// One `PQconnectPoll` attempt, with the `target_session_attrs` a `prefer-standby` pass overrides.
struct ConnectAttempt {
    target: ConnectTarget,
    session_attrs: Option<&'static CStr>,
}

/// A connection string parsed for `connect_async`.
struct ConnectOptions {
    /// Every libpq keyword and its value for `PQconnectStartParams`, with `client_encoding` forced to UTF-8.
    keys: Vec<CString>,
    values: Vec<Option<CString>>,
    /// Set when the conninfo names a `service`, whose file libpq expands only while connecting.
    service: bool,
    /// The effective values the attempt plan depends on, `None` when neither the conninfo nor libpq's defaults set them.
    host: Option<String>,
    hostaddr: Option<String>,
    port: Option<String>,
    connect_timeout: Option<String>,
    load_balance_hosts: Option<String>,
    target_session_attrs: Option<String>,
}

impl ConnectOptions {
    /// The effective value slot for a keyword the attempt plan depends on.
    fn planning_value(&mut self, keyword: &[u8]) -> Option<&mut Option<String>> {
        Some(match keyword {
            b"host" => &mut self.host,
            b"hostaddr" => &mut self.hostaddr,
            b"port" => &mut self.port,
            b"connect_timeout" => &mut self.connect_timeout,
            b"load_balance_hosts" => &mut self.load_balance_hosts,
            b"target_session_attrs" => &mut self.target_session_attrs,
            _ => return None,
        })
    }

    /// The option arrays for one attempt: the conninfo's values with the attempt's server and session attributes in place.
    fn attempt_values(&self, attempt: &ConnectAttempt) -> Vec<Option<CString>> {
        let mut values = self.values.clone();
        // A service's host list is libpq's to walk, so its attempt keeps the conninfo as written.
        if !self.service {
            let target = &attempt.target;
            for (key, value) in self.keys.iter().zip(values.iter_mut()) {
                let replacement = match key.to_bytes() {
                    b"host" => &target.host,
                    b"hostaddr" => &target.hostaddr,
                    b"port" => &target.port,
                    _ => continue,
                };
                // Keywords and values come from libpq's own C strings, so they hold no interior NUL.
                *value = replacement.as_deref().and_then(|v| CString::new(v).ok());
            }
        }
        if let Some(attrs) = attempt.session_attrs {
            for (key, value) in self.keys.iter().zip(values.iter_mut()) {
                if key.to_bytes() == b"target_session_attrs" {
                    *value = Some(attrs.to_owned());
                }
            }
        }
        values
    }
}

/// Why one connection attempt ended without a connection.
enum AttemptFailure {
    /// libpq could not allocate a connection object, so no other attempt can start either.
    Unallocated(ReplicationError),
    /// This server could not be reached in time or refused, with libpq's message.
    Failed(String),
}

/// Why waiting on a half-open connection's socket stopped.
enum SocketWait {
    /// The attempt's `connect_timeout` deadline passed.
    Deadline,
    /// The socket could not be registered or waited on.
    Failed(String),
}

/// `connect_timeout` as libpq reads it: a `strtol` integer within `int` range, `0` or negative for no limit, and `1` raised to `2` by libpq 16 and older.
fn connect_timeout(
    value: Option<&str>,
    libpq_version: i32,
) -> std::result::Result<Option<Duration>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    // `strtol` skips leading `isspace`, and libpq skips trailing whitespace after it.
    let is_space = |c: char| matches!(c, ' ' | '\t' | '\n' | '\u{0b}' | '\u{0c}' | '\r');
    let secs: i32 = value.trim_matches(is_space).parse().map_err(|_| {
        format!("invalid integer value \"{value}\" for connection option \"connect_timeout\"")
    })?;
    Ok(match secs {
        ..=0 => None,
        1 if libpq_version < 170_000 => Some(Duration::from_secs(2)),
        secs => Some(Duration::from_secs(secs.unsigned_abs().into())),
    })
}

/// Pair the comma-separated `host`, `hostaddr` and `port` lists into one target per server, as libpq's `connectOptions2` does.
fn connect_slots(
    host: Option<&str>,
    hostaddr: Option<&str>,
    port: Option<&str>,
) -> std::result::Result<Vec<ConnectTarget>, String> {
    let list = |value: Option<&str>| {
        value
            .filter(|v| !v.is_empty())
            .map(|v| v.split(',').map(str::to_owned).collect::<Vec<_>>())
    };
    let (hosts, hostaddrs, ports) = (list(host), list(hostaddr), list(port));
    let count = hostaddrs.as_ref().or(hosts.as_ref()).map_or(1, Vec::len);
    if let (Some(hosts), Some(hostaddrs)) = (&hosts, &hostaddrs) {
        if hosts.len() != hostaddrs.len() {
            return Err(format!(
                "could not match {} host names to {} hostaddr values",
                hosts.len(),
                hostaddrs.len()
            ));
        }
    }
    let ports = match ports {
        Some(ports) if ports.len() == 1 => Some(vec![ports[0].clone(); count]),
        Some(ports) if ports.len() != count => {
            return Err(format!(
                "could not match {} port numbers to {count} hosts",
                ports.len()
            ));
        }
        ports => ports,
    };
    let nth = |list: Option<&[String]>, i: usize| list.map(|l| l[i].clone());
    Ok((0..count)
        .map(|i| ConnectTarget {
            host: nth(hosts.as_deref(), i),
            hostaddr: nth(hostaddrs.as_deref(), i),
            port: nth(ports.as_deref(), i),
        })
        .collect())
}

/// Whether libpq reads `host` as a Unix-domain socket directory rather than a name.
fn is_unix_socket_host(host: &str) -> bool {
    host.starts_with('/') || host.starts_with('@')
}

/// Resolve one server's name into one target per address, keeping `host` for TLS verification and passfile lookup.
///
/// A server that is not a name (a socket directory, an IP address, or an explicit `hostaddr`) is its own single target. A name that does not resolve gives libpq's message.
async fn resolve_server(slot: &ConnectTarget) -> std::result::Result<Vec<ConnectTarget>, String> {
    let name = match (&slot.host, &slot.hostaddr) {
        (Some(host), None)
            if !host.is_empty()
                && !is_unix_socket_host(host)
                && host.parse::<std::net::IpAddr>().is_err() =>
        {
            host
        }
        _ => return Ok(vec![slot.clone()]),
    };
    let untranslated = |why: &dyn std::fmt::Display| {
        format!("could not translate host name \"{name}\" to address: {why}\n")
    };
    let addresses = tokio::net::lookup_host((name.as_str(), 0))
        .await
        .map_err(|e| untranslated(&e))?;
    let targets: Vec<ConnectTarget> = addresses
        .map(|address| ConnectTarget {
            hostaddr: Some(address.ip().to_string()),
            ..slot.clone()
        })
        .collect();
    if targets.is_empty() {
        Err(untranslated(&"no addresses"))
    } else {
        Ok(targets)
    }
}

/// Shuffle in place for `load_balance_hosts=random`, seeded per call by the standard library's hasher keys.
fn shuffle<T>(items: &mut [T]) {
    use std::hash::{BuildHasher, Hasher};
    let state = std::collections::hash_map::RandomState::new();
    for i in (1..items.len()).rev() {
        let mut hasher = state.build_hasher();
        hasher.write_usize(i);
        // `i + 1` fits in `u64` and the remainder is at most `i`, so the casts are lossless.
        let j = (hasher.finish() % (i as u64 + 1)) as usize;
        items.swap(i, j);
    }
}

/// The attempts of one connect in libpq's order, produced lazily: a server's name is resolved only when its turn comes, as `PQconnectPoll` does, so a slow lookup costs nothing until that server is reached.
///
/// `prefer-standby` makes two passes over the servers, every address as a standby first and then in any mode, and the second pass reuses what the first resolved.
struct AttemptPlan {
    servers: Vec<ConnectTarget>,
    /// Each server's addresses once resolved, empty when its name did not resolve.
    addresses: Vec<Option<Vec<ConnectTarget>>>,
    /// The `target_session_attrs` of each pass, `None` leaving the conninfo's own.
    passes: &'static [Option<&'static CStr>],
    /// `load_balance_hosts=random` shuffles a server's addresses as they resolve.
    random: bool,
    pass: usize,
    server: usize,
    address: usize,
    /// libpq-style messages of names that did not resolve and attempts that failed, in the order they happened.
    errors: String,
    /// The message of the last failed attempt, which a failure every attempt shares repeats.
    last_failure: String,
}

impl AttemptPlan {
    /// `load_balance_hosts=random` shuffles the servers here, as libpq does before it resolves any.
    fn new(mut servers: Vec<ConnectTarget>, random: bool, prefer_standby: bool) -> Self {
        if random {
            shuffle(&mut servers);
        }
        let passes: &'static [Option<&'static CStr>] = if prefer_standby {
            &[Some(c"standby"), Some(c"any")]
        } else {
            &[None]
        };
        Self {
            addresses: vec![None; servers.len()],
            servers,
            passes,
            random,
            pass: 0,
            server: 0,
            address: 0,
            errors: String::new(),
            last_failure: String::new(),
        }
    }

    /// Records a failed attempt. An option every attempt shares fails each one with the same message, which libpq reports once.
    fn failed(&mut self, message: &str) {
        if self.last_failure != message {
            self.errors.push_str(message);
            self.last_failure = message.to_owned();
        }
    }

    /// The next attempt, resolving a server's name the first time it is reached. `None` once every pass has run.
    async fn next(&mut self) -> Option<ConnectAttempt> {
        loop {
            let session_attrs = *self.passes.get(self.pass)?;
            if self.server == self.servers.len() {
                (self.pass, self.server, self.address) = (self.pass + 1, 0, 0);
                continue;
            }
            let server = self.server;
            if self.addresses[server].is_none() {
                let mut resolved =
                    resolve_server(&self.servers[server])
                        .await
                        .unwrap_or_else(|message| {
                            self.errors.push_str(&message);
                            Vec::new()
                        });
                if self.random {
                    shuffle(&mut resolved);
                }
                self.addresses[server] = Some(resolved);
            }
            let addresses = self.addresses[server].as_deref().unwrap_or_default();
            if let Some(target) = addresses.get(self.address) {
                self.address += 1;
                return Some(ConnectAttempt {
                    target: target.clone(),
                    session_attrs,
                });
            }
            (self.server, self.address) = (server + 1, 0);
        }
    }
}

/// Safe wrapper around PostgreSQL connection for replication
///
/// This struct provides a safe, high-level interface to libpq for PostgreSQL
/// logical replication. It handles connection management, replication slot
/// creation, and COPY protocol communication.
///
/// # Safety
///
/// This struct safely wraps the unsafe libpq C API. All unsafe operations
/// are properly encapsulated and validated.
///
/// # Example
///
/// ```no_run
/// use pg_walstream::{PgReplicationConnection, SlotType};
///
/// # fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let mut conn = PgReplicationConnection::connect(
///     "postgresql://postgres:password@localhost/mydb?replication=database"
/// )?;
///
/// // Identify the system
/// conn.identify_system()?;
///
/// // Create a replication slot
/// conn.create_replication_slot_with_options(
///     "my_slot",
///     SlotType::Logical,
///     Some("pgoutput"),
///     &Default::default(),
/// )?;
///
/// // Start replication
/// conn.start_replication("my_slot", 0, &[("proto_version", "2")])?
/// # ; Ok(())
/// # }
/// ```
pub struct PgReplicationConnection {
    conn: *mut PGconn,
    async_fd: Option<AsyncFd<OwnedFd>>,
    /// Reusable buffer for copying data from libpq (avoids per-message heap alloc).
    ///
    /// Connection-scoped, not COPY-scoped: allocated once at connect and reused
    /// for the connection's life, which is why it is not part of [`CopyStream`].
    read_buf: BytesMut,
    /// Which COPY sub-protocol is in flight, and its buffered state.
    copy: CopyMode,
    /// Set by [`PgReplicationConnection::mark_dead`]. Cleared by `start_replication`.
    dead: bool,
    /// Raised while an async command awaits its reply. A dropped future leaves it raised, and the connection then reports dead.
    in_flight: bool,
}

/// A half-open connection from `connect_async`; dropping it runs `PQfinish`,
/// so a cancelled future releases the socket promptly.
struct HalfOpenConnection {
    conn: *mut PGconn,
    /// The deadline the conninfo's `connect_timeout` puts on this attempt.
    deadline: Option<tokio::time::Instant>,
}

impl HalfOpenConnection {
    /// The connection's current error text, or a placeholder when libpq has none.
    fn error_message(&self) -> String {
        conn_error(self.conn, "Unknown connection error")
    }

    /// The server this attempt is connecting to, worded as libpq prefixes its own connection errors.
    fn server_prefix(&self) -> String {
        // SAFETY: libpq returns a NUL-terminated string owned by the connection, read before any further call on it.
        let text = |ptr: *const c_char| unsafe { cstr_lossy(ptr) }.unwrap_or_default();
        let (host, hostaddr, port) = unsafe {
            (
                text(PQhost(self.conn)),
                text(PQhostaddr(self.conn)),
                text(PQport(self.conn)),
            )
        };
        let port = if port.is_empty() {
            "5432".to_string()
        } else {
            port
        };
        if is_unix_socket_host(&host) {
            format!("connection to server on socket \"{host}/.s.PGSQL.{port}\" failed: ")
        } else if !hostaddr.is_empty() && hostaddr != host {
            format!("connection to server at \"{host}\" ({hostaddr}), port {port} failed: ")
        } else {
            format!("connection to server at \"{host}\", port {port} failed: ")
        }
    }

    /// Wait until the socket is ready in the direction `PQconnectPoll` asked for, or the deadline passes.
    async fn await_socket(&mut self, writable: bool) -> std::result::Result<(), SocketWait> {
        let sock: RawFd = unsafe { PQsocket(self.conn) };
        if sock < 0 {
            return Err(SocketWait::Failed(self.error_message()));
        }
        // Registered afresh on every wait: libpq may replace its socket between polls, even under the same descriptor number.
        // SAFETY: `sock` was just returned by `PQsocket` on a connection this struct owns, so it stays open for the call.
        let async_fd = register_dup(unsafe { BorrowedFd::borrow_raw(sock) }).map_err(|e| {
            SocketWait::Failed(format!(
                "Failed to register PostgreSQL socket with the reactor: {e}\n"
            ))
        })?;
        let ready = async {
            if writable {
                async_fd.writable().await.map(drop)
            } else {
                async_fd.readable().await.map(drop)
            }
        };
        let ready = match self.deadline {
            Some(deadline) => tokio::select! {
                () = tokio::time::sleep_until(deadline) => return Err(SocketWait::Deadline),
                ready = ready => ready,
            },
            None => ready.await,
        };
        ready.map_err(|e| SocketWait::Failed(format!("Failed to wait for socket readiness: {e}\n")))
    }

    /// Hand the established connection over, so dropping `self` no longer finishes it.
    fn into_established(mut self) -> *mut PGconn {
        std::mem::replace(&mut self.conn, ptr::null_mut())
    }
}

impl Drop for HalfOpenConnection {
    fn drop(&mut self) {
        if !self.conn.is_null() {
            unsafe { PQfinish(self.conn) };
        }
    }
}

// SAFETY: `HalfOpenConnection` exclusively owns the `PGconn` produced by
// `PQconnectStartParams`, and only this struct touches it, so moving it to
// another thread is safe.
unsafe impl Send for HalfOpenConnection {}

impl PgReplicationConnection {
    /// Create a new PostgreSQL connection for logical replication
    ///
    /// Establishes a connection to PostgreSQL using the provided connection string.
    /// The connection string must include the `replication=database` parameter to
    /// enable logical replication.
    ///
    /// # Arguments
    ///
    /// * `conninfo` - PostgreSQL connection string. Must include `replication=database`.
    ///   Example: `"postgresql://user:pass@host:5432/dbname?replication=database"`
    ///
    /// # Returns
    ///
    /// Returns a new `PgReplicationConnection` if successful.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Connection string is invalid
    /// - Cannot connect to PostgreSQL server (transient or permanent)
    /// - Authentication fails
    /// - PostgreSQL version is too old (< 14.0)
    ///
    /// # Example
    ///
    /// ```no_run
    /// use pg_walstream::PgReplicationConnection;
    ///
    /// # fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let conn = PgReplicationConnection::connect(
    ///     "postgresql://postgres:password@localhost:5432/mydb?replication=database"
    /// )?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn connect(conninfo: &str) -> Result<Self> {
        // Ensure libpq is properly initialized
        unsafe {
            let library_version = PQlibVersion();
            debug!("Using libpq version: {}", library_version);
        }

        let c_conninfo = CString::new(conninfo)
            .map_err(|e| ReplicationError::connection(format!("Invalid connection string: {e}")))?;

        let conn = unsafe { PQconnectdb(c_conninfo.as_ptr()) };

        if conn.is_null() {
            return Err(ReplicationError::transient_connection(
                "Failed to allocate PostgreSQL connection object".to_string(),
            ));
        }

        let status = unsafe { PQstatus(conn) };
        if status != ConnStatusType::CONNECTION_OK {
            let error_msg = conn_error(conn, "Unknown connection error");
            unsafe { PQfinish(conn) };

            // Categorize the connection error
            return Err(Self::classify_connect_error(error_msg));
        }

        // Force UTF-8 client_encoding so quote_literal/quote_ident's ASCII-only escaping is multibyte-safe regardless of the server/locale default , parity with the native backend, which sends client_encoding=UTF8 in its startup packet. Under an ASCII-unsafe encoding (SJIS/GBK/BIG5) a raw lead byte could otherwise fuse with an escaping quote and reopen a literal breakout.
        if unsafe { PQsetClientEncoding(conn, c"UTF8".as_ptr()) } != 0 {
            let error_msg = conn_error(conn, "Unknown error");
            unsafe { PQfinish(conn) };
            return Err(ReplicationError::permanent_connection(format!(
                "Failed to set client_encoding=UTF8: {error_msg}"
            )));
        }

        // Check server version - logical replication requires PostgreSQL 14+
        let server_version = unsafe { PQserverVersion(conn) };
        if server_version < 140000 {
            unsafe { PQfinish(conn) };
            return Err(ReplicationError::permanent_connection(format!(
                "PostgreSQL version {server_version} is not supported. Logical replication requires PostgreSQL 14+"
            )));
        }

        debug!("Connected to PostgreSQL server version: {}", server_version);

        Ok(Self {
            conn,

            async_fd: None,
            copy: CopyMode::Idle,
            read_buf: BytesMut::with_capacity(READ_BUF_INITIAL_CAPACITY),
            dead: false,
            in_flight: false,
        })
    }

    /// [`connect_async`](Self::connect_async) for a stream's own connection. libpq owns its socket, so there is no driver to choose.
    pub(crate) async fn connect_async_nonblocking(conninfo: &str) -> Result<Self> {
        Self::connect_async(conninfo).await
    }

    /// libpq blocks the calling thread and never a runtime's reactor, so every method may be called.
    pub(crate) fn can_block(&self) -> bool {
        true
    }

    /// Never needed: with [`can_block`](Self::can_block) always true, nothing opens a second connection while this one is held.
    pub(crate) fn terminate_nowait(&mut self) {}

    /// Non-blocking [`connect`](Self::connect), driving `PQconnectPoll` on `AsyncFd` socket readiness. Dropping the future closes the half-open connection.
    ///
    /// `PQconnectPoll` leaves `connect_timeout` and multi-host failover to its caller, so this runs `PQconnectdb`'s attempt loop itself: one attempt per address, each with its own `connect_timeout`, in libpq's order, honouring `load_balance_hosts` and `target_session_attrs=prefer-standby`. Host names resolve through tokio, so no `getaddrinfo` blocks the calling thread, and each resolves when its server's turn comes, as in libpq, so a slow name later in the list does not delay the hosts before it. Two differences remain. After an authentication failure the next address is still tried, because a failed connection exposes no SQLSTATE. A host list that only a conninfo's `service` file supplies is one attempt under one deadline.
    pub async fn connect_async(conninfo: &str) -> Result<Self> {
        let libpq_version = unsafe { PQlibVersion() };
        debug!("Using libpq version: {}", libpq_version);

        let c_conninfo = CString::new(conninfo)
            .map_err(|e| ReplicationError::connection(format!("Invalid connection string: {e}")))?;
        let options = Self::parse_connect_options(&c_conninfo)?;
        let timeout = connect_timeout(options.connect_timeout.as_deref(), libpq_version)
            .map_err(Self::classify_connect_error)?;

        let mut plan = if options.service {
            let whole = ConnectTarget {
                host: None,
                hostaddr: None,
                port: None,
            };
            AttemptPlan::new(vec![whole], false, false)
        } else {
            let slots = connect_slots(
                options.host.as_deref(),
                options.hostaddr.as_deref(),
                options.port.as_deref(),
            )
            .map_err(Self::classify_connect_error)?;
            AttemptPlan::new(
                slots,
                options.load_balance_hosts.as_deref() == Some("random"),
                options.target_session_attrs.as_deref() == Some("prefer-standby"),
            )
        };

        while let Some(attempt) = plan.next().await {
            match Self::connect_attempt(&options, &attempt, timeout).await {
                Ok(conn) => return Self::from_established(conn),
                Err(AttemptFailure::Unallocated(e)) => return Err(e),
                Err(AttemptFailure::Failed(message)) => plan.failed(&message),
            }
        }
        Err(Self::classify_connect_error(plan.errors))
    }

    /// One `PQconnectStartParams` and `PQconnectPoll` loop against a single attempt's server, under its own deadline.
    async fn connect_attempt(
        options: &ConnectOptions,
        attempt: &ConnectAttempt,
        timeout: Option<Duration>,
    ) -> std::result::Result<*mut PGconn, AttemptFailure> {
        let values = options.attempt_values(attempt);
        // The raw-pointer vecs are dropped before the first await, so the future stays `Send`.
        let conn = {
            // `PQconnectStartParams` walks both arrays until a NULL sentinel.
            let mut key_ptrs: Vec<*const c_char> =
                options.keys.iter().map(|k| k.as_ptr()).collect();
            key_ptrs.push(ptr::null());
            let mut value_ptrs: Vec<*const c_char> = values
                .iter()
                .map(|v| match v {
                    Some(v) => v.as_ptr(),
                    None => ptr::null(),
                })
                .collect();
            value_ptrs.push(ptr::null());

            // SAFETY: `key_ptrs` and `value_ptrs` are NULL-terminated arrays of valid C
            // strings owned by `options.keys` and `values`, which outlive the block.
            // `expand_dbname` is 0 because `PQconninfoParse` already expanded the connection string, so a database named like a connection string stays a name.
            unsafe { PQconnectStartParams(key_ptrs.as_ptr(), value_ptrs.as_ptr(), 0) }
        };
        if conn.is_null() {
            return Err(AttemptFailure::Unallocated(
                ReplicationError::transient_connection(
                    "Failed to allocate PostgreSQL connection object".to_string(),
                ),
            ));
        }

        // The deadline starts with the attempt, as `PQconnectdb` restarts it per address.
        let deadline = timeout.and_then(|t| tokio::time::Instant::now().checked_add(t));
        let mut half_open = HalfOpenConnection { conn, deadline };

        // An invalid option or an address that fails at once, such as a missing socket directory, leaves the connection already failed.
        if unsafe { PQstatus(half_open.conn) } == ConnStatusType::CONNECTION_BAD {
            return Err(AttemptFailure::Failed(half_open.error_message()));
        }

        // libpq documents the first wait as if `PQconnectPoll` had returned WRITING.
        let mut flag = PostgresPollingStatusType::PGRES_POLLING_WRITING;
        loop {
            match flag {
                PostgresPollingStatusType::PGRES_POLLING_OK => {
                    return Ok(half_open.into_established());
                }
                PostgresPollingStatusType::PGRES_POLLING_FAILED => {
                    return Err(AttemptFailure::Failed(half_open.error_message()));
                }
                // `PGRES_POLLING_ACTIVE` comes only from `PQconnectPollExtended`, and re-polling after readability recovers it.
                PostgresPollingStatusType::PGRES_POLLING_READING
                | PostgresPollingStatusType::PGRES_POLLING_ACTIVE
                | PostgresPollingStatusType::PGRES_POLLING_WRITING => {
                    let writable = flag == PostgresPollingStatusType::PGRES_POLLING_WRITING;
                    match half_open.await_socket(writable).await {
                        Ok(()) => flag = unsafe { PQconnectPoll(half_open.conn) },
                        Err(SocketWait::Deadline) => {
                            return Err(AttemptFailure::Failed(format!(
                                "{}timeout expired\n",
                                half_open.server_prefix()
                            )));
                        }
                        Err(SocketWait::Failed(message)) => {
                            return Err(AttemptFailure::Failed(format!(
                                "{}{message}",
                                half_open.server_prefix()
                            )));
                        }
                    }
                }
            }
        }
    }

    /// Check an established connection the way `connect` does, and take ownership of it.
    fn from_established(conn: *mut PGconn) -> Result<Self> {
        // The startup packet forced `client_encoding=UTF8`; `options=-c
        // client_encoding=...` could have overridden it, so verify.
        if unsafe { PQclientEncoding(conn) } != PG_ENCODING_UTF8 {
            unsafe { PQfinish(conn) };
            return Err(ReplicationError::permanent_connection(
                "Failed to set client_encoding=UTF8".to_string(),
            ));
        }

        // Check server version - logical replication requires PostgreSQL 14+
        let server_version = unsafe { PQserverVersion(conn) };
        if server_version < 140000 {
            unsafe { PQfinish(conn) };
            return Err(ReplicationError::permanent_connection(format!(
                "PostgreSQL version {server_version} is not supported. Logical replication requires PostgreSQL 14+"
            )));
        }

        debug!("Connected to PostgreSQL server version: {}", server_version);

        Ok(Self {
            conn,

            async_fd: None,
            copy: CopyMode::Idle,
            read_buf: BytesMut::with_capacity(READ_BUF_INITIAL_CAPACITY),
            dead: false,
            in_flight: false,
        })
    }

    /// Parse a connection string into the option arrays `PQconnectStartParams`
    /// takes, forcing `client_encoding` to UTF-8, and read the effective values the attempt plan depends on.
    fn parse_connect_options(c_conninfo: &CStr) -> Result<ConnectOptions> {
        let mut conninfo_err: *mut c_char = ptr::null_mut();
        // SAFETY: `c_conninfo` is a valid NUL-terminated C string that stays
        // alive for the call.
        let parsed = unsafe { PQconninfoParse(c_conninfo.as_ptr(), &mut conninfo_err) };
        if parsed.is_null() {
            let msg = Self::take_conninfo_error(&mut conninfo_err);
            return Err(Self::classify_connect_error(msg));
        }

        let mut options = ConnectOptions {
            keys: Vec::new(),
            values: Vec::new(),
            service: false,
            host: None,
            hostaddr: None,
            port: None,
            connect_timeout: None,
            load_balance_hosts: None,
            target_session_attrs: None,
        };

        // SAFETY: `parsed` is libpq's array of `PQconninfoOption`, terminated by an
        // entry with a NULL keyword. Keywords and values are NUL-terminated strings
        // owned by the array, copied out before `PQconninfoFree` releases it.
        unsafe {
            let mut opt = parsed;
            while !(*opt).keyword.is_null() {
                let keyword = CStr::from_ptr((*opt).keyword);
                let val = (!(*opt).val.is_null()).then(|| CStr::from_ptr((*opt).val).to_owned());
                if keyword.to_bytes() == b"client_encoding" {
                    // The startup packet is the non-blocking stand-in for `PQsetClientEncoding`.
                    options.keys.push(keyword.to_owned());
                    options.values.push(Some(c"UTF8".to_owned()));
                } else {
                    if keyword.to_bytes() == b"service" {
                        options.service = val.is_some();
                    }
                    if let Some(slot) = options.planning_value(keyword.to_bytes()) {
                        *slot = val.as_deref().map(|v| v.to_string_lossy().into_owned());
                    }
                    options.keys.push(keyword.to_owned());
                    options.values.push(val);
                }
                opt = opt.add(1);
            }
            PQconninfoFree(parsed);
        }

        // A conninfo `service` outranks the environment, and only libpq reads its file, so its values stay libpq's.
        if !options.service {
            Self::fill_from_defaults(&mut options);
        }
        Ok(options)
    }

    /// Fill the planning values the conninfo left unset from `PQconndefaults`: the service file named by `PGSERVICE`, then the environment, then libpq's compiled defaults.
    fn fill_from_defaults(options: &mut ConnectOptions) {
        // SAFETY: `PQconndefaults` returns libpq's option array terminated by a NULL keyword, or NULL when out of memory. Its strings are copied out before `PQconninfoFree` releases it.
        unsafe {
            let defaults = PQconndefaults();
            if defaults.is_null() {
                return;
            }
            let mut opt = defaults;
            while !(*opt).keyword.is_null() {
                let keyword = CStr::from_ptr((*opt).keyword).to_bytes();
                if let Some(slot) = options.planning_value(keyword) {
                    if slot.is_none() && !(*opt).val.is_null() {
                        *slot = Some(CStr::from_ptr((*opt).val).to_string_lossy().into_owned());
                    }
                }
                opt = opt.add(1);
            }
            PQconninfoFree(defaults);
        }
    }

    /// Take and free the error string `PQconninfoParse` left in `conninfo_err`.
    fn take_conninfo_error(conninfo_err: &mut *mut c_char) -> String {
        let ptr = std::mem::replace(conninfo_err, ptr::null_mut());
        if ptr.is_null() {
            return "unknown error".to_string();
        }
        // SAFETY: `ptr` is the NUL-terminated message libpq allocated for `PQconninfoParse`, which must be released with `PQfreemem` exactly once.
        unsafe {
            let msg = CStr::from_ptr(ptr).to_string_lossy().into_owned();
            PQfreemem(ptr.cast::<c_void>());
            msg
        }
    }

    /// Classify a connect failure message the way `connect` does.
    fn classify_connect_error(error_msg: String) -> ReplicationError {
        let error_msg_lower = error_msg.to_lowercase();
        if error_msg_lower.contains("authentication failed")
            || error_msg_lower.contains("password authentication failed")
            || error_msg_lower.contains("role does not exist")
        {
            ReplicationError::authentication(format!(
                "PostgreSQL authentication failed: {error_msg}"
            ))
        } else if error_msg_lower.contains("database does not exist")
            || error_msg_lower.contains("invalid connection string")
            || error_msg_lower.contains("unsupported")
        {
            ReplicationError::permanent_connection(format!(
                "PostgreSQL connection failed (permanent): {error_msg}"
            ))
        } else {
            ReplicationError::transient_connection(format!(
                "PostgreSQL connection failed (transient): {error_msg}"
            ))
        }
    }

    /// Execute a replication command (like IDENTIFY_SYSTEM)
    pub fn exec(&mut self, query: &str) -> Result<PgResult> {
        self.reject_in_flight()?;
        let c_query = CString::new(query)
            .map_err(|e| ReplicationError::protocol(format!("Invalid query string: {e}")))?;

        let result = unsafe { PQexec(self.conn, c_query.as_ptr()) };

        if result.is_null() {
            return Err(ReplicationError::protocol(
                "Query execution failed - null result".to_string(),
            ));
        }

        let pg_result = PgResult::new(result);
        Self::check_exec_status(query, &pg_result)?;
        Ok(pg_result)
    }

    /// The async sibling of [`exec`](Self::exec), driven by `PQsendQuery` and
    /// `AsyncFd` socket readiness instead of a blocking `PQexec`.
    pub async fn exec_async(&mut self, query: &str) -> Result<PgResult> {
        self.reject_in_flight()?;
        let c_query = CString::new(query)
            .map_err(|e| ReplicationError::protocol(format!("Invalid query string: {e}")))?;
        // The socket is registered for this command and released after it unless a COPY holds a registration: a connection built under one runtime may be driven by another, and an `AsyncFd` stays bound to the reactor it was registered with.
        let registered_here = self.async_fd.is_none();
        self.initialize_async_socket()?;

        // Raised before the first await and lowered on every exit path; a dropped
        // future is the only way it stays raised.
        self.in_flight = true;
        let result = self.exec_in_flight(&c_query, query).await;
        self.in_flight = false;
        if registered_here {
            self.async_fd = None;
        }
        result
    }

    /// The `PQsendQuery`/`PQgetResult` exchange behind `exec_async`, in non-blocking mode.
    async fn exec_in_flight(&mut self, c_query: &CString, query: &str) -> Result<PgResult> {
        if unsafe { PQsendQuery(self.conn, c_query.as_ptr()) } == 0 {
            let error_msg = self.last_error_message();
            return Err(ReplicationError::protocol(format!(
                "Failed to send query: {error_msg}"
            )));
        }

        self.flush_until_done().await?;

        // `PQexec` returns a single result; keep the last one and stop early at a
        // COPY status, where the data transfer takes over.
        let mut last: Option<PgResult> = None;
        loop {
            if unsafe { PQisBusy(self.conn) } == 0 {
                let raw = unsafe { PQgetResult(self.conn) };
                if raw.is_null() {
                    break;
                }
                let pg_result = PgResult::new(raw);
                let status = pg_result.status();
                last = Some(pg_result);
                if matches!(
                    status,
                    ExecStatusType::PGRES_COPY_IN
                        | ExecStatusType::PGRES_COPY_OUT
                        | ExecStatusType::PGRES_COPY_BOTH
                ) || unsafe { PQstatus(self.conn) } == ConnStatusType::CONNECTION_BAD
                {
                    break;
                }
            } else {
                self.await_readable().await?;
            }
        }

        match last {
            Some(pg_result) => {
                Self::check_exec_status(query, &pg_result)?;
                Ok(pg_result)
            }
            None => Err(ReplicationError::protocol(
                "Query execution failed - null result".to_string(),
            )),
        }
    }

    /// Wait for a readable edge on libpq's socket and pull the pending data into its buffer.
    async fn await_readable(&mut self) -> Result<()> {
        let async_fd = self
            .async_fd
            .as_ref()
            .ok_or_else(|| ReplicationError::protocol("AsyncFd not initialized".to_string()))?;
        let mut guard = async_fd.readable().await.map_err(|e| {
            ReplicationError::protocol(format!("Failed to wait for socket readability: {e}"))
        })?;
        if unsafe { PQconsumeInput(self.conn) } == 0 {
            let error_msg = self.last_error_message();
            return Err(ReplicationError::transient_connection(format!(
                "PQconsumeInput failed: {error_msg}"
            )));
        }
        // libpq can stop reading before the kernel buffer is empty, and no new edge arrives for bytes already queued, so readiness is cleared only when a peek would block.
        let _ = guard.try_io(|fd| {
            socket2::SockRef::from(fd.get_ref())
                .peek(&mut [std::mem::MaybeUninit::uninit()])
                .map(drop)
        });
        Ok(())
    }

    /// Flush libpq's output buffer to the socket, waiting on the socket for the space.
    async fn flush_until_done(&mut self) -> Result<()> {
        loop {
            match unsafe { PQflush(self.conn) } {
                0 => return Ok(()),
                1 => {
                    let async_fd = self.async_fd.as_ref().ok_or_else(|| {
                        ReplicationError::protocol("AsyncFd not initialized".to_string())
                    })?;
                    let mut guard = async_fd.writable().await.map_err(|e| {
                        ReplicationError::protocol(format!(
                            "Failed to wait for socket writability: {e}"
                        ))
                    })?;
                    guard.clear_ready();
                }
                _ => {
                    let error_msg = self.last_error_message();
                    return Err(ReplicationError::protocol(format!(
                        "Failed to flush connection: {error_msg}"
                    )));
                }
            }
        }
    }

    /// Classify a freshly collected `PGresult` the way `exec` does.
    fn check_exec_status(query: &str, pg_result: &PgResult) -> Result<()> {
        let status = pg_result.status();
        info!(
            "query : {} pg_result.status() : {:?}",
            query,
            pg_result.status()
        );
        if !matches!(
            status,
            ExecStatusType::PGRES_TUPLES_OK
                | ExecStatusType::PGRES_COMMAND_OK
                | ExecStatusType::PGRES_COPY_BOTH
                | ExecStatusType::PGRES_COPY_OUT
        ) {
            return Err(server_failure(
                pg_result.server_error(),
                pg_result.error_message(),
                "Query execution failed",
            ));
        }
        Ok(())
    }

    /// Reject a command while a cancelled async command's query is still queued in libpq.
    fn reject_in_flight(&self) -> Result<()> {
        if self.in_flight {
            return Err(ReplicationError::protocol(
                "cannot issue a command while a previously cancelled async command is in flight"
                    .to_string(),
            ));
        }
        Ok(())
    }

    // identify_system, standby/hot-standby feedback and the slot commands are shared with the
    // native backend; see `connection::commands`.
    crate::connection::commands::replication_commands!(PgResult);

    /// Start logical replication
    pub fn start_replication(
        &mut self,
        slot_name: &str,
        start_lsn: XLogRecPtr,
        options: &[(&str, &str)],
    ) -> Result<()> {
        let sql = crate::sql_builder::build_start_replication_sql(slot_name, start_lsn, options)?;
        debug!("Starting replication: {}", sql);
        self.exec(&sql)?;
        self.enter_replication()?;
        debug!("Replication started successfully");
        Ok(())
    }

    /// Non-blocking [`start_replication`](Self::start_replication).
    pub async fn start_replication_async(
        &mut self,
        slot_name: &str,
        start_lsn: XLogRecPtr,
        options: &[(&str, &str)],
    ) -> Result<()> {
        let sql = crate::sql_builder::build_start_replication_sql(slot_name, start_lsn, options)?;
        debug!("Starting replication: {}", sql);
        self.exec_async(&sql).await?;
        self.enter_replication()?;
        debug!("Replication started successfully");
        Ok(())
    }

    /// Record a freshly entered CopyBoth stream.
    fn enter_replication(&mut self) -> Result<()> {
        // A fresh COPY stream: drop any terminal state left by a previous one.
        self.dead = false;
        self.enter_copy(CopyMode::Replication(CopyStream::default()))
    }

    /// Enter `mode` once the async socket exists, preserving the invariant `copy.is_replication() ⇒ async_fd is Some`. Otherwise a failed socket setup would leave the mode set with no async_fd, and a later `end_copy`/Drop would reach the writable-wait path with `async_fd == None`.
    fn enter_copy(&mut self, mode: CopyMode) -> Result<()> {
        self.initialize_async_socket()?;
        self.copy = mode;
        Ok(())
    }

    /// Start a COPY OUT stream, issuing the query through [`exec_async`] instead of a blocking `PQexec`.
    pub(crate) async fn copy_out_begin_async(&mut self, sql: &str) -> Result<()> {
        // Must be fully idle, not merely "not already in a COPY OUT": a query
        // on a connection pinned in CopyBoth is a protocol violation.
        match self.copy {
            CopyMode::Idle => {}
            CopyMode::Out(_) => {
                return Err(ReplicationError::protocol(
                    "a COPY OUT stream is already in progress on this connection".to_string(),
                ))
            }
            CopyMode::Replication(_) => {
                return Err(ReplicationError::protocol(
                    "cannot start a COPY OUT on a connection that is streaming replication"
                        .to_string(),
                ))
            }
        }

        // A failed `copy_out_next` returns the mode to Idle *and* marks the
        // connection dead, because the rest of the relation is still queued —
        // so the query would be answered by the previous COPY's leftovers.
        if !self.is_alive() {
            return Err(ReplicationError::protocol(
                "cannot start a COPY OUT on a connection that is no longer usable".to_string(),
            ));
        }

        let result = self.exec_async(sql).await?;
        if !matches!(result.status(), ExecStatusType::PGRES_COPY_OUT) {
            return Err(ReplicationError::protocol(format!(
                "{sql} did not enter COPY OUT mode (status {:?})",
                result.status()
            )));
        }

        // Idempotent: a multi-table snapshot reaches this once per table.
        self.enter_copy(CopyMode::Out(CopyStream::default()))
    }

    /// The next `CopyData` payload, or `Ok(None)` once the stream has ended
    /// cleanly.
    ///
    /// Unlike [`get_copy_data_async`](Self::get_copy_data_async) this does **not**
    /// go through `ensure_replication_mode`: the snapshot reader is an ordinary
    /// SQL connection.
    ///
    /// Two behaviours diverge from the native backend. Cancellation drains
    /// before it stops — `pump_copy` pops the pre-drained queue ahead of the
    /// token and `handle_cancellation` makes one last drain pass — so rows libpq
    /// had already buffered are still delivered one call at a time and
    /// `Cancelled` surfaces only once nothing is left; the native backend checks
    /// the token first and drops them. And nothing here caps a frame's size, so a
    /// frame that the native backend rejects for exceeding its 128 MiB message
    /// ceiling is read here without complaint.
    pub(crate) async fn copy_out_next(
        &mut self,
        cancellation_token: &CancellationToken,
    ) -> Result<Option<Bytes>> {
        if !self.copy.is_out() {
            return Err(ReplicationError::protocol(
                "no COPY OUT stream is in progress on this connection".to_string(),
            ));
        }

        let result = self.pump_copy(cancellation_token).await;

        match &result {
            Ok(Some(_)) => {}
            // Clean end or failure: the stream is over either way.
            Ok(None) => self.copy = CopyMode::Idle,
            Err(_) => {
                self.copy = CopyMode::Idle;
                self.mark_dead();
            }
        }

        // A clean end still owes libpq its final `PGresult`s. Done after the mode
        // is back to Idle so a failure here leaves the connection consistently
        // dead rather than half in COPY.
        if matches!(result, Ok(None)) {
            if let Err(e) = self.copy_out_drain_epilogue(cancellation_token).await {
                self.mark_dead();
                return Err(e);
            }
        }

        result
    }

    /// Consume the `COPY`'s trailing `PGresult`s after a clean end.
    ///
    /// libpq's documented contract: *"After `PQgetCopyData` returns -1, call
    /// `PQgetResult` to obtain the final result status of the `COPY` command."*
    ///
    /// [`copy_end_status`] cannot discharge it for a plain `COPY OUT`. It only
    /// collects results while `PQisBusy` is *already* 0, and for `COPY OUT` the
    /// `-1` leaves `asyncStatus` at `PGASYNC_BUSY` (`getCopyDataMessage`,
    /// fe-protocol3.c: the `PGASYNC_COPY_BOTH` branch is the only one that does
    /// otherwise). So if the epilogue bytes have not yet arrived, `PQisBusy`
    /// returns 1, the loop body never runs, and the COPY reports success without
    /// its status ever being read — deferring the drain into whatever blocking
    /// `PQexec` comes next, and silently giving the libpq backend a weaker
    /// guarantee than the native one's `drain_epilogue`.
    ///
    /// The `PQisBusy` gate in `copy_end_status` itself must stay: see its docs for
    /// the `COPY_BOTH` livelock it prevents. This waits for readability instead of
    /// calling `PQgetResult` unconditionally, which would block the executor.
    async fn copy_out_drain_epilogue(
        &mut self,
        cancellation_token: &CancellationToken,
    ) -> Result<()> {
        loop {
            while unsafe { PQisBusy(self.conn) } == 0 {
                let raw = unsafe { PQgetResult(self.conn) };
                if raw.is_null() {
                    return Ok(());
                }
                // Wrapped so PQclear runs on drop; libpq needs every result reclaimed.
                let res = PgResult::new(raw);
                match res.status() {
                    ExecStatusType::PGRES_FATAL_ERROR => {
                        let message = res
                            .error_message()
                            .unwrap_or_else(|| "Unknown error".to_string());
                        let server = res.server_error();
                        let code = server.as_ref().and_then(|server| server.code);
                        let sqlstate = code.as_ref().map_or("", SqlState::as_str);
                        warn!("COPY OUT failed after CopyDone [{sqlstate}]: {message}");
                        return Err(ReplicationError::from_server(
                            server,
                            format!("COPY OUT failed after CopyDone: {message}"),
                        ));
                    }
                    // Defensive: a COPY-status result would never clear
                    // `PQisBusy`, so bailing out is what keeps this from
                    // spinning. Not reachable by the analysis above.
                    ExecStatusType::PGRES_COPY_IN
                    | ExecStatusType::PGRES_COPY_OUT
                    | ExecStatusType::PGRES_COPY_BOTH => return Ok(()),
                    _ => {}
                }
            }

            let async_fd = self
                .async_fd
                .as_ref()
                .ok_or_else(|| ReplicationError::protocol("AsyncFd not initialized".to_string()))?;

            tokio::select! {
                biased;
                _ = cancellation_token.cancelled() => {
                    return Err(ReplicationError::Cancelled(
                        "COPY OUT cancelled while draining the epilogue".to_string(),
                    ));
                }
                guard_result = async_fd.readable() => {
                    let mut guard = guard_result.map_err(|e| {
                        ReplicationError::protocol(format!(
                            "Failed to wait for socket readability: {e}"
                        ))
                    })?;

                    if unsafe { PQconsumeInput(self.conn) } == 0 {
                        let error_msg = self.last_error_message();
                        return Err(ReplicationError::transient_connection(format!(
                            "PQconsumeInput failed while draining the COPY epilogue: {error_msg}"
                        )));
                    }
                    guard.clear_ready();
                }
            }
        }
    }

    /// Abandon an in-flight `COPY ... TO STDOUT`.
    ///
    /// There is no protocol-level early exit from a COPY OUT — the client sends
    /// nothing and `PQputCopyEnd` is illegal in `PGRES_COPY_OUT` — so the only
    /// ways to stop early are to read the whole relation or hang up. This marks
    /// the connection dead; the caller drops it, `PQfinish` sends Terminate, and
    /// the server aborts the COPY and its transaction.
    pub(crate) fn copy_out_abort(&mut self) {
        if self.copy.is_out() {
            self.copy = CopyMode::Idle;
            self.mark_dead();
        }
    }

    /// Register the connection's socket with the reactor and put libpq into
    /// non-blocking mode.
    ///
    /// **Idempotent.** Nothing re-creates `PQsocket`'s fd after connect (no
    /// `PQreset`), so a second call has nothing to do; it would only dup and
    /// register the socket again.
    ///
    /// The socket is registered as a `dup`, not libpq's own descriptor: libpq closes
    /// its socket itself on a fatal error (`pqDropConnection`) while the `PGconn`
    /// stays alive, and `AsyncFd` requires its fd to stay open until dropped.
    ///
    /// Every entry point that enters a COPY calls this, and `copy_out_begin_async` is
    /// the one that can legitimately run **more than once per connection**: a
    /// COPY OUT completes, its epilogue is drained, and the connection returns to
    /// idle ready for the next table. The replication entry points are protected
    /// only by accident — their `exec` fails first on a connection already in
    /// COPY — so the guard belongs here, not at one call site.
    ///
    /// A reconnect builds a fresh `PgReplicationConnection` with `async_fd: None`, so there is no case where the fd changes while this returns early.
    fn initialize_async_socket(&mut self) -> Result<()> {
        if self.async_fd.is_some() {
            return Ok(());
        }

        // Put libpq into non-blocking mode so that PQputCopyData, PQflush, etc.. never block the calling thread.
        // Before `PQsocket`: switching modes flushes the send queue, which can hit a
        // fatal error and make libpq close its socket.
        let ret = unsafe { PQsetnonblocking(self.conn, 1) };
        if ret != 0 {
            return Err(ReplicationError::protocol(
                "Failed to set non-blocking mode on PostgreSQL connection".to_string(),
            ));
        }

        let sock: RawFd = unsafe { PQsocket(self.conn) };
        if sock < 0 {
            return Err(ReplicationError::protocol(
                "Invalid PostgreSQL socket".to_string(),
            ));
        }

        // SAFETY: `sock` was just returned by `PQsocket` on a live connection that we
        // hold `&mut` to, so it is open for the duration of this call.
        let async_fd = register_dup(unsafe { BorrowedFd::borrow_raw(sock) }).map_err(|e| {
            ReplicationError::protocol(format!(
                "Failed to register PostgreSQL socket with the reactor: {e}"
            ))
        })?;

        self.async_fd = Some(async_fd);

        Ok(())
    }

    /// Get copy data from replication stream (truly async, non-blocking)
    ///
    /// This method implements a **drain-loop batch queue** optimization:
    /// after each `PQconsumeInput`, ALL available messages are drained from
    /// libpq into an internal `VecDeque`. Subsequent calls return from the
    /// queue without any syscall, epoll, or `select!` overhead.
    ///
    /// When the `io-uring` feature is enabled, socket readiness monitoring
    /// uses io_uring `POLL_ADD` instead of epoll, reducing syscall overhead.
    ///
    /// # Arguments
    /// * `cancellation_token` - Cancellation token to abort the operation
    ///
    /// # Returns
    /// * `Ok(data)` - Successfully received data as zero-copy Bytes
    /// * `Err(ReplicationError::Cancelled(_))` - Operation was cancelled by the caller
    /// * `Err(ReplicationError::TransientConnection(_))` - The COPY stream ended (server
    ///   CopyDone/CommandComplete) or the transport broke; reconnect to resume
    /// * `Err(_)` - Other errors occurred (server-reported SQLSTATE, protocol errors)
    pub async fn get_copy_data_async(
        &mut self,
        cancellation_token: &CancellationToken,
    ) -> Result<Bytes> {
        self.ensure_replication_mode()?;
        // For replication a clean CopyDone means the stream ended under us, which
        // is a reconnect trigger — so the `None` terminal becomes an error here,
        // exactly as before this was factored out.
        match self.pump_copy(cancellation_token).await? {
            Some(payload) => Ok(payload),
            None => Err(CopyEnd::Done.to_error()),
        }
    }

    /// Drive the COPY read loop one payload at a time.
    ///
    /// `Ok(Some(payload))` is a CopyData frame, `Ok(None)` is a clean `CopyDone`,
    /// and `Err` is a failure. Shared by replication streaming (where `None` is an
    /// error) and `COPY ... TO STDOUT` (where `None` is success).
    async fn pump_copy(&mut self, cancellation_token: &CancellationToken) -> Result<Option<Bytes>> {
        loop {
            // ── Fast path: return from pre-drained queue ──
            if let Some(msg) = self.pop_pending() {
                return Ok(Some(msg));
            }

            // Queue empty: a latched end of stream now takes effect.
            if let Some(end) = self.copy_end() {
                return match end {
                    CopyEnd::Done => Ok(None),
                    failed => Err(failed.to_error()),
                };
            }

            // ── Try to drain any messages already buffered inside libpq ──
            match Self::drain_fields(self.conn, &mut self.copy, &mut self.read_buf)? {
                // Messages queued and/or the stream ended: loop to pop, then latch.
                DrainResult::Progressed => continue,
                DrainResult::WouldBlock => {} // need to wait for socket
            }

            // ── Wait for socket readability or cancellation ──
            let async_fd = self
                .async_fd
                .as_ref()
                .ok_or_else(|| ReplicationError::protocol("AsyncFd not initialized".to_string()))?;

            tokio::select! {
                biased;
                _ = cancellation_token.cancelled() => {
                    return self.handle_cancellation();
                }
                guard_result = async_fd.readable() => {
                    let mut guard = guard_result.map_err(|e| {
                        ReplicationError::protocol(format!("Failed to wait for socket readability: {e}"))
                    })?;

                    // Consume input from OS socket into libpq's buffer
                    let consumed = unsafe { PQconsumeInput(self.conn) };
                    if consumed == 0 {
                        let error_msg = self.last_error_message();
                        return Err(ReplicationError::transient_connection(format!(
                            "PQconsumeInput failed: {error_msg}"
                        )));
                    }

                    // Drain all available messages
                    match Self::drain_fields(self.conn, &mut self.copy, &mut self.read_buf)? {
                        DrainResult::Progressed => {
                            // Messages queued and/or the stream ended; the next
                            // loop iteration pops the queue, then the latch.
                            // Guard drops and clears ready flag.
                        }
                        DrainResult::WouldBlock => {
                            // No complete message yet, clear ready flag to re-arm epoll
                            guard.clear_ready();
                        }
                    }
                }
            }
        }
    }

    /// One drain pass over whatever libpq has already buffered.
    ///
    /// Takes disjoint field borrows instead of `&mut self` so it can also be called from inside the `select!` in [`pump_copy`](Self::pump_copy), where`async_fd` is borrowed for the whole block. A `&mut self` signature would erase the field granularity the borrow checker needs there: it can see that `conn`, `copy` and `read_buf` are disjoint from `async_fd`, but only through direct field access, never through a method. Hence an associated function rather than a method.
    #[inline]
    fn drain_fields(
        conn: *mut PGconn,
        copy: &mut CopyMode,
        read_buf: &mut BytesMut,
    ) -> Result<DrainResult> {
        let stream = copy
            .stream_mut()
            .ok_or_else(|| ReplicationError::protocol("no COPY in progress".to_string()))?;
        drain_buffered_messages(conn, &mut stream.pending, read_buf, &mut stream.end)
    }

    /// Pop the next pre-drained message, if any.
    #[inline]
    fn pop_pending(&mut self) -> Option<Bytes> {
        self.copy.stream_mut()?.pending.pop_front()
    }

    /// Whether any pre-drained message is still queued.
    #[inline]
    fn has_pending(&self) -> bool {
        match &self.copy {
            CopyMode::Idle => false,
            CopyMode::Replication(s) | CopyMode::Out(s) => !s.pending.is_empty(),
        }
    }

    /// The latched terminal, if the stream has ended.
    #[inline]
    fn copy_end(&self) -> Option<&CopyEnd> {
        match &self.copy {
            CopyMode::Idle => None,
            CopyMode::Replication(s) | CopyMode::Out(s) => s.end.as_ref(),
        }
    }

    /// Handle cancellation: check for remaining buffered data before returning.
    fn handle_cancellation(&mut self) -> Result<Option<Bytes>> {
        debug!("Cancellation detected in get_copy_data_async");
        // Return any queued message first
        if let Some(msg) = self.pop_pending() {
            info!("Found queued data after cancellation, returning it");
            return Ok(Some(msg));
        }
        // Try one last drain.
        //
        // A transport failure here is deliberately NOT propagated: the caller has
        // already asked to stop, and the stream layer treats `Cancelled` as a clean
        // terminal. Turning a requested shutdown into a transport error would make
        // every cancel-on-a-dying-socket look like a failure. The streaming path
        // (`get_copy_data_async`) still throws it — that is where the silent stall
        // was.
        // No COPY in flight is not an error here: the caller already asked to
        // stop, so "nothing was buffered" is the answer, not a protocol fault.
        let drained = if matches!(self.copy, CopyMode::Idle) {
            Ok(DrainResult::WouldBlock)
        } else {
            Self::drain_fields(self.conn, &mut self.copy, &mut self.read_buf)
        };
        match drained {
            Ok(DrainResult::Progressed) => {
                if let Some(msg) = self.pop_pending() {
                    info!("Found buffered data after cancellation, returning it");
                    return Ok(Some(msg));
                }
                if let Some(end) = self.copy_end() {
                    info!("COPY stream ended during cancellation check");
                    return match end {
                        CopyEnd::Done => Ok(None),
                        failed => Err(failed.to_error()),
                    };
                }
            }
            Ok(DrainResult::WouldBlock) => {
                info!("Cancellation token triggered with no buffered data");
            }
            Err(e) => {
                // The drain loop pushes into `pending_messages` as it goes and
                // only then hits the failure, so a partial batch can be sitting
                // in the queue. Those frames were fully received before the
                // transport broke and are just as valid as the ones the
                // `Progressed` arm delivers — dropping them here would make this
                // function treat already-received data two different ways
                // depending on which frame the failure landed on.
                if let Some(msg) = self.pop_pending() {
                    info!("Delivering data queued before the cancellation drain failed");
                    return Ok(Some(msg));
                }
                debug!("Transport failed during cancellation drain, reporting cancel: {e}");
            }
        }
        Err(ReplicationError::Cancelled(
            "Operation cancelled".to_string(),
        ))
    }

    /// Get the last error message from the connection
    fn last_error_message(&self) -> String {
        conn_error(self.conn, "Unknown error")
    }

    /// Helper: Send data via COPY protocol and flush (async, non-blocking)
    ///
    /// Uses `AsyncFd::writable()` to avoid blocking the executor thread while
    /// waiting for the socket to become writable during `PQflush`.
    ///
    /// `PQputCopyData` runs when this is called, not when the future is first polled, so await the
    /// result right away: a future dropped unpolled would leave the message queued but unflushed.
    fn put_copy_data(&mut self, data: Bytes) -> impl Future<Output = Result<()>> + '_ {
        // Queued before the future exists, so `data` is not held across the flush await.
        let queued = self.queue_copy_data(&data);
        async move {
            queued?;
            self.flush_until_done().await
        }
    }

    fn queue_copy_data(&mut self, data: &[u8]) -> Result<()> {
        let result = unsafe {
            PQputCopyData(
                self.conn,
                data.as_ptr() as *const std::os::raw::c_char,
                data.len() as i32,
            )
        };

        if result != 1 {
            let error_msg = self.last_error_message();
            return Err(ReplicationError::protocol(format!(
                "Failed to send data via COPY protocol: {error_msg}"
            )));
        }
        Ok(())
    }

    /// Send a client CopyDone (`PQputCopyEnd`) to end the COPY stream cleanly.
    ///
    /// Idempotent: a no-op when not in replication mode. Flushes through `flush_until_done`, as `put_copy_data` does. Trailing results are reclaimed by `PQfinish` on drop (matching `close_replication_connection`), so we do not drain `PQgetResult` here.
    pub(crate) async fn end_copy(&mut self) -> Result<()> {
        if !self.copy.is_replication() {
            return Ok(());
        }
        // Mark the copy ended up front: even if a flush below errors out, this keeps `close_replication_connection` on drop from redundantly re-sending CopyEnd on an already-half-closed connection.
        self.copy = CopyMode::Idle;
        // PQputCopyEnd: 1 = queued, 0 = would block (nonblocking mode), -1 = err.
        loop {
            match unsafe { PQputCopyEnd(self.conn, ptr::null()) } {
                1 => break,
                // Would block: fully drain libpq's output buffer before retrying PQputCopyEnd. Flushing only once then retrying wastes an FFI round-trip per partial flush; not flushing at all would spin (the socket stays writable while the buffer is never emptied).
                0 => self.flush_until_done().await?,
                _ => {
                    let msg = self.last_error_message();
                    return Err(ReplicationError::protocol(format!(
                        "PQputCopyEnd failed: {msg}"
                    )));
                }
            }
        }
        // Flush the CopyDone to the socket.
        self.flush_until_done().await
    }

    /// Check if the connection is still alive
    pub(crate) fn is_alive(&self) -> bool {
        if self.conn.is_null() || self.dead || self.in_flight {
            return false;
        }

        // A latched COPY end means this connection can no longer produce WAL even
        // though libpq still reports CONNECTION_OK: a walsender that finished sends
        // CommandComplete, which surfaces as `PQgetCopyData == -1` with no error and
        // leaves `PQstatus` healthy. Reporting "alive" there kept
        // `next_event_with_retry` from ever reaching `recover_connection`, so the
        // stream retried the sticky latch three times and then handed the consumer a
        // transient error indefinitely — `EventStream::poll_next` yields
        // `Some(Err(..))` for a transient error *without* setting `terminated`, so a
        // `futures::Stream` consumer spins instead of reconnecting. `copy_end` is
        // cleared by `start_replication`, and recovery replaces the connection
        // wholesale, so this cannot latch permanently.
        //
        // Gated on an empty queue to match the delivery order `get_copy_data_async`
        // already uses: `drain_buffered_messages` can latch `copy_end` in the same
        // pass that queues up to `MAX_DRAIN_BATCH` frames, and those frames are
        // popped *before* the latch is honoured. Reporting "dead" while they are
        // still pending lets a health check swap the connection out from under
        // them, discarding received WAL that has not been handed to the consumer.
        if self.copy_end().is_some() && !self.has_pending() {
            return false;
        }

        unsafe { PQstatus(self.conn) == ConnStatusType::CONNECTION_OK }
    }

    /// Force the connection to report dead.
    ///
    /// The COPY read paths latch `copy_end` themselves, but a failing *command*
    /// does not: `start_replication` returns `Err` while `PQstatus` stays
    /// `CONNECTION_OK`, so a half-initialised recovery — a live connection that
    /// never entered COPY mode — still looked healthy. See the call site in
    /// `LogicalReplicationStream::recover_connection`.
    pub(crate) fn mark_dead(&mut self) {
        self.dead = true;
    }

    /// Get the server version
    pub fn server_version(&self) -> i32 {
        unsafe { PQserverVersion(self.conn) }
    }

    /// A handle that asks the server to cancel this connection's running command, usable after the connection is gone.
    ///
    /// `None` when the connection has no socket, or when it is encrypted and libpq is older than 17.6, whose only safe cancel would send the key in plaintext.
    pub(crate) fn cancel_handle(&self) -> Option<CancelHandle> {
        self.cancel_handle_with(EncryptedCancelApi::load())
    }

    /// [`cancel_handle`](Self::cancel_handle) through `api`, or as a libpq older than 17.6 when it is `None`.
    fn cancel_handle_with(&self, api: Option<EncryptedCancelApi>) -> Option<CancelHandle> {
        // SAFETY: `self.conn` is a live `PGconn` or null, which every function below accepts.
        unsafe {
            if PQsocket(self.conn) < 0 {
                return None;
            }
            if let Some(api) = api {
                return ptr::NonNull::new((api.create)(self.conn))
                    .map(|cancel| CancelHandle(CancelRoute::Encrypted(cancel, api)));
            }
            if PQsslInUse(self.conn) != 0 || PQgssEncInUse(self.conn) != 0 {
                warn!("libpq before 17.6 cannot safely encrypt a cancel request, so this encrypted connection gets none");
                return None;
            }
            ptr::NonNull::new(PQgetCancel(self.conn))
                .map(|cancel| CancelHandle(CancelRoute::Plain(cancel)))
        }
    }

    /// Start physical replication
    pub fn start_physical_replication(
        &mut self,
        slot_name: Option<&str>,
        start_lsn: XLogRecPtr,
        timeline_id: Option<u32>,
    ) -> Result<()> {
        let sql = crate::sql_builder::build_start_physical_replication_sql(
            slot_name,
            start_lsn,
            timeline_id,
        )?;

        debug!("Starting physical replication: {}", sql);
        let _result = self.exec(&sql)?;

        self.enter_copy(CopyMode::Replication(CopyStream::default()))?;

        debug!("Physical replication started successfully");
        Ok(())
    }

    /// Upload a backup manifest in preparation for an incremental base backup.
    ///
    /// Sends `UPLOAD_MANIFEST` and streams `manifest` (the `backup_manifest` file from the prior full backup) into the resulting CopyIn. The server keeps it for the duration of the connection, so the following  [`base_backup`](Self::base_backup) with [`BaseBackupOptions::incremental`] must run on this same connection.
    ///
    /// Requires PostgreSQL 17+. The server also needs `summarize_wal = on`, or the subsequent incremental backup fails with a WAL-summary error.
    pub fn upload_manifest(&mut self, manifest: &[u8]) -> Result<()> {
        crate::sql_builder::check_upload_manifest_version(self.server_version())?;

        let c_query = CString::new("UPLOAD_MANIFEST")
            .map_err(|e| ReplicationError::protocol(format!("Invalid query string: {e}")))?;

        // `exec` rejects PGRES_COPY_IN, and PQputCopyData would have to be
        // flush-looped in non-blocking mode. This is a one-shot setup step on a
        // connection that has not started streaming yet, so drop to blocking
        // for the transfer and restore the caller's mode afterwards.
        let was_nonblocking = unsafe { PQisnonblocking(self.conn) } == 1;
        if was_nonblocking && unsafe { PQsetnonblocking(self.conn, 0) } != 0 {
            return Err(ReplicationError::protocol(
                "Failed to set blocking mode for UPLOAD_MANIFEST".to_string(),
            ));
        }
        let restore = |conn| {
            if was_nonblocking {
                unsafe { PQsetnonblocking(conn, 1) };
            }
        };

        debug!("Uploading backup manifest ({} bytes)", manifest.len());
        let res = unsafe { PQexec(self.conn, c_query.as_ptr()) };
        if res.is_null() {
            restore(self.conn);
            return Err(ReplicationError::protocol(
                "UPLOAD_MANIFEST failed - null result".to_string(),
            ));
        }
        let pg_result = PgResult::new(res);
        if !matches!(pg_result.status(), ExecStatusType::PGRES_COPY_IN) {
            restore(self.conn);
            return Err(server_failure(
                pg_result.server_error(),
                pg_result.error_message(),
                "UPLOAD_MANIFEST did not enter CopyIn mode",
            ));
        }
        drop(pg_result);

        // The server validates the manifest only once the CopyIn completes, so
        // the whole payload goes out before any verdict is available.
        for chunk in manifest.chunks(COPY_IN_CHUNK) {
            let sent = unsafe {
                PQputCopyData(
                    self.conn,
                    chunk.as_ptr().cast::<std::os::raw::c_char>(),
                    chunk.len() as i32,
                )
            };
            if sent != 1 {
                let error_msg = self.last_error_message();
                restore(self.conn);
                return Err(ReplicationError::protocol(format!(
                    "PQputCopyData failed while uploading manifest: {error_msg}"
                )));
            }
        }
        if unsafe { PQputCopyEnd(self.conn, ptr::null()) } != 1 {
            let error_msg = self.last_error_message();
            restore(self.conn);
            return Err(ReplicationError::protocol(format!(
                "PQputCopyEnd failed while uploading manifest: {error_msg}"
            )));
        }

        // Drain every trailing result; libpq needs them reclaimed and the first
        // failure carries the manifest diagnostics.
        let mut failure = None;
        loop {
            let raw = unsafe { PQgetResult(self.conn) };
            if raw.is_null() {
                break;
            }
            let res = PgResult::new(raw);
            if !matches!(res.status(), ExecStatusType::PGRES_COMMAND_OK) && failure.is_none() {
                failure = Some(server_failure(
                    res.server_error(),
                    res.error_message(),
                    "UPLOAD_MANIFEST failed",
                ));
            }
        }
        restore(self.conn);

        match failure {
            Some(e) => Err(e),
            None => {
                debug!("Backup manifest uploaded");
                Ok(())
            }
        }
    }

    /// Start a base backup with options
    pub fn base_backup(&mut self, options: &BaseBackupOptions) -> Result<PgResult> {
        let base_backup_sql =
            crate::sql_builder::prepare_base_backup(self.server_version(), options)?;

        debug!("Starting base backup: {}", base_backup_sql);
        let result = self.exec(&base_backup_sql)?;

        self.enter_copy(CopyMode::Replication(CopyStream::default()))?;

        debug!("Base backup started successfully");
        Ok(result)
    }

    fn close_replication_connection(&mut self) {
        if !self.conn.is_null() {
            info!("Closing PostgreSQL replication connection");

            // If we're in replication mode, try to end the copy gracefully
            if self.copy.is_replication() {
                debug!("Ending COPY mode before closing connection");
                unsafe {
                    // Try to end the copy operation gracefully, This is important to properly close the replication stream
                    let result = PQputCopyEnd(self.conn, ptr::null());
                    if result != 1 {
                        warn!(
                            "Failed to end COPY mode gracefully: {}",
                            self.last_error_message()
                        );
                    } else {
                        debug!("COPY mode ended gracefully");
                    }
                }
                self.copy = CopyMode::Idle;
            }

            // Drop the reactor's dup FIRST so `PQfinish`'s close is the last reference to the socket: the FIN then goes out right after Terminate instead of waiting for this struct's fields to drop.
            self.async_fd = None;

            unsafe {
                PQfinish(self.conn);
            }

            // Clear the connection pointer and reset state
            self.conn = std::ptr::null_mut();
            if let Some(stream) = self.copy.stream_mut() {
                stream.pending.clear();
            }

            info!("PostgreSQL replication connection closed and cleaned up");
        } else {
            info!("Connection already closed or was never initialized");
        }
    }
}

impl Drop for PgReplicationConnection {
    fn drop(&mut self) {
        self.close_replication_connection();
    }
}

// Make the connection Send by ensuring exclusive access
// # Safety: `PgReplicationConnection` wraps `*mut PGconn` which is neither `Send` nor `Sync` by default because of the raw pointer.  We implement `Send` manually because the connection can safely be moved to another thread.  All access goes through `&mut self`, so only one task ever touches the libpq handle at a time.
unsafe impl Send for PgReplicationConnection {}

type CancelCreateFn = unsafe extern "C" fn(*mut PGconn) -> *mut PGcancelConn;
type CancelBlockingFn = unsafe extern "C" fn(*mut PGcancelConn) -> c_int;
type CancelErrorMessageFn = unsafe extern "C" fn(*const PGcancelConn) -> *mut c_char;
type CancelFinishFn = unsafe extern "C" fn(*mut PGcancelConn);

// Checks each signature against pq-sys. A call would link the symbol and fail against a libpq older than 17, an unused constant links none.
const _: CancelCreateFn = PQcancelCreate;
const _: CancelBlockingFn = PQcancelBlocking;
const _: CancelErrorMessageFn = PQcancelErrorMessage;
const _: CancelFinishFn = PQcancelFinish;

/// libpq 17.0 to 17.5 crash in a cancel created for a connection given only a `hostaddr`.
const SAFE_ENCRYPTED_CANCEL_LIBPQ: c_int = 170_006;

/// libpq 17's cancel API, which encrypts a cancel request as its connection was encrypted.
///
/// Found at run time in the libpq this crate calls, so the crate still links against an older libpq and never hands a `PGconn` to another libpq loaded in the process.
#[derive(Clone, Copy)]
struct EncryptedCancelApi {
    /// Allocates a cancel connection that copies the key, options and server address it needs, so it outlives the `PGconn`.
    create: CancelCreateFn,
    blocking: CancelBlockingFn,
    /// The message stays owned by the cancel connection and valid until the next call on it.
    error_message: CancelErrorMessageFn,
    /// Frees what `create` allocated.
    finish: CancelFinishFn,
}

impl EncryptedCancelApi {
    /// The API of the libpq this process loaded, `None` before libpq 17.6.
    fn load() -> Option<Self> {
        // SAFETY: `PQlibVersion` takes no argument and only returns a constant.
        if unsafe { PQlibVersion() } < SAFE_ENCRYPTED_CANCEL_LIBPQ {
            return None;
        }
        Self::found_in(&LinkedLibpq::open()?)
    }

    /// The API of the libpq in `libpq`, whose functions stay callable while that object stays loaded.
    fn found_in(libpq: &LinkedLibpq) -> Option<Self> {
        let create = libpq.symbol(c"PQcancelCreate")?;
        let blocking = libpq.symbol(c"PQcancelBlocking")?;
        let error_message = libpq.symbol(c"PQcancelErrorMessage")?;
        let finish = libpq.symbol(c"PQcancelFinish")?;
        // SAFETY: each address is the function of that name in the libpq `libpq` holds, whose signature the constants above check against pq-sys.
        unsafe {
            Some(Self {
                create: std::mem::transmute::<*mut c_void, CancelCreateFn>(create),
                blocking: std::mem::transmute::<*mut c_void, CancelBlockingFn>(blocking),
                error_message: std::mem::transmute::<*mut c_void, CancelErrorMessageFn>(
                    error_message,
                ),
                finish: std::mem::transmute::<*mut c_void, CancelFinishFn>(finish),
            })
        }
    }
}

/// A loaded object holding a libpq, open while its symbols are looked up.
struct LinkedLibpq {
    handle: ptr::NonNull<c_void>,
    base: *mut c_void,
}

impl LinkedLibpq {
    /// The object holding the libpq this crate calls.
    fn open() -> Option<Self> {
        Self::containing(libpq_anchor())
    }

    /// The object whose mapping contains `address`.
    ///
    /// An object `dlopen` cannot find by the name `dladdr` gives, as glibc names the main program by `argv[0]`, is searched through the main program's handle.
    fn containing(address: *const c_void) -> Option<Self> {
        let object = loaded_object(address)?;
        // SAFETY: `dli_fname` is the NUL-terminated name `dladdr` gave for a loaded object, and `RTLD_NOLOAD` only takes one more reference to an object already loaded.
        let named = unsafe { libc::dlopen(object.dli_fname, libc::RTLD_LAZY | libc::RTLD_NOLOAD) };
        let handle = ptr::NonNull::new(named).or_else(|| {
            // SAFETY: a null name opens the main program, which is always loaded.
            ptr::NonNull::new(unsafe { libc::dlopen(ptr::null(), libc::RTLD_LAZY) })
        })?;
        Some(Self {
            handle,
            base: object.dli_fbase,
        })
    }

    /// The address of `name` in this object. A lookup through the handle also searches the object's dependencies, so an address in any other object is refused.
    fn symbol(&self, name: &CStr) -> Option<*mut c_void> {
        // SAFETY: `handle` is open until drop, and `name` is NUL-terminated.
        let address = unsafe { libc::dlsym(self.handle.as_ptr(), name.as_ptr()) };
        if address.is_null() || loaded_object(address)?.dli_fbase != self.base {
            return None;
        }
        Some(address)
    }
}

impl Drop for LinkedLibpq {
    fn drop(&mut self) {
        // SAFETY: `handle` came from `dlopen` and is closed only here.
        unsafe { libc::dlclose(self.handle.as_ptr()) };
    }
}

/// An array private to the libpq this crate calls, which every libpq keeps in a function-local static.
///
/// A function pointer would not do, since a program built without PIE takes an imported function's address as its own PLT stub. Nor would the strings `PQresStatus` returns, which another libpq exporting `pgresStatus` can stand in for.
fn libpq_anchor() -> *const c_void {
    // SAFETY: `PQsslAttributeNames` accepts a null connection and only returns a pointer to a static array.
    unsafe { PQsslAttributeNames(ptr::null_mut()) }.cast()
}

/// The loaded object whose mapping contains `address`.
fn loaded_object(address: *const c_void) -> Option<libc::Dl_info> {
    // SAFETY: `Dl_info` holds only pointers, for which all zeroes is a valid value.
    let mut info: libc::Dl_info = unsafe { std::mem::zeroed() };
    // SAFETY: `dladdr` reads `address` only as a number and writes no more than one `Dl_info` to `info`.
    (unsafe { libc::dladdr(address, &mut info) } != 0).then_some(info)
}

/// A request to cancel one connection's running command, which stays valid after that connection is finished.
pub(crate) struct CancelHandle(CancelRoute);

/// Each pointer is allocated by libpq for this handle alone and freed only by its drop.
#[derive(Clone, Copy)]
enum CancelRoute {
    /// A libpq 17 cancel connection, encrypted as the connection was.
    Encrypted(ptr::NonNull<PGcancelConn>, EncryptedCancelApi),
    /// `PQcancel`, which never encrypts, so only for a connection that was not encrypted.
    Plain(ptr::NonNull<PGcancel>),
}

// SAFETY: the handle alone owns its libpq object, which keeps no pointer into its `PGconn`, and libpq lets either be used from any thread.
unsafe impl Send for CancelHandle {}

impl CancelHandle {
    /// Ask the server to cancel the backend's current command, blocking until the request is sent.
    pub(crate) fn cancel(self) -> Result<()> {
        let reason = match self.0 {
            CancelRoute::Encrypted(cancel, api) => {
                // SAFETY: `cancel` came from `PQcancelCreate` and is finished only on drop.
                if unsafe { (api.blocking)(cancel.as_ptr()) } == 1 {
                    return Ok(());
                }
                // SAFETY: as above. libpq gives a non-null cancel connection a NUL-terminated message it owns until the next call on it, and the message is copied before any.
                unsafe { CStr::from_ptr((api.error_message)(cancel.as_ptr())) }
                    .to_string_lossy()
                    .into_owned()
            }
            CancelRoute::Plain(cancel) => {
                let mut message = [0u8; 256];
                let capacity = c_int::try_from(message.len()).unwrap_or(c_int::MAX);
                // SAFETY: `cancel` came from `PQgetCancel` and is freed only on drop, and `message` is writable for the `capacity` bytes libpq may fill.
                let sent = unsafe {
                    PQcancel(
                        cancel.as_ptr(),
                        message.as_mut_ptr().cast::<c_char>(),
                        capacity,
                    )
                };
                if sent == 1 {
                    return Ok(());
                }
                CStr::from_bytes_until_nul(&message)
                    .map_or_else(|_| "no message".into(), CStr::to_string_lossy)
                    .into_owned()
            }
        };
        Err(ReplicationError::transient_connection(format!(
            "Cancel request failed: {}",
            reason.trim_end()
        )))
    }
}

impl Drop for CancelHandle {
    fn drop(&mut self) {
        match self.0 {
            // SAFETY: `cancel` came from `PQcancelCreate`, and this is the only place it is finished.
            CancelRoute::Encrypted(cancel, api) => unsafe { (api.finish)(cancel.as_ptr()) },
            // SAFETY: `cancel` came from `PQgetCancel`, and this is the only place it is freed.
            CancelRoute::Plain(cancel) => unsafe { PQfreeCancel(cancel.as_ptr()) },
        }
    }
}

/// Register a private `dup` of `fd` with the tokio reactor.
///
/// The caller's descriptor is never registered, so whatever the owner does with it
/// (libpq closes its socket on a fatal error while the `PGconn` lives on) cannot
/// leave the `AsyncFd` holding a dangling or reused fd number.
#[inline]
fn register_dup(fd: BorrowedFd<'_>) -> std::io::Result<AsyncFd<OwnedFd>> {
    let owned = fd.try_clone_to_owned()?;
    // SAFETY: `owned` is exclusively ours and open until the `AsyncFd` drops; it is never exposed through `get_mut`/`into_inner`, so `as_raw_fd` stays constant.
    Ok(unsafe { AsyncFd::register(owned) }?)
}

#[cfg(test)]
impl PgReplicationConnection {
    /// Create a null connection for testing (DO NOT call any methods that touch the DB)
    pub(crate) fn null_for_testing() -> Self {
        Self {
            conn: std::ptr::null_mut(),

            async_fd: None,
            copy: CopyMode::Idle,
            read_buf: BytesMut::new(),
            dead: false,
            in_flight: false,
        }
    }

    /// Push a message into the pending queue for testing
    fn push_pending_message_for_testing(&mut self, msg: Bytes) {
        // Seeding implies a COPY: create one if the test has not entered a mode
        // yet, so this keeps working on a bare `null_for_testing()`.
        if self.copy.stream_mut().is_none() {
            self.copy = CopyMode::Replication(CopyStream::default());
        }
        self.copy
            .stream_mut()
            .expect("just set above")
            .pending
            .push_back(msg);
    }

    /// Test-only: a null connection pre-seeded with COPY-data frames that
    /// `get_copy_data_async` serves in order from `pending_messages` before any
    /// FFI. The mode is set to `Replication` so the gate passes.
    ///
    /// Mirrors the native backend's `null_for_testing_with_frames`, giving the
    /// shared stream pump one frame-injection seam across both adapters. The
    /// `conn` pointer is null, so no FFI path (feedback send, CopyDone) is safe
    /// to drive here — those stay backend-specific and integration-tested.
    pub(crate) fn null_for_testing_with_frames(frames: Vec<Bytes>) -> Self {
        let mut conn = Self::null_for_testing();
        conn.copy = CopyMode::Replication(CopyStream::default());
        conn.copy
            .stream_mut()
            .expect("null_for_testing_with_frames sets Replication mode above")
            .pending
            .extend(frames);
        conn
    }
}

/// Safe wrapper for a PostgreSQL result.
pub struct PgResult {
    result: *mut PGresult,
}

impl super::commands::QueryResult for PgResult {
    fn is_ok(&self) -> bool {
        PgResult::is_ok(self)
    }
    fn error_message(&self) -> Option<String> {
        PgResult::error_message(self)
    }
    fn get_value(&self, row: i32, col: i32) -> Option<String> {
        PgResult::get_value(self, row, col)
    }
}

impl PgResult {
    fn new(result: *mut PGresult) -> Self {
        Self { result }
    }

    /// Get the execution status
    pub fn status(&self) -> ExecStatusType {
        unsafe { PQresultStatus(self.result) }
    }

    /// Check if the result is OK
    pub fn is_ok(&self) -> bool {
        matches!(
            self.status(),
            ExecStatusType::PGRES_TUPLES_OK | ExecStatusType::PGRES_COMMAND_OK
        )
    }

    /// Get number of tuples (rows)
    pub fn ntuples(&self) -> i32 {
        unsafe { PQntuples(self.result) }
    }

    /// Get number of fields (columns)
    pub fn nfields(&self) -> i32 {
        unsafe { PQnfields(self.result) }
    }

    /// Get a field value as string. Lossy for non-UTF-8 data — use [`get_bytes`](Self::get_bytes) for lossless access.
    pub fn get_value(&self, row: i32, col: i32) -> Option<String> {
        let bytes = self.get_bytes(row, col)?;
        Some(String::from_utf8_lossy(bytes).into_owned())
    }

    /// Get a field value as raw bytes, borrowed until this `PgResult` drops.
    ///
    /// `None` for SQL `NULL` or an out-of-range/negative index. Byte-exact,
    /// unlike the lossy `get_value`. Owned variant: [`Self::get_bytes_owned`].
    pub fn get_bytes(&self, row: i32, col: i32) -> Option<&[u8]> {
        if row < 0 || col < 0 || row >= self.ntuples() || col >= self.nfields() {
            return None;
        }
        if unsafe { PQgetisnull(self.result, row, col) } != 0 {
            return None;
        }
        let ptr = unsafe { PQgetvalue(self.result, row, col) };
        if ptr.is_null() {
            return None;
        }
        let len = unsafe { PQgetlength(self.result, row, col) };
        if len < 0 {
            return None;
        }
        // SAFETY: non-null `ptr` to `len` initialized bytes owned by
        // `self.result` (freed only in `Drop`). The `&self` slice cannot outlive
        // it and `PgResult` is not `Sync`, so there is no aliasing.
        Some(unsafe { core::slice::from_raw_parts(ptr.cast::<u8>(), len as usize) })
    }

    /// [`Self::get_bytes`] copied into a `Vec`, to outlive this `PgResult`.
    pub fn get_bytes_owned(&self, row: i32, col: i32) -> Option<Vec<u8>> {
        self.get_bytes(row, col).map(<[u8]>::to_vec)
    }

    /// Get error message if any
    pub fn error_message(&self) -> Option<String> {
        // SAFETY: libpq returns NULL or a NUL-terminated string owned by the result, copied out before it is cleared.
        unsafe { cstr_lossy(PQresultErrorMessage(self.result)) }
    }

    /// The server's `ErrorResponse` behind this result, `None` when the failure
    /// arose in libpq itself (which sets none of severity, SQLSTATE or message).
    ///
    /// Unlike [`error_message`](Self::error_message), its SQLSTATE is stable
    /// across PostgreSQL major versions, so it is what
    /// `ReplicationError::from_server` classifies on. Crate-internal: `exec` maps every non-OK result to `Err`, so callers never hold a failing result.
    fn server_error(&self) -> Option<ServerError> {
        let text = |field: u8| {
            self.error_field(field)
                .map(|value| value.to_string_lossy().into_owned())
        };
        let severity = text(PG_DIAG_SEVERITY_NONLOCALIZED).or_else(|| text(PG_DIAG_SEVERITY));
        let code = self.error_field(PG_DIAG_SQLSTATE);
        let message = text(PG_DIAG_MESSAGE_PRIMARY);
        if severity.is_none() && code.is_none() && message.is_none() {
            return None;
        }
        Some(ServerError {
            severity: severity.unwrap_or_default(),
            code: code
                .and_then(|code| <[u8; 5]>::try_from(code.to_bytes()).ok())
                .and_then(SqlState::new),
            message: message.unwrap_or_default(),
            detail: text(PG_DIAG_MESSAGE_DETAIL),
            hint: text(PG_DIAG_MESSAGE_HINT),
            routine: text(PG_DIAG_SOURCE_FUNCTION),
        })
    }

    /// One `PQresultErrorField`, borrowed from the result.
    fn error_field(&self, field: u8) -> Option<&CStr> {
        // SAFETY: `PQresultErrorField` returns NULL or a NUL-terminated string
        // owned by `self.result`, which is not modified after creation and freed
        // only in `Drop`, so the borrow cannot outlive it.
        let ptr = unsafe { PQresultErrorField(self.result, i32::from(field)) };
        (!ptr.is_null()).then(|| unsafe { CStr::from_ptr(ptr) })
    }
}

impl Drop for PgResult {
    fn drop(&mut self) {
        if !self.result.is_null() {
            unsafe {
                PQclear(self.result);
            }
        }
    }
}

// # Safety: `PgResult` wraps `*mut PGresult`. Async commands hold a result across awaits, so one lives in the future's generator state, but each result is owned by a single task and never shared.
unsafe impl Send for PgResult {}

// ── Free functions for the drain-loop optimization ────────────────────────
// These are free functions (not methods) to avoid borrow-checker conflicts:
// `get_copy_data_async` needs `&self.async_fd` (immutable borrow of struct)
// while simultaneously calling these to mutate `pending_messages` / `read_buf`.

/// Classify why the COPY stream ended.
///
/// `PQgetCopyData` returns -1 both for a clean `CopyDone` and for a server error
/// that terminated the stream — only the trailing `PGresult` distinguishes them.
/// Without this, `pg_terminate_backend`, a `wal_sender_timeout` expiry, or a slot
/// invalidation are indistinguishable from a graceful shutdown, and the caller
/// reports a clean exit while the server's diagnostics are discarded.
///
/// `PQgetResult` blocks on a non-blocking connection when the result is not yet
/// complete, so results are only collected while `PQisBusy` says libpq has
/// already parsed one. An `ErrorResponse` that ended the COPY is always
/// available: libpq stores it before leaving copy mode.
///
/// A COPY-status result is terminal here, and must be, or this loop never ends.
/// In `COPY_BOTH` — which is every logical and physical replication stream — a
/// *server* CopyDone does not leave copy mode: `getCopyDataMessage` moves
/// `asyncStatus` to `PGASYNC_COPY_IN` ("If we're in COPY_BOTH mode, return to
/// COPY_IN mode", fe-protocol3.c) and returns -1. In that state `PQisBusy` is
/// always 0 (it is `asyncStatus == PGASYNC_BUSY`, fe-exec.c), and `PQgetResult`
/// dispatches to `getCopyResult`, which falls through to "Otherwise, invent a
/// suitable PGresult" and hands back a fresh `PGRES_COPY_IN` *without* touching
/// `asyncStatus`. So the result is never null, never `PGRES_FATAL_ERROR`, and
/// `PQisBusy` never flips: a 100%-CPU livelock that allocates and frees a
/// `PGresult` per iteration, with no cancellation point. A physical walsender
/// sends exactly this unprompted CopyDone at a timeline switch.
///
/// `PQputCopyEnd` is what breaks it: on `COPY_IN` it sets
/// `asyncStatus = PGASYNC_BUSY` ("Return to active duty", fe-exec.c), which is
/// also what makes the loop condition false. It is only legal in
/// `COPY_IN`/`COPY_BOTH` — in `COPY_OUT` it returns -1 and appends
/// "no COPY in progress" to the connection's error message, so it is not called
/// there.
fn copy_end_status(conn: *mut PGconn) -> ReadResult {
    let mut end = ReadResult::CopyDone;

    while unsafe { PQisBusy(conn) } == 0 {
        let raw = unsafe { PQgetResult(conn) };
        if raw.is_null() {
            break;
        }
        // Wrapped so PQclear runs on drop; libpq needs every result reclaimed.
        let res = PgResult::new(raw);
        match res.status() {
            // Still in copy mode: close our half so libpq leaves it, then stop.
            ExecStatusType::PGRES_COPY_IN | ExecStatusType::PGRES_COPY_BOTH => {
                debug!("COPY stream ended by server; sending client CopyDone to leave copy mode");
                unsafe { PQputCopyEnd(conn, ptr::null()) };
                break;
            }
            // Same livelock shape, but PQputCopyEnd is illegal here.
            ExecStatusType::PGRES_COPY_OUT => break,
            ExecStatusType::PGRES_FATAL_ERROR if matches!(end, ReadResult::CopyDone) => {
                let message = res
                    .error_message()
                    .unwrap_or_else(|| "Unknown error".to_string());
                let server = res.server_error();
                let code = server.as_ref().and_then(|server| server.code);
                let sqlstate = code.as_ref().map_or("", SqlState::as_str);
                warn!("COPY stream terminated by server [{sqlstate}]: {message}");
                end = ReadResult::CopyFailed(server, message);
            }
            _ => {}
        }
    }

    if matches!(end, ReadResult::CopyDone) {
        debug!("COPY stream finished gracefully (PQgetCopyData returned -1)");
    }
    end
}

/// Read a single message from libpq's internal buffer using a reusable `BytesMut`.
///
/// Instead of `Bytes::copy_from_slice()` (which allocates a new `Vec` per message),
/// this uses `BytesMut::put_slice() + split().freeze()` which reuses the same
/// backing allocation after the buffer warms up.
#[inline]
fn try_read_buffered_data_raw(conn: *mut PGconn, read_buf: &mut BytesMut) -> Result<ReadResult> {
    let mut buffer: *mut std::os::raw::c_char = ptr::null_mut();
    let result = unsafe { PQgetCopyData(conn, &mut buffer, 1) };

    match result {
        len if len > 0 => {
            if buffer.is_null() {
                return Err(ReplicationError::buffer(
                    "Received null buffer from PQgetCopyData".to_string(),
                ));
            }

            let len = len as usize;
            let src = unsafe { slice::from_raw_parts(buffer as *const u8, len) };

            // Reserve space and copy into the reusable buffer
            read_buf.reserve(len);
            read_buf.put_slice(src);

            // Split off the message as a frozen Bytes (zero-copy reference counting)
            let data = read_buf.split().freeze();

            // Free the buffer allocated by PostgreSQL
            unsafe { PQfreemem(buffer as *mut c_void) };
            Ok(ReadResult::Data(data))
        }
        0 => Ok(ReadResult::WouldBlock),
        -1 => Ok(copy_end_status(conn)),
        -2 => {
            let error_msg = unsafe {
                let error_ptr = PQerrorMessage(conn);
                if error_ptr.is_null() {
                    "Unknown error".to_string()
                } else {
                    CStr::from_ptr(error_ptr).to_string_lossy().into_owned()
                }
            };
            // Thrown straight up rather than latched: libpq has no would-block
            // path to -2 (that is what 0 is for), so every -2 is a real,
            // non-socket-resolvable failure and there is nothing to defer.
            // Classified transient so a consumer's own retry policy treats it as
            // retryable. Note it does NOT by itself arm `recover_connection`: the
            // malloc-failure and "no COPY in progress" paths leave `PQstatus` at
            // CONNECTION_OK and do not latch `copy_end`, so `is_alive()` stays
            // true and the stream backs off and retries in place — which is
            // correct, since the message is still buffered.
            Err(ReplicationError::transient_connection(format!(
                "PQgetCopyData error: {error_msg}"
            )))
        }
        other => Err(ReplicationError::protocol(format!(
            "Unexpected PQgetCopyData result: {other}"
        ))),
    }
}

/// Drain ALL available messages from libpq's buffer into the `pending_messages` queue.
///
/// After `PQconsumeInput` fills libpq's internal buffer, this function extracts
/// every complete message in a tight loop — avoiding the overhead of re-entering
/// `select!`, re-checking cancellation, and re-awaiting readiness per message.
#[inline]
fn drain_buffered_messages(
    conn: *mut PGconn,
    pending_messages: &mut VecDeque<Bytes>,
    read_buf: &mut BytesMut,
    copy_end: &mut Option<CopyEnd>,
) -> Result<DrainResult> {
    let mut drained = false;

    for _ in 0..MAX_DRAIN_BATCH {
        match try_read_buffered_data_raw(conn, read_buf) {
            Ok(ReadResult::Data(data)) => {
                pending_messages.push_back(data);
                drained = true;
            }
            Ok(ReadResult::WouldBlock) => break,
            // Latch and stop reading; anything already queued is delivered first.
            Ok(ReadResult::CopyDone) => {
                *copy_end = Some(CopyEnd::Done);
                break;
            }
            Ok(ReadResult::CopyFailed(server, message)) => {
                *copy_end = Some(CopyEnd::Failed(server, message));
                break;
            }
            // A -2 from PQgetCopyData is a real transport failure, not
            // backpressure. Latching it (rather than dropping it and reporting
            // WouldBlock) is what keeps `get_copy_data_async` from going back to
            // await readability on a socket that will never become ready again.
            // Propagate, never swallow. `Err(_) => break` used to report
            // WouldBlock for a hard transport failure, sending the caller back to
            // await readability on a socket libpq had already closed — a silent,
            // permanent stall.
            Err(e) => return Err(e),
        }
    }

    Ok(if drained || copy_end.is_some() {
        DrainResult::Progressed
    } else {
        DrainResult::WouldBlock
    })
}
#[cfg(test)]
mod tests {
    use super::*;

    /// Latch a terminal on a connection that has no COPY in flight yet, which is
    /// what several tests need in order to drive the latch logic directly.
    fn set_copy_end(conn: &mut PgReplicationConnection, end: CopyEnd) {
        if conn.copy.stream_mut().is_none() {
            conn.copy = CopyMode::Replication(CopyStream::default());
        }
        conn.copy.stream_mut().expect("just set").end = Some(end);
    }

    use crate::sql_builder::quote_literal;
    use crate::types::{ReplicationSlotOptions, SlotType};

    fn sanitize_sql_string_value(value: &str) -> String {
        let quoted = quote_literal(value).unwrap();
        quoted[1..quoted.len() - 1].to_owned()
    }

    fn quote_sql_string_value(value: &str) -> String {
        quote_literal(value).unwrap()
    }

    #[test]
    fn test_sanitize_sql_string_value_no_quotes() {
        let input = "test_value";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "test_value");
    }

    #[test]
    fn test_sanitize_sql_string_value_single_quote() {
        let input = "test'value";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "test''value");
    }

    #[test]
    fn test_sanitize_sql_string_value_multiple_quotes() {
        let input = "test'value'with'quotes";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "test''value''with''quotes");
    }

    #[test]
    fn test_sanitize_sql_string_value_sql_injection_attempt() {
        let input = "'; DROP TABLE users; --";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "''; DROP TABLE users; --");
    }

    #[test]
    fn test_sanitize_sql_string_value_empty() {
        let input = "";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "");
    }

    #[test]
    fn test_sanitize_sql_string_value_only_quote() {
        let input = "'";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "''");
    }

    #[test]
    fn test_sanitize_sql_string_value_consecutive_quotes() {
        let input = "''";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "''''");
    }

    #[test]
    fn test_quote_sql_string_value_basic() {
        let input = "test_value";
        let quoted = quote_sql_string_value(input);
        assert_eq!(quoted, "'test_value'");
    }

    #[test]
    fn test_quote_sql_string_value_with_quotes() {
        let input = "test'value";
        let quoted = quote_sql_string_value(input);
        assert_eq!(quoted, "'test''value'");
    }

    #[test]
    fn test_quote_sql_string_value_sql_injection() {
        let input = "'; DROP TABLE users; --";
        let quoted = quote_sql_string_value(input);
        assert_eq!(quoted, "'''; DROP TABLE users; --'");
        // After sanitization, the single quote is escaped, making the SQL injection ineffective
    }

    #[test]
    fn test_quote_sql_string_value_empty() {
        let input = "";
        let quoted = quote_sql_string_value(input);
        assert_eq!(quoted, "''");
    }

    #[test]
    fn test_sanitize_complex_injection_attempt() {
        // Test a more complex SQL injection attempt
        let input = "value' OR '1'='1";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "value'' OR ''1''=''1");

        let quoted = quote_sql_string_value(input);
        assert_eq!(quoted, "'value'' OR ''1''=''1'");
    }

    #[test]
    fn test_sanitize_unicode_with_quotes() {
        let input = "test'值'测试";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "test''值''测试");
    }

    #[test]
    fn test_sanitize_special_chars_without_quotes() {
        // These should not be affected by our sanitization
        let input = "test;value--comment/**/";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "test;value--comment/**/");
    }

    #[test]
    fn test_quote_backslash_and_quote() {
        // A backslash switches quote_literal to the escape-string form ` E'…'`
        // (safe under standard_conforming_strings off or on); both the backslash
        // and the single quote are doubled.
        assert_eq!(
            quote_sql_string_value("test\\'value"),
            r#" E'test\\''value'"#
        );
    }

    #[test]
    fn test_sanitize_newlines_and_quotes() {
        let input = "line1'quote\nline2'quote";
        let sanitized = sanitize_sql_string_value(input);
        assert_eq!(sanitized, "line1''quote\nline2''quote");
    }

    #[test]
    fn test_build_sql_options_empty() {
        let options: Vec<String> = vec![];
        let result = crate::sql_builder::build_sql_options(&options);
        assert_eq!(result, "");
    }

    #[test]
    fn test_build_sql_options_single() {
        let options = vec!["proto_version '2'".to_string()];
        let result = crate::sql_builder::build_sql_options(&options);
        assert_eq!(result, " (proto_version '2')");
    }

    #[test]
    fn test_build_sql_options_multiple() {
        let options = vec![
            "proto_version '2'".to_string(),
            "publication_names '\"my_pub\"'".to_string(),
            "streaming 'on'".to_string(),
        ];
        let result = crate::sql_builder::build_sql_options(&options);
        assert_eq!(
            result,
            " (proto_version '2', publication_names '\"my_pub\"', streaming 'on')"
        );
    }

    #[test]
    fn test_ensure_replication_mode_fails_when_not_replication() {
        let conn = PgReplicationConnection::null_for_testing();
        let err = conn.ensure_replication_mode().unwrap_err();
        assert!(
            err.to_string().contains("not in replication mode"),
            "Expected replication mode error, got: {err}"
        );
    }

    #[test]
    fn test_is_alive_returns_false_for_null_conn() {
        let conn = PgReplicationConnection::null_for_testing();
        assert!(!conn.is_alive());
    }

    #[test]
    fn test_close_replication_connection_null_conn() {
        // Exercises the `else` branch: "Connection already closed or was never initialized"
        let mut conn = PgReplicationConnection::null_for_testing();
        conn.close_replication_connection(); // should not panic
        assert!(conn.conn.is_null());
    }

    #[tokio::test]
    async fn end_copy_noop_when_not_replication_conn() {
        // A conn that is not in replication mode must no-op without touching FFI.
        let mut conn = PgReplicationConnection::null_for_testing();
        assert!(conn.end_copy().await.is_ok());
    }

    #[test]
    fn test_drop_null_conn_does_not_panic() {
        // Exercises Drop impl with a null connection
        let conn = PgReplicationConnection::null_for_testing();
        drop(conn); // should not panic
    }

    // ========================================
    // ReadResult and Bytes integration tests
    // ========================================

    #[test]
    fn test_read_result_data_variant_with_bytes() {
        use bytes::Bytes;

        let data = Bytes::from(vec![1u8, 2, 3, 4, 5]);
        let result = ReadResult::Data(data.clone());

        match result {
            ReadResult::Data(b) => {
                assert_eq!(b.len(), 5);
                assert_eq!(b[0], 1);
                assert_eq!(b[4], 5);
                assert_eq!(b, data);
            }
            _ => panic!("Expected ReadResult::Data"),
        }
    }

    #[test]
    fn test_read_result_data_bytes_zero_copy_slice() {
        use bytes::Bytes;

        // Verify that slicing Bytes from ReadResult::Data is zero-copy
        let original = Bytes::from(vec![10u8, 20, 30, 40, 50, 60, 70, 80]);
        let result = ReadResult::Data(original.clone());

        match result {
            ReadResult::Data(b) => {
                // Slicing Bytes should produce a reference to the same allocation
                let slice = b.slice(2..6);
                assert_eq!(slice, Bytes::from_static(&[30, 40, 50, 60]));
                assert_eq!(b.len(), 8);
            }
            _ => panic!("Expected ReadResult::Data"),
        }
    }

    #[test]
    fn test_read_result_data_empty_bytes() {
        use bytes::Bytes;

        let result = ReadResult::Data(Bytes::new());
        match result {
            ReadResult::Data(b) => {
                assert!(b.is_empty());
                assert_eq!(b.len(), 0);
            }
            _ => panic!("Expected ReadResult::Data"),
        }
    }

    #[test]
    fn test_read_result_would_block_variant() {
        let result = ReadResult::WouldBlock;
        assert!(matches!(result, ReadResult::WouldBlock));
    }

    #[test]
    fn test_read_result_copy_done_variant() {
        let result = ReadResult::CopyDone;
        assert!(matches!(result, ReadResult::CopyDone));
    }

    #[test]
    fn test_read_result_data_bytes_copy_from_slice() {
        use bytes::Bytes;

        // This mirrors what try_read_buffered_data does: Bytes::copy_from_slice
        let raw_data: Vec<u8> = (0..100).collect();
        let bytes = Bytes::copy_from_slice(&raw_data);

        let result = ReadResult::Data(bytes);
        match result {
            ReadResult::Data(b) => {
                assert_eq!(b.len(), 100);
                for (i, &byte) in b.iter().enumerate() {
                    assert_eq!(byte, i as u8);
                }
            }
            _ => panic!("Expected ReadResult::Data"),
        }
    }

    #[test]
    fn test_read_result_data_large_payload() {
        use bytes::Bytes;

        // Test with a 4KB payload (typical WAL message size)
        let raw_data: Vec<u8> = (0..4096).map(|i| (i % 256) as u8).collect();
        let bytes = Bytes::copy_from_slice(&raw_data);

        let result = ReadResult::Data(bytes.clone());
        match result {
            ReadResult::Data(b) => {
                assert_eq!(b.len(), 4096);
                // Sub-slicing should work (zero-copy from Bytes)
                let header = b.slice(0..25);
                assert_eq!(header.len(), 25);
                let payload = b.slice(25..);
                assert_eq!(payload.len(), 4096 - 25);
            }
            _ => panic!("Expected ReadResult::Data"),
        }
    }

    #[test]
    fn test_read_result_debug_format() {
        use bytes::Bytes;

        let result = ReadResult::Data(Bytes::from_static(b"test"));
        let debug_str = format!("{:?}", result);
        assert!(debug_str.contains("Data"));

        let result = ReadResult::WouldBlock;
        let debug_str = format!("{:?}", result);
        assert!(debug_str.contains("WouldBlock"));

        let result = ReadResult::CopyDone;
        let debug_str = format!("{:?}", result);
        assert!(debug_str.contains("CopyDone"));
    }

    #[test]
    fn test_get_copy_data_async_return_type_is_bytes() {
        // Compile-time assertion that get_copy_data_async returns Result<Bytes>
        // We can't call it without a real connection, but we verify the signature.
        fn _assert_return_type<'a>(
            conn: &'a mut PgReplicationConnection,
            token: &'a CancellationToken,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = crate::error::Result<bytes::Bytes>> + 'a>,
        > {
            Box::pin(conn.get_copy_data_async(token))
        }
    }

    /// The libpq wire ABI fixes these status-enum discriminants; the `pq-sys` binding must agree with them. Guards against a future bindgen/libpq drift.
    #[test]
    fn status_enum_abi_values_match_libpq() {
        assert_eq!(ConnStatusType::CONNECTION_OK as i32, 0);
        assert_eq!(ExecStatusType::PGRES_COMMAND_OK as i32, 1);
        assert_eq!(ExecStatusType::PGRES_TUPLES_OK as i32, 2);
        assert_eq!(ExecStatusType::PGRES_COPY_OUT as i32, 3);
        assert_eq!(ExecStatusType::PGRES_COPY_BOTH as i32, 8);
    }

    // ========================================
    // DrainResult tests
    // ========================================

    #[test]
    fn test_drain_result_variants() {
        assert_eq!(DrainResult::Progressed, DrainResult::Progressed);
        assert_ne!(DrainResult::Progressed, DrainResult::WouldBlock);
    }

    #[test]
    fn test_drain_result_debug_format() {
        assert!(format!("{:?}", DrainResult::Progressed).contains("Progressed"));
        assert!(format!("{:?}", DrainResult::WouldBlock).contains("WouldBlock"));
    }

    // ========================================
    // CopyEnd latch
    // ========================================

    fn response(code: &str) -> Option<ServerError> {
        Some(ServerError {
            severity: "ERROR".to_string(),
            code: code.parse().ok(),
            message: "gone".to_string(),
            ..ServerError::default()
        })
    }

    /// A server-side end is reported as a *transient* error so the stream
    /// reconnects (it must never alias onto `Cancelled`, which the stream layer
    /// treats as a clean caller-requested stop); a server-terminated one keeps its
    /// SQLSTATE classification, so an invalidated slot stays permanent.
    #[test]
    fn test_copy_end_to_error() {
        let done = CopyEnd::Done.to_error();
        assert!(
            matches!(done, ReplicationError::TransientConnection(_, None)),
            "server-side stream end must not look like user cancellation: {done:?}"
        );
        assert!(!done.is_cancelled());
        assert!(done.is_transient());

        let invalidated =
            CopyEnd::Failed(response("55000"), "can no longer access slot".to_string()).to_error();
        assert!(matches!(invalidated, ReplicationError::ReplicationSlot(..)));
        assert!(invalidated.is_permanent());
        assert!(invalidated.to_string().contains("55000"), "{invalidated}");
        assert_eq!(invalidated.server_error(), response("55000").as_ref());

        // A walsender killed by `pg_terminate_backend()` reports 57P01 as an
        // ErrorResponse inside the still-open COPY stream. It must classify
        // transient so the stream reconnects: while it was `Protocol`, the
        // "unrecoverable decode error on a live connection" guard in
        // `next_event_with_retry` treated a routine restart as terminal.
        let other = CopyEnd::Failed(response("57P01"), "terminating".to_string()).to_error();
        assert!(
            matches!(other, ReplicationError::TransientConnection(..)),
            "{other:?}"
        );
        assert!(!other.is_permanent());
        assert!(other.is_transient());
    }

    /// `copy_end_status` must always terminate. It cannot loop forever on a
    /// COPY-status result, which is what a *server* CopyDone in `COPY_BOTH`
    /// produces indefinitely: `PQisBusy` stays 0 in `PGASYNC_COPY_IN` and
    /// `getCopyResult` invents a fresh `PGRES_COPY_IN` on every call.
    ///
    /// This only pins the null-connection path (`PQgetResult(NULL)` is NULL, so
    /// the loop breaks). The real COPY_BOTH livelock needs a promoted server and
    /// `START_REPLICATION ... TIMELINE <old>`; measured before the fix at 99% CPU
    /// for 25 s with no termination, after it at 8.9 ms / 129 frames.
    #[test]
    fn copy_end_status_terminates() {
        assert!(matches!(
            copy_end_status(std::ptr::null_mut()),
            ReadResult::CopyDone
        ));
    }

    /// `mark_dead` exists so a failed `start_replication` cannot leave a live,
    /// non-COPY connection looking healthy — that is what made the stream layer
    /// skip recovery and busy-spin.
    #[test]
    fn mark_dead_forces_is_alive_false() {
        let mut conn =
            PgReplicationConnection::null_for_testing_with_frames(vec![Bytes::from_static(
                b"frame",
            )]);
        conn.conn = std::ptr::null_mut();
        // Null already reports dead; the point is that the flag is independent of
        // the queue, unlike the `copy_end` latch.
        conn.mark_dead();
        assert!(!conn.is_alive());
        assert!(conn.dead);
    }

    /// A `PQgetCopyData` transport failure (-2) is thrown straight up, not parked
    /// in the `CopyEnd` latch: libpq has no would-block path to -2, so there is
    /// nothing to defer. What must NOT come back is `WouldBlock` — that is what
    /// sent the caller back to await readability on a socket libpq had already
    /// closed, stalling the stream silently and permanently.
    #[test]
    fn drain_throws_transport_failure_instead_of_reporting_would_block() {
        let mut pending = VecDeque::new();
        let mut read_buf = BytesMut::new();
        let mut copy_end = None;

        // A null connection makes PQgetCopyData answer -2 ("connection pointer is NULL").
        let result = drain_buffered_messages(
            std::ptr::null_mut(),
            &mut pending,
            &mut read_buf,
            &mut copy_end,
        );

        let err = result.expect_err("a -2 transport failure must propagate as Err");
        assert!(
            matches!(err, ReplicationError::TransientConnection(..)),
            "must classify transient so the stream reconnects: {err:?}"
        );
        assert!(err.to_string().contains("PQgetCopyData error"), "{err}");
        assert!(
            copy_end.is_none(),
            "the failure is thrown, not latched into CopyEnd"
        );
    }

    /// The drain loop queues frames as it goes and only then hits the failure, so
    /// a partial batch can already be in `pending` when it returns `Err`. Those
    /// frames were fully received before the transport broke, and
    /// `handle_cancellation` relies on them still being there to deliver instead
    /// of reporting `Cancelled` — so the error path must not clear the queue.
    #[test]
    fn drain_error_preserves_already_queued_messages() {
        let mut pending = VecDeque::new();
        pending.push_back(Bytes::from_static(b"received before the failure"));
        let mut read_buf = BytesMut::new();
        let mut copy_end = None;

        let result = drain_buffered_messages(
            std::ptr::null_mut(),
            &mut pending,
            &mut read_buf,
            &mut copy_end,
        );

        assert!(result.is_err(), "a null conn must fail the drain");
        assert_eq!(
            pending.len(),
            1,
            "a transport failure must not discard already-received frames"
        );
        assert_eq!(&pending[0][..], b"received before the failure");
    }

    /// Regression: a drain pass that queues messages and *then* sees the end of
    /// the stream must deliver the messages first. Reporting the end immediately
    /// used to discard everything still queued.
    #[test]
    fn test_latched_copy_end_surfaces_only_after_the_queue_drains() {
        let mut conn = PgReplicationConnection::null_for_testing();
        conn.push_pending_message_for_testing(Bytes::from_static(b"first"));
        conn.push_pending_message_for_testing(Bytes::from_static(b"second"));
        set_copy_end(&mut conn, CopyEnd::Done);

        // handle_cancellation drains the queue before honouring the latch.
        assert_eq!(conn.handle_cancellation().unwrap().unwrap(), &b"first"[..]);
        assert_eq!(conn.handle_cancellation().unwrap().unwrap(), &b"second"[..]);
    }

    /// A silent server must neither block the runtime nor keep the socket open once the caller gives up,
    /// and the startup packet must have reached it before the connect gave up.
    ///
    /// The caller gives up when the server reports the startup packet, not after a fixed time: a time limit
    /// that is too short for a slow or stalled thread cancels the connect before it has sent anything.
    #[tokio::test(flavor = "current_thread")]
    async fn connect_async_yields_to_a_timeout_and_releases_its_socket() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let conninfo = format!(
            "host=127.0.0.1 port={port} dbname=async user=async sslmode=disable gssencmode=disable connect_timeout=10"
        );
        let (startup_seen, startup_packet) = tokio::sync::oneshot::channel();
        let silent_server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut len = [0u8; 4];
            sock.read_exact(&mut len).await.unwrap();
            let mut startup = vec![0; (u32::from_be_bytes(len) as usize).saturating_sub(4)];
            sock.read_exact(&mut startup).await.unwrap();
            let _ = startup_seen.send(());
            sock.read_to_end(&mut Vec::new()).await.unwrap();
            startup
        });
        // Scheduled, not timed: a timer tick can lose a race that a stalled thread decides.
        let ticks = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&ticks);
        let heartbeat = tokio::spawn(async move {
            loop {
                counter.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        });

        let started = std::time::Instant::now();
        tokio::select! {
            result = PgReplicationConnection::connect_async(&conninfo) => {
                panic!("connect_async must stay pending against a silent server: {:?}", result.err());
            }
            seen = startup_packet => seen.expect("the server task ended before the startup packet"),
        }
        // A blocking connect would hold the thread for the whole `connect_timeout` of 10 s.
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        assert!(
            ticks.load(Ordering::Relaxed) > 0,
            "an unrelated task made no progress"
        );
        heartbeat.abort();

        let startup = tokio::time::timeout(Duration::from_secs(10), silent_server)
            .await
            .expect("dropping the connect future must close its socket")
            .unwrap();
        assert!(
            !startup.is_empty(),
            "the startup packet never reached the server before the connect was dropped"
        );
    }

    fn block_on<F: std::future::Future>(fut: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(fut)
    }

    /// A latched clean `CopyDone` with an empty queue is `Ok(None)` out of
    /// `pump_copy`, not an error. `get_copy_data_async` re-wraps it into an error
    /// because for *replication* the stream ending is a reconnect trigger, but
    /// for `COPY ... TO STDOUT` the same terminal means success. This split is
    /// the whole reason `pump_copy` was factored out.
    ///
    /// The latch short-circuits at the top of the loop, so no I/O is attempted
    /// and a null connection is safe here.
    #[test]
    fn test_latched_copy_done_is_a_clean_terminal_for_copy_out() {
        let mut conn = PgReplicationConnection::null_for_testing();
        set_copy_end(&mut conn, CopyEnd::Done);

        assert!(
            block_on(conn.pump_copy(&CancellationToken::new()))
                .unwrap()
                .is_none(),
            "a clean CopyDone must not surface as an error"
        );
    }

    /// ...but replication still sees it as an error, unchanged from before.
    #[test]
    fn test_latched_copy_done_is_still_an_error_for_replication() {
        let mut conn = PgReplicationConnection::null_for_testing();
        conn.copy = CopyMode::Replication(CopyStream::default());
        set_copy_end(&mut conn, CopyEnd::Done);

        let err = block_on(conn.get_copy_data_async(&CancellationToken::new())).unwrap_err();
        assert!(format!("{err}").contains("CopyDone"), "{err}");
    }

    /// A failed COPY reports the server's SQLSTATE on both paths.
    #[test]
    fn test_latched_copy_failure_still_errors() {
        let mut conn = PgReplicationConnection::null_for_testing();
        set_copy_end(
            &mut conn,
            CopyEnd::Failed(response("57P01"), "gone".to_string()),
        );

        let err = block_on(conn.pump_copy(&CancellationToken::new())).unwrap_err();
        assert!(err.is_transient(), "{err:?}");
    }

    /// Queued frames still come out before the latch is honoured, on the
    /// `pump_copy` path too.
    #[test]
    fn test_pump_copy_drains_queue_before_the_latch() {
        let mut conn = PgReplicationConnection::null_for_testing();
        conn.push_pending_message_for_testing(Bytes::from_static(b"first"));
        set_copy_end(&mut conn, CopyEnd::Done);

        let token = CancellationToken::new();
        assert_eq!(
            &block_on(conn.pump_copy(&token)).unwrap().unwrap()[..],
            b"first"
        );
        assert!(block_on(conn.pump_copy(&token)).unwrap().is_none());
    }

    /// The `copy_out_*` gate is keyed on `CopyMode::Out`, so an idle connection
    /// is rejected just as a replication one is.
    #[test]
    fn test_copy_out_next_without_begin_errors() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let err = block_on(conn.copy_out_next(&CancellationToken::new())).unwrap_err();
        assert!(format!("{err}").contains("no COPY OUT stream"), "{err}");
    }

    /// A replication connection is pinned in CopyBoth, so a `COPY` query on it is
    /// already a protocol violation. The null connection has a null `PGconn`, so
    /// reaching `exec_async` would be a segfault rather than a wrong answer — the
    /// test passing at all is what proves the guard returns first.
    #[test]
    fn test_copy_out_begin_async_rejects_a_replication_connection() {
        let mut conn = PgReplicationConnection::null_for_testing();
        conn.copy = CopyMode::Replication(CopyStream::default());

        let err = block_on(conn.copy_out_begin_async("COPY t TO STDOUT")).unwrap_err();
        assert!(
            format!("{err}").contains("streaming replication"),
            "expected the replication-mode rejection, got: {err}"
        );
        assert!(
            conn.copy.is_replication(),
            "a rejected COPY OUT must leave replication mode intact"
        );
    }

    /// A dead connection still has the previous COPY's relation queued, so the
    /// alive check must reject before the query is issued.
    #[test]
    fn test_copy_out_begin_async_rejects_a_dead_connection() {
        let mut conn = PgReplicationConnection::null_for_testing();
        conn.mark_dead();

        let err = block_on(conn.copy_out_begin_async("COPY t TO STDOUT")).unwrap_err();
        assert!(
            format!("{err}").contains("no longer usable"),
            "expected the dead-connection rejection, got: {err}"
        );
        assert!(
            matches!(conn.copy, CopyMode::Idle),
            "a rejected COPY OUT must leave the mode idle"
        );
    }

    /// A second COPY OUT on the same connection is rejected before the query.
    #[test]
    fn test_copy_out_begin_async_rejects_a_second_stream() {
        let mut conn = PgReplicationConnection::null_for_testing();
        conn.copy = CopyMode::Out(CopyStream::default());

        let err = block_on(conn.copy_out_begin_async("COPY t TO STDOUT")).unwrap_err();
        assert!(
            format!("{err}").contains("already in progress"),
            "expected the in-progress rejection, got: {err}"
        );
        assert!(
            conn.copy.is_out(),
            "a rejected COPY OUT must leave the existing stream intact"
        );
    }

    /// `initialize_async_socket` must be idempotent. Before the socket was dup'd,
    /// `AsyncFd::new` on an already-registered fd returned EEXIST, and
    /// `copy_out_begin_async` reaches it once per table — which is how every multi-table
    /// snapshot on this backend used to fail. It now guards against a redundant
    /// dup + registration instead.
    ///
    /// Scope of this test: it pins that the second call **short-circuits**. A null
    /// connection has no libpq socket, so without the guard it fails earlier, on
    /// `PQsocket`. The original EEXIST reproduction is
    /// `initial_snapshot::multi_table_publication_*` against a live server.
    #[test]
    fn test_initialize_async_socket_is_idempotent() {
        use std::os::fd::AsFd;

        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let sock = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                let mut conn = PgReplicationConnection::null_for_testing();

                // Stand in for a live libpq socket; the null connection has none.
                conn.async_fd = Some(register_dup(sock.as_fd()).expect("first registration"));

                // The second call must be a no-op: without the guard it would fail
                // on `PQsocket` of the null connection.
                conn.initialize_async_socket()
                    .expect("a second call must be a no-op");

                assert!(conn.async_fd.is_some());
            });
    }

    /// The reason `register_dup` exists: libpq closes its own socket on a fatal
    /// error while the `PGconn` lives on. The reactor registration must survive
    /// that, and must not close the owner's fd when it is dropped.
    #[test]
    fn test_register_dup_outlives_owner_fd_and_does_not_close_it() {
        use std::io::Write;
        use std::os::fd::{AsFd, AsRawFd};
        use std::os::unix::net::UnixStream;

        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                // Dropping the registration leaves the owner's fd open.
                let (owner, mut peer) = UnixStream::pair().unwrap();
                let afd = register_dup(owner.as_fd()).unwrap();
                assert_ne!(afd.as_raw_fd(), owner.as_raw_fd(), "must be a distinct dup");
                drop(afd);
                peer.write_all(b"x").unwrap();
                assert!(owner.peer_addr().is_ok(), "owner's fd must still be open");

                // The owner closes its fd (libpq's `pqDropConnection`); the
                // registration must keep delivering readiness.
                let (owner, mut peer) = UnixStream::pair().unwrap();
                let afd = register_dup(owner.as_fd()).unwrap();
                drop(owner);
                peer.write_all(b"x").unwrap();
                let mut guard = afd.readable().await.unwrap();
                guard.clear_ready();
            });
    }

    /// `copy_out_abort` hangs up, because COPY OUT has no protocol-level early
    /// exit. Idempotent when no stream is in flight.
    #[test]
    fn test_copy_out_abort_marks_dead_and_is_idempotent() {
        let mut conn = PgReplicationConnection::null_for_testing();
        conn.copy = CopyMode::Out(CopyStream::default());

        conn.copy_out_abort();
        assert!(!conn.is_alive());
        assert!(!conn.copy.is_out());

        conn.copy_out_abort(); // no-op
    }

    /// The latch is sticky: once the stream is over, every read reports why.
    #[test]
    fn test_copy_end_latch_is_sticky() {
        let end = CopyEnd::Failed(response("55000"), "gone".to_string());
        assert_eq!(end.to_error().to_string(), end.to_error().to_string());
    }

    // ========================================
    // handle_cancellation tests
    // ========================================

    #[test]
    fn test_handle_cancellation_returns_queued_message() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let msg = Bytes::from_static(b"queued message");
        conn.push_pending_message_for_testing(msg.clone());

        let result = conn.handle_cancellation();
        assert!(result.is_ok());
        assert_eq!(result.unwrap().unwrap(), msg);
    }

    #[test]
    fn test_handle_cancellation_returns_first_queued_message() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let msg1 = Bytes::from_static(b"first");
        let msg2 = Bytes::from_static(b"second");
        conn.push_pending_message_for_testing(msg1.clone());
        conn.push_pending_message_for_testing(msg2.clone());

        // Should return the first message (FIFO order)
        let result = conn.handle_cancellation();
        assert!(result.is_ok());
        assert_eq!(result.unwrap().unwrap(), msg1);

        // Second message should still be in the queue
        assert_eq!(
            conn.copy
                .stream_mut()
                .expect("a COPY is in flight")
                .pending
                .len(),
            1
        );
    }

    #[test]
    fn test_handle_cancellation_returns_cancelled_when_empty() {
        let mut conn = PgReplicationConnection::null_for_testing();

        // With a null connection and empty queue, handle_cancellation should:
        // 1. Find no pending messages
        // 2. Call drain_buffered_messages (which returns WouldBlock for null conn)
        // 3. Return Cancelled error
        let result = conn.handle_cancellation();
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("cancelled")
                || err.to_string().contains("Cancelled")
                || err.to_string().contains("Operation cancelled"),
            "Expected cancellation error, got: {err}"
        );
    }

    // ========================================
    // Public method error propagation tests
    // (exercises the `?` on builder calls in production methods)
    // ========================================

    #[test]
    fn test_alter_replication_slot_rejects_null_byte() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let result = conn.alter_replication_slot("slot\0x", Some(true), None);
        let err = result.err().expect("expected error");
        assert!(err.to_string().contains("null bytes"));
    }

    #[test]
    fn test_drop_replication_slot_rejects_null_byte() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let err = conn.drop_replication_slot("slot\0x", false).unwrap_err();
        assert!(err.to_string().contains("null bytes"));
    }

    #[test]
    fn test_read_replication_slot_rejects_null_byte() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let err = conn.read_replication_slot("slot\0x").unwrap_err();
        assert!(err.to_string().contains("null bytes"));
    }

    #[test]
    fn test_start_physical_replication_rejects_null_byte() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let err = conn
            .start_physical_replication(Some("slot\0x"), 0, None)
            .unwrap_err();
        assert!(err.to_string().contains("null bytes"));
    }

    #[test]
    fn test_base_backup_rejects_null_byte_in_label() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let opts = BaseBackupOptions {
            label: Some("label\0x".to_string()),
            ..Default::default()
        };
        let result = conn.base_backup(&opts);
        let err = result.err().expect("expected error");
        assert!(err.to_string().contains("null bytes"));
    }

    #[test]
    fn test_start_replication_rejects_null_byte() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let err = conn
            .start_replication("slot\0x", 0, &[("proto_version", "1")])
            .unwrap_err();
        assert!(err.to_string().contains("null bytes"));
    }

    #[test]
    fn test_create_replication_slot_rejects_null_byte() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let opts = ReplicationSlotOptions::default();
        let result = conn.create_replication_slot_with_options(
            "slot\0x",
            SlotType::Logical,
            Some("pgoutput"),
            &opts,
        );
        let err = result.err().expect("expected error");
        assert!(err.to_string().contains("null bytes"));
    }

    // === `in_flight` cancellation guard ===

    /// A dropped `exec_async` leaves `in_flight` set; the connection must then
    /// report dead and refuse further commands, because libpq still queues the
    /// cancelled query's reply for the next one.
    #[test]
    fn in_flight_latch_marks_dead_and_rejects_commands() {
        let mut conn = PgReplicationConnection::null_for_testing();
        conn.in_flight = true;

        assert!(
            !conn.is_alive(),
            "a cancelled in-flight command must read as dead"
        );
        let err = conn.exec("IDENTIFY_SYSTEM").err().expect("expected error");
        assert!(format!("{err}").contains("in flight"), "{err}");
        let err = block_on(conn.exec_async("IDENTIFY_SYSTEM"))
            .err()
            .expect("expected error");
        assert!(format!("{err}").contains("in flight"), "{err}");
    }

    /// `PQconnectPoll` never enforces `connect_timeout`, so `connect_async` must
    /// enforce the conninfo's deadline itself, the way `PQconnectdb` does. A
    /// silent socket keeps the poll loop pending until the deadline fires.
    #[tokio::test(flavor = "current_thread")]
    async fn test_connect_async_enforces_connect_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        // Accept and stay silent for long enough that only the deadline can end
        // the connection.
        let silent = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
            drop(sock);
        });

        let conninfo = format!(
            "host=127.0.0.1 port={port} dbname=async user=async sslmode=disable connect_timeout=1"
        );
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            PgReplicationConnection::connect_async(&conninfo),
        )
        .await
        .expect("the connect_timeout deadline must fire before the guard timeout");
        let err = match result {
            Ok(_) => panic!("connect_async must fail on a silent socket"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("timeout expired"),
            "expected a connect-timeout error, got: {err}"
        );
        silent.abort();
    }

    /// A host that accepts and stays silent costs one `connect_timeout`, then the next host is tried, as `PQconnectdb` does.
    #[tokio::test(flavor = "current_thread")]
    async fn connect_async_moves_past_a_silent_host_after_its_timeout() {
        async fn silent_host() -> (u16, tokio::sync::oneshot::Receiver<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let (accepted, rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let (sock, _) = listener.accept().await.unwrap();
                let _ = accepted.send(());
                tokio::time::sleep(Duration::from_secs(30)).await;
                drop(sock);
            });
            (port, rx)
        }
        let (first, _) = silent_host().await;
        let (second, mut second_reached) = silent_host().await;
        let conninfo = format!(
            "host=127.0.0.1,127.0.0.1 port={first},{second} dbname=async user=async sslmode=disable gssencmode=disable connect_timeout=1"
        );
        let err = match tokio::time::timeout(
            Duration::from_secs(20),
            PgReplicationConnection::connect_async(&conninfo),
        )
        .await
        .expect("each host's own deadline must end the connect")
        {
            Ok(_) => panic!("both hosts are silent"),
            Err(e) => e.to_string(),
        };
        assert!(
            second_reached.try_recv().is_ok(),
            "the second host was never tried: {err}"
        );
        for port in [first, second] {
            assert!(
                err.contains(&format!("port {port} failed: timeout expired")),
                "{err}"
            );
        }
    }

    /// An address that fails at once, here a missing socket directory, does not stop the next host from being tried.
    #[tokio::test(flavor = "current_thread")]
    async fn connect_async_moves_past_a_host_that_fails_at_once() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let conninfo = format!(
            "host=/nonexistent-pg-walstream-dir,127.0.0.1 port=5432,{port} dbname=async user=async sslmode=disable gssencmode=disable connect_timeout=1"
        );
        let connect = tokio::spawn(async move {
            PgReplicationConnection::connect_async(&conninfo)
                .await
                .map(drop)
        });
        tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("the second host was never tried")
            .unwrap();
        connect.abort();
    }

    /// An option every host shares is reported once, as `connect` reports it.
    #[tokio::test(flavor = "current_thread")]
    async fn connect_async_reports_a_shared_option_error_once() {
        let conninfo =
            "host=127.0.0.1,127.0.0.1 port=1,2 dbname=async user=async sslmode=bogus connect_timeout=1";
        let sync = PgReplicationConnection::connect(conninfo)
            .err()
            .expect("bad sslmode");
        let async_ = PgReplicationConnection::connect_async(conninfo)
            .await
            .err()
            .expect("bad sslmode");
        assert_eq!(async_.to_string(), sync.to_string());
    }

    /// A connection string libpq cannot parse classifies as the sync `connect` classifies it.
    #[tokio::test(flavor = "current_thread")]
    async fn connect_async_classifies_an_unparsable_conninfo_like_connect() {
        let conninfo = "host a=b port=1 dbname=x user=x";
        let sync = PgReplicationConnection::connect(conninfo)
            .err()
            .expect("unparsable");
        let async_ = PgReplicationConnection::connect_async(conninfo)
            .await
            .err()
            .expect("unparsable");
        assert_eq!(async_.to_string(), sync.to_string());
    }

    /// A `connect_timeout` outside libpq's `int` range is rejected with libpq's message before anything connects.
    #[tokio::test(flavor = "current_thread")]
    async fn connect_async_rejects_an_out_of_range_connect_timeout() {
        for value in ["9223372036854775807", "2147483648"] {
            let conninfo = format!(
                "host=127.0.0.1 port=1 dbname=async user=async sslmode=disable connect_timeout={value}"
            );
            let err = match PgReplicationConnection::connect_async(&conninfo).await {
                Ok(_) => panic!("{value} is not a libpq int"),
                Err(e) => e.to_string(),
            };
            assert!(
                err.contains(&format!(
                    "invalid integer value \"{value}\" for connection option \"connect_timeout\""
                )),
                "{err}"
            );
        }
    }

    // === Stand-in server ===

    /// What a stand-in server answers to a startup packet.
    #[derive(Clone, Copy)]
    enum Greeting {
        /// Accept the login; the session reports `in_hot_standby` as `standby`.
        Accept { standby: bool },
        /// Refuse it with an ErrorResponse of `(sqlstate, message)`.
        Reject(&'static str, &'static str),
    }

    /// How a stand-in answers one simple Query after login, given the query text and the client's socket.
    type Script =
        std::sync::Arc<dyn Fn(&str, &mut std::net::TcpStream) -> std::io::Result<()> + Send + Sync>;

    /// A PostgreSQL stand-in on plain threads, so it outlives any runtime a test builds. It counts startup packets and CancelRequests, answers each startup with its greeting and, once a login is accepted, answers every query through its script. Dropping it stops the listener and waits for the sessions, which end when their clients hang up.
    struct StandIn {
        port: u16,
        startups: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        /// Final once the stand-in is dropped, which joins every session.
        cancels: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        stopping: std::sync::Arc<std::sync::atomic::AtomicBool>,
        listener: Option<std::thread::JoinHandle<()>>,
    }

    impl StandIn {
        /// A stand-in that answers every query with one row.
        fn new(greeting: Greeting) -> Self {
            Self::scripted(greeting, Self::one_row)
        }

        fn scripted(
            greeting: Greeting,
            script: impl Fn(&str, &mut std::net::TcpStream) -> std::io::Result<()>
                + Send
                + Sync
                + 'static,
        ) -> Self {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
            use std::sync::Arc;

            let script: Script = Arc::new(script);

            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let startups = Arc::new(AtomicUsize::new(0));
            let cancels = Arc::new(AtomicUsize::new(0));
            let stopping = Arc::new(AtomicBool::new(false));
            let (counter, cancelled, stop) = (
                Arc::clone(&startups),
                Arc::clone(&cancels),
                Arc::clone(&stopping),
            );
            let listener = std::thread::spawn(move || {
                let mut sessions = Vec::new();
                for stream in listener.incoming() {
                    let (stream, counter, cancelled, script) = (
                        stream.unwrap(),
                        Arc::clone(&counter),
                        Arc::clone(&cancelled),
                        Arc::clone(&script),
                    );
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    sessions.push(std::thread::spawn(move || {
                        let _ = Self::serve(stream, greeting, &script, &counter, &cancelled);
                    }));
                }
                // A session ends when its client hangs up, so the test must drop its connections first.
                for session in sessions {
                    let _ = session.join();
                }
            });
            Self {
                port,
                startups,
                cancels,
                stopping,
                listener: Some(listener),
            }
        }

        fn startups(&self) -> usize {
            self.startups.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// One backend message: its type byte, a length that counts itself, and the body.
        fn message(kind: u8, body: &[u8]) -> Vec<u8> {
            let mut out = vec![kind];
            out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
            out.extend_from_slice(body);
            out
        }

        /// One text column "x" holding "1".
        fn one_row(_query: &str, sock: &mut std::net::TcpStream) -> std::io::Result<()> {
            use std::io::Write;

            let mut row_description = 1u16.to_be_bytes().to_vec();
            row_description.extend_from_slice(b"x\0");
            row_description.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 25, 255, 255]);
            row_description.extend_from_slice(&[255, 255, 255, 255, 0, 0]);
            let mut reply = Self::message(b'T', &row_description);
            reply.extend(Self::message(b'D', &[0, 1, 0, 0, 0, 1, b'1']));
            reply.extend(Self::message(b'C', b"SELECT 1\0"));
            reply.extend(Self::message(b'Z', b"I"));
            sock.write_all(&reply)
        }

        fn serve(
            mut sock: std::net::TcpStream,
            greeting: Greeting,
            script: &Script,
            startups: &std::sync::atomic::AtomicUsize,
            cancels: &std::sync::atomic::AtomicUsize,
        ) -> std::io::Result<()> {
            use std::io::{Read, Write};

            let read_frame = |sock: &mut std::net::TcpStream| -> std::io::Result<Vec<u8>> {
                let mut len = [0u8; 4];
                sock.read_exact(&mut len)?;
                let mut body = vec![0; (u32::from_be_bytes(len) as usize).saturating_sub(4)];
                sock.read_exact(&mut body)?;
                Ok(body)
            };
            // A server reads a CancelRequest and hangs up, since nothing else travels on its connection.
            if read_frame(&mut sock)?.starts_with(&80877102u32.to_be_bytes()) {
                cancels.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Ok(());
            }
            startups.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let standby = match greeting {
                Greeting::Reject(sqlstate, text) => {
                    let fields = format!("SFATAL\0VFATAL\0C{sqlstate}\0M{text}\0\0");
                    return sock.write_all(&Self::message(b'E', fields.as_bytes()));
                }
                Greeting::Accept { standby } => standby,
            };
            let mut hello = Self::message(b'R', &0u32.to_be_bytes());
            for (name, value) in [
                ("client_encoding", "UTF8"),
                ("server_version", "17.0"),
                ("default_transaction_read_only", "off"),
                ("in_hot_standby", if standby { "on" } else { "off" }),
            ] {
                hello.extend(Self::message(b'S', format!("{name}\0{value}\0").as_bytes()));
            }
            hello.extend(Self::message(b'K', &[0; 8]));
            hello.extend(Self::message(b'Z', b"I"));
            sock.write_all(&hello)?;
            loop {
                let mut kind = [0u8; 1];
                sock.read_exact(&mut kind)?;
                let body = read_frame(&mut sock)?;
                // libpq only sends simple Queries and, on close, Terminate in these tests.
                if kind[0] == b'X' {
                    return Ok(());
                }
                let query = CStr::from_bytes_until_nul(&body)
                    .map_or(std::borrow::Cow::Borrowed(""), CStr::to_string_lossy);
                script(&query, &mut sock)?;
            }
        }
    }

    impl Drop for StandIn {
        fn drop(&mut self) {
            self.stopping
                .store(true, std::sync::atomic::Ordering::SeqCst);
            // A connection wakes the listener out of `accept` to see the flag.
            let _ = std::net::TcpStream::connect(("127.0.0.1", self.port));
            if let Some(listener) = self.listener.take() {
                let _ = listener.join();
            }
        }
    }

    /// A conninfo that lists `servers` in order, each address once.
    fn stand_in_conninfo(servers: &[&StandIn], extra: &str) -> String {
        let hosts = vec!["127.0.0.1"; servers.len()].join(",");
        let ports: Vec<String> = servers.iter().map(|s| s.port.to_string()).collect();
        format!(
            "host={hosts} port={} dbname=async user=async sslmode=disable gssencmode=disable connect_timeout=5 {extra}",
            ports.join(",")
        )
    }

    /// The cancel routes this libpq offers: libpq 17.6's when it is loaded, and always the one older libpq has.
    fn cancel_routes() -> Vec<Option<EncryptedCancelApi>> {
        EncryptedCancelApi::load()
            .into_iter()
            .map(Some)
            .chain([None])
            .collect()
    }

    /// A cancel reaches the server the connection was made to, on every route.
    #[test]
    fn a_cancel_reaches_the_server_on_every_route() {
        for api in cancel_routes() {
            let server = StandIn::new(Greeting::Accept { standby: false });
            let cancels = std::sync::Arc::clone(&server.cancels);
            let conn = block_on(PgReplicationConnection::connect_async(&stand_in_conninfo(
                &[&server],
                "",
            )))
            .unwrap();
            let cancel = conn.cancel_handle_with(api).expect("a cancel handle");
            cancel.cancel().unwrap();
            drop(conn);
            drop(server);
            let encrypted_route = api.is_some();
            assert_eq!(
                cancels.load(std::sync::atomic::Ordering::Relaxed),
                1,
                "{encrypted_route}"
            );
        }
    }

    /// The object holding the libpq this crate calls, when it is a shared object of its own rather than part of this test program.
    fn shared_libpq() -> Option<libc::Dl_info> {
        let libpq = loaded_object(libpq_anchor())?;
        let program = loaded_object(shared_libpq as *const c_void)?;
        (libpq.dli_fbase != program.dli_fbase).then_some(libpq)
    }

    /// What the `PQsslAttributeNames` at `address` returns for a null connection, an array private to its libpq, kept only as an address.
    fn anchor_returned_by(address: *mut c_void) -> *const c_void {
        // SAFETY: every caller passes the address of a loaded libpq's `PQsslAttributeNames`, whose signature pq-sys declares as this one.
        let attribute_names = unsafe {
            std::mem::transmute::<
                *mut c_void,
                unsafe extern "C" fn(*mut PGconn) -> *const *const c_char,
            >(address)
        };
        // SAFETY: `PQsslAttributeNames` accepts a null connection and returns a pointer to a static array libpq owns, which is compared and never read.
        unsafe { attribute_names(ptr::null_mut()) }.cast()
    }

    /// A libpq of 17.6 or later loaded as its own shared object offers the encrypted cancel.
    #[test]
    fn a_shared_libpq_from_17_6_offers_the_encrypted_cancel() {
        // SAFETY: `PQlibVersion` takes no argument and only returns a constant.
        let recent = unsafe { PQlibVersion() } >= SAFE_ENCRYPTED_CANCEL_LIBPQ;
        assert!(shared_libpq().is_none() || EncryptedCancelApi::load().is_some() == recent);
    }

    /// A function found in the linked libpq belongs to the copy this crate calls, is found whenever that libpq is a shared object, and a name resolved in another object is refused.
    #[test]
    fn the_linked_libpq_yields_only_its_own_symbols() {
        let libpq = LinkedLibpq::open();
        // Only a program without a dynamic loader, as a fully static one, finds no libpq object.
        assert_eq!(libpq.is_some(), loaded_object(libpq_anchor()).is_some());
        let anchor = libpq
            .as_ref()
            .and_then(|libpq| libpq.symbol(c"PQsslAttributeNames"))
            .map(anchor_returned_by);
        assert!(anchor.is_some() || shared_libpq().is_none());
        assert!(anchor.is_none_or(|anchor| anchor == libpq_anchor()));
        assert!(libpq.is_none_or(|libpq| libpq.symbol(c"malloc").is_none()));
    }

    /// The program's own object, which `dlopen` cannot find under the name `dladdr` gives, yields a libpq function only when it holds that libpq itself.
    #[test]
    fn the_program_yields_only_a_libpq_it_holds() {
        let program =
            LinkedLibpq::containing(the_program_yields_only_a_libpq_it_holds as *const c_void);
        let found = program
            .and_then(|program| program.symbol(c"PQsslAttributeNames"))
            .map(anchor_returned_by);
        assert!(found.is_none_or(|anchor| anchor == libpq_anchor() && shared_libpq().is_none()));
    }

    /// A second copy of libpq loaded privately, as a plugin's own libpq would be, yields its own functions, where a global lookup finds the first copy.
    #[test]
    fn a_privately_loaded_libpq_copy_yields_its_own_symbols() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::DirBuilderExt;
        let Some(linked) = shared_libpq() else { return };
        // SAFETY: `dli_fname` is the NUL-terminated name of the loaded linked libpq, which this crate keeps loaded for the whole test.
        let source =
            std::ffi::OsStr::from_bytes(unsafe { CStr::from_ptr(linked.dli_fname) }.to_bytes());
        // Creating the directory fails if anything already exists at its path, so nothing another user placed there is written through.
        let directory =
            std::env::temp_dir().join(format!("pg-walstream-libpq-copy-{}", std::process::id()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .unwrap();
        let copy = directory.join("libpq.so");
        let path = CString::new(copy.as_os_str().as_bytes()).unwrap();
        let loaded = std::fs::copy(source, &copy).map(|_| {
            // SAFETY: `path` is NUL-terminated and outlives the call. `RTLD_LOCAL` keeps the copy's symbols out of the global scope every other test resolves through.
            unsafe { libc::dlopen(path.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) }
        });
        std::fs::remove_dir_all(&directory).unwrap();
        let handle = ptr::NonNull::new(loaded.unwrap()).expect("the copy loads");
        // SAFETY: `handle` is open until the `dlclose` below, and the name is NUL-terminated.
        let copy_attribute_names =
            unsafe { libc::dlsym(handle.as_ptr(), c"PQsslAttributeNames".as_ptr()) };
        let copy_anchor = anchor_returned_by(copy_attribute_names);
        let copy_base = loaded_object(copy_anchor).unwrap().dli_fbase;
        assert_ne!(copy_base, linked.dli_fbase);
        // SAFETY: the name is NUL-terminated, and `RTLD_DEFAULT` searches the global scope.
        let global = unsafe { libc::dlsym(libc::RTLD_DEFAULT, c"PQsslAttributeNames".as_ptr()) };
        assert_ne!(loaded_object(global).unwrap().dli_fbase, copy_base);
        let found = LinkedLibpq::containing(copy_anchor)
            .and_then(|copy| copy.symbol(c"PQsslAttributeNames"))
            .map(anchor_returned_by);
        assert_eq!(found, Some(copy_anchor));
        let api = LinkedLibpq::containing(copy_anchor)
            .and_then(|copy| EncryptedCancelApi::found_in(&copy));
        // SAFETY: `handle` is open until the `dlclose` below, and the name is NUL-terminated.
        let copy_cancels =
            !unsafe { libc::dlsym(handle.as_ptr(), c"PQcancelCreate".as_ptr()) }.is_null();
        assert_eq!(api.is_some(), copy_cancels);
        assert!(api.is_none_or(|api| {
            [
                api.create as *const c_void,
                api.blocking as *const c_void,
                api.error_message as *const c_void,
                api.finish as *const c_void,
            ]
            .into_iter()
            .all(|function| loaded_object(function).unwrap().dli_fbase == copy_base)
        }));
        // SAFETY: `handle` came from `dlopen` above, and nothing found in the copy is used after this.
        unsafe { libc::dlclose(handle.as_ptr()) };
    }

    /// A cancel of a connection given only a `hostaddr` reaches its server through the route this libpq selects.
    #[test]
    fn a_cancel_of_a_hostaddr_only_connection_reaches_the_server() {
        let server = StandIn::new(Greeting::Accept { standby: false });
        let cancels = std::sync::Arc::clone(&server.cancels);
        let conn = block_on(PgReplicationConnection::connect_async(&format!(
            "hostaddr=127.0.0.1 port={} dbname=async user=async sslmode=disable gssencmode=disable connect_timeout=5",
            server.port
        )))
        .unwrap();
        conn.cancel_handle()
            .expect("a cancel handle")
            .cancel()
            .unwrap();
        drop(conn);
        drop(server);
        assert_eq!(cancels.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    /// A cancel sent after the server went away fails, and the error carries the reason the route's libpq API gave.
    #[test]
    fn a_cancel_to_a_server_that_went_away_reports_libpqs_reason() {
        for api in cancel_routes() {
            let server = StandIn::new(Greeting::Accept { standby: false });
            let conn = block_on(PgReplicationConnection::connect_async(&stand_in_conninfo(
                &[&server],
                "",
            )))
            .unwrap();
            let cancel = conn.cancel_handle_with(api).expect("a cancel handle");
            drop(conn);
            drop(server);

            let reason = if api.is_some() {
                "Cancel request failed: connection to server at \"127.0.0.1\""
            } else {
                "Cancel request failed: PQcancel() -- connect() failed"
            };
            let err = cancel.cancel().unwrap_err().to_string();
            assert!(err.contains(reason), "{err}");
        }
    }

    /// A server that cannot accept connections yet is passed over for the next host, in whatever language it words the error, and `connect_async` words the failure as `PQconnectdb` does.
    #[test]
    fn connect_async_walks_past_every_server_that_cannot_accept_connections() {
        let servers =
            |greeting| -> Vec<StandIn> { (0..3).map(|_| StandIn::new(greeting)).collect() };
        // The text of an error with each server's port replaced by its position in the list.
        let text = |err: &ReplicationError, servers: &[StandIn]| {
            servers
                .iter()
                .enumerate()
                .fold(err.to_string(), |text, (i, s)| {
                    text.replace(&s.port.to_string(), &format!("<{i}>"))
                })
        };
        for message in [
            "the database system is starting up",
            "das Datenbanksystem nimmt keine Verbindungen an",
        ] {
            let greeting = Greeting::Reject("57P03", message);
            let (for_sync, for_async) = (servers(greeting), servers(greeting));
            let list =
                |servers: &[StandIn]| stand_in_conninfo(&servers.iter().collect::<Vec<_>>(), "");
            let sync = PgReplicationConnection::connect(&list(&for_sync))
                .err()
                .expect("every server refuses");
            let async_ = block_on(PgReplicationConnection::connect_async(&list(&for_async)))
                .err()
                .expect("every server refuses");
            let count = |servers: &[StandIn]| servers.iter().map(StandIn::startups).sum::<usize>();
            assert_eq!(count(&for_sync), 3, "{message}: connect");
            assert_eq!(count(&for_async), 3, "{message}: connect_async");
            assert_eq!(
                text(&async_, &for_async),
                text(&sync, &for_sync),
                "{message}"
            );
        }
    }

    /// A bad password is still an `Authentication` error, which the retry loop treats differently from a transient one.
    #[test]
    fn connect_async_reports_a_bad_password_as_an_authentication_error() {
        let server = StandIn::new(Greeting::Reject(
            "28P01",
            "password authentication failed for user \"async\"",
        ));
        let err = block_on(PgReplicationConnection::connect_async(&stand_in_conninfo(
            &[&server, &server],
            "",
        )))
        .err()
        .expect("the server refuses every login");
        assert!(matches!(err, ReplicationError::Authentication(..)), "{err}");
    }

    /// A server that cannot accept connections yet, such as a standby still starting up, is passed over for the next host.
    #[test]
    fn connect_async_walks_past_a_server_that_is_not_accepting_connections() {
        let starting = StandIn::new(Greeting::Reject(
            "57P03",
            "the database system is starting up",
        ));
        let ready = StandIn::new(Greeting::Accept { standby: false });
        block_on(PgReplicationConnection::connect_async(&stand_in_conninfo(
            &[&starting, &ready],
            "",
        )))
        .map(drop)
        .expect("the second host accepts");
        assert_eq!((starting.startups(), ready.startups()), (1, 1));
    }

    /// A session that does not match `target_session_attrs` is judged after startup, and the walk goes on to the next host.
    #[test]
    fn connect_async_walks_past_a_session_of_the_wrong_kind() {
        let standby = StandIn::new(Greeting::Accept { standby: true });
        let primary = StandIn::new(Greeting::Accept { standby: false });
        block_on(PgReplicationConnection::connect_async(&stand_in_conninfo(
            &[&standby, &primary],
            "target_session_attrs=read-write",
        )))
        .map(drop)
        .expect("the primary matches");
        assert_eq!((standby.startups(), primary.startups()), (1, 1));
    }

    /// A connection built under one runtime must run its commands under another, whether the first was dropped (its reactor is gone) or only kept without being driven (its reactor never fires).
    #[test]
    fn a_connection_runs_commands_under_a_runtime_other_than_the_one_that_built_it() {
        let server = StandIn::new(Greeting::Accept { standby: false });
        let conninfo = stand_in_conninfo(&[&server], "");
        for drop_first in [true, false] {
            let first = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut conn = first
                .block_on(PgReplicationConnection::connect_async(&conninfo))
                .unwrap();
            first.block_on(conn.exec_async("IDENTIFY_SYSTEM")).unwrap();
            let kept = if drop_first {
                drop(first);
                None
            } else {
                Some(first)
            };
            let reply = block_on(async {
                tokio::time::timeout(Duration::from_secs(5), conn.exec_async("IDENTIFY_SYSTEM"))
                    .await
                    .unwrap_or_else(|_| panic!("hung (first runtime dropped: {drop_first})"))
            });
            assert!(reply.is_ok(), "dropped {drop_first}: {:?}", reply.err());
            drop(kept);
        }
    }

    /// A server that refuses `UPLOAD_MANIFEST` before CopyIn leaves its captured response on the error.
    #[test]
    fn upload_manifest_refused_before_copy_in_keeps_the_server_response() {
        use std::io::Write;
        let server = StandIn::scripted(Greeting::Accept { standby: false }, |query, sock| {
            assert_eq!(query, "UPLOAD_MANIFEST");
            let mut reply = StandIn::message(
                b'E',
                b"SERROR\0VERROR\0C42601\0Msyntax error at or near \"UPLOAD_MANIFEST\"\0\
                  Rscanner_yyerror\0\0",
            );
            reply.extend(StandIn::message(b'Z', b"I"));
            sock.write_all(&reply)
        });
        let mut conn = block_on(PgReplicationConnection::connect_async(&stand_in_conninfo(
            &[&server],
            "",
        )))
        .unwrap();

        let err = conn.upload_manifest(b"{}").unwrap_err();
        drop(conn);
        assert!(
            matches!(err, ReplicationError::PermanentConnection(..)),
            "{err:?}"
        );
        assert_eq!(err.sqlstate(), Some(sqlstate::pg::SYNTAX_ERROR));
        let response = err.server_error().expect("the server's response");
        assert_eq!(response.severity, "ERROR");
        assert_eq!(response.routine.as_deref(), Some("scanner_yyerror"));
        assert!(
            err.to_string()
                .contains("UPLOAD_MANIFEST did not enter CopyIn mode"),
            "{err}"
        );
    }

    /// An ErrorResponse with a SQLSTATE but neither `S` nor `V`, as a hand-rolled proxy or mock may send, still classifies by its SQLSTATE.
    #[test]
    fn an_error_response_without_severity_classifies_by_its_sqlstate() {
        use std::io::Write;
        let server = StandIn::scripted(Greeting::Accept { standby: false }, |query, sock| {
            let mut reply = StandIn::message(b'E', format!("C{query}\0Mrefused\0\0").as_bytes());
            reply.extend(StandIn::message(b'Z', b"I"));
            sock.write_all(&reply)
        });
        let mut conn = block_on(PgReplicationConnection::connect_async(&stand_in_conninfo(
            &[&server],
            "",
        )))
        .unwrap();

        for (code, permanent) in [
            ("28P01", true),
            ("3D000", true),
            ("42501", true),
            ("55000", true),
            ("57P01", false),
            ("08006", false),
        ] {
            let Err(err) = block_on(conn.exec_async(code)) else {
                panic!("{code} must fail");
            };
            assert_eq!(err.sqlstate(), Some(code.parse().unwrap()), "{err:?}");
            assert_eq!(err.is_permanent(), permanent, "{err:?}");
            assert_eq!(err.is_transient(), !permanent, "{err:?}");
            assert!(err.to_string().contains(&format!("[{code}]")), "{err}");
            let response = err.server_error().expect("the server's response");
            assert_eq!(response.severity, "");
            assert_eq!(response.message, "refused");
        }
    }

    /// A COPY whose ErrorResponse arrives only after its CopyDone fails from the epilogue drain, and the response reaches the caller.
    #[test]
    fn copy_out_error_after_copy_done_keeps_the_server_response() {
        use std::io::Write;
        let (copy_done_seen, copy_done_rx) = std::sync::mpsc::channel::<()>();
        let copy_done_rx = std::sync::Mutex::new(copy_done_rx);
        let server = StandIn::scripted(Greeting::Accept { standby: false }, move |query, sock| {
            assert!(query.starts_with("COPY"), "{query}");
            // CopyOutResponse for one text column, a row, then CopyDone.
            let mut copy = StandIn::message(b'H', &[0, 0, 1, 0, 0]);
            copy.extend(StandIn::message(b'd', b"1\n"));
            copy.extend(StandIn::message(b'c', b""));
            sock.write_all(&copy)?;
            // Sent with the CopyDone, the failure would be read by `copy_end_status` instead.
            copy_done_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .map_err(std::io::Error::other)?;
            let mut failure = StandIn::message(
                b'E',
                b"SERROR\0VERROR\0CXX001\0Minvalid page in block 0 of relation base/5/16384\0\
                  RReadBuffer_common\0\0",
            );
            failure.extend(StandIn::message(b'Z', b"I"));
            sock.write_all(&failure)
        });
        let conninfo = stand_in_conninfo(&[&server], "");
        let token = CancellationToken::new();

        let err = block_on(async {
            let mut conn = PgReplicationConnection::connect_async(&conninfo)
                .await
                .unwrap();
            conn.copy_out_begin_async("COPY t TO STDOUT").await.unwrap();
            let row = conn.copy_out_next(&token).await.unwrap();
            assert_eq!(row.as_deref(), Some(&b"1\n"[..]));
            // `pump_copy` waits for a separately delivered CopyDone without draining the epilogue.
            let end = tokio::time::timeout(Duration::from_secs(10), conn.pump_copy(&token))
                .await
                .expect("CopyDone never arrived")
                .unwrap();
            assert!(end.is_none(), "{end:?}");
            assert_eq!(conn.copy_end(), Some(&CopyEnd::Done));
            copy_done_seen.send(()).unwrap();
            conn.copy_out_next(&token).await.unwrap_err()
        });
        assert!(matches!(err, ReplicationError::Protocol(..)), "{err:?}");
        assert_eq!(err.sqlstate(), Some(sqlstate::pg::DATA_CORRUPTED));
        assert_eq!(
            err.server_error()
                .and_then(|response| response.routine.as_deref()),
            Some("ReadBuffer_common")
        );
        assert!(
            err.to_string().contains("COPY OUT failed after CopyDone"),
            "{err}"
        );
    }

    /// `connect_timeout` follows libpq's `strtol` rules, and only libpq 16 and older raise 1 s to 2 s.
    #[test]
    fn connect_timeout_follows_libpq_integer_rules() {
        let secs = |value: &str, libpq: i32| connect_timeout(Some(value), libpq);
        assert_eq!(secs(" 10 ", 170_000), Ok(Some(Duration::from_secs(10))));
        assert_eq!(secs("+7", 170_000), Ok(Some(Duration::from_secs(7))));
        assert_eq!(
            secs("2147483647", 170_000),
            Ok(Some(Duration::from_secs(2_147_483_647)))
        );
        assert_eq!(secs("0", 170_000), Ok(None));
        assert_eq!(secs("-2147483648", 170_000), Ok(None));
        assert_eq!(secs("1", 160_015), Ok(Some(Duration::from_secs(2))));
        assert_eq!(secs("1", 170_000), Ok(Some(Duration::from_secs(1))));
        assert_eq!(connect_timeout(None, 170_000), Ok(None));
        for bad in ["", " ", "10x", "1 0", "1.5", "2147483648", "-2147483649"] {
            assert_eq!(
                secs(bad, 170_000),
                Err(format!(
                    "invalid integer value \"{bad}\" for connection option \"connect_timeout\""
                ))
            );
        }
    }

    fn target(host: Option<&str>, hostaddr: Option<&str>, port: Option<&str>) -> ConnectTarget {
        ConnectTarget {
            host: host.map(str::to_owned),
            hostaddr: hostaddr.map(str::to_owned),
            port: port.map(str::to_owned),
        }
    }

    /// Host, hostaddr and port lists pair up the way libpq pairs them, with libpq's messages when they do not.
    #[test]
    fn connect_slots_pair_lists_as_libpq_does() {
        assert_eq!(
            connect_slots(None, None, None),
            Ok(vec![target(None, None, None)])
        );
        assert_eq!(
            connect_slots(Some("a,b"), None, Some("1")),
            Ok(vec![
                target(Some("a"), None, Some("1")),
                target(Some("b"), None, Some("1"))
            ])
        );
        assert_eq!(
            connect_slots(Some("a,"), None, Some("1,2")),
            Ok(vec![
                target(Some("a"), None, Some("1")),
                target(Some(""), None, Some("2"))
            ])
        );
        assert_eq!(
            connect_slots(Some("a,b"), Some("10.0.0.1,10.0.0.2"), None),
            Ok(vec![
                target(Some("a"), Some("10.0.0.1"), None),
                target(Some("b"), Some("10.0.0.2"), None)
            ])
        );
        assert_eq!(
            connect_slots(None, Some("10.0.0.1,10.0.0.2"), Some("5")),
            Ok(vec![
                target(None, Some("10.0.0.1"), Some("5")),
                target(None, Some("10.0.0.2"), Some("5"))
            ])
        );
        assert_eq!(
            connect_slots(Some("a,b,c"), Some("10.0.0.1,10.0.0.2"), None),
            Err("could not match 3 host names to 2 hostaddr values".to_string())
        );
        assert_eq!(
            connect_slots(Some("a,b"), None, Some("1,2,3")),
            Err("could not match 3 port numbers to 2 hosts".to_string())
        );
    }

    /// A plan over servers whose addresses are already known, so no name is resolved.
    fn resolved_plan(servers: Vec<Vec<ConnectTarget>>, prefer_standby: bool) -> AttemptPlan {
        let mut plan = AttemptPlan::new(
            servers
                .iter()
                .map(|addresses| addresses[0].clone())
                .collect(),
            false,
            prefer_standby,
        );
        plan.addresses = servers.into_iter().map(Some).collect();
        plan
    }

    /// `prefer-standby` tries every address as a standby first, then every address again in any mode.
    #[tokio::test]
    async fn prefer_standby_plans_a_standby_pass_before_an_any_pass() {
        let a1 = target(Some("a"), Some("10.0.0.1"), None);
        let a2 = target(Some("a"), Some("10.0.0.2"), None);
        let b = target(Some("b"), Some("10.0.0.3"), None);
        let addresses = vec![vec![a1.clone(), a2.clone()], vec![b.clone()]];
        let plan = |prefer_standby| {
            let mut plan = resolved_plan(addresses.clone(), prefer_standby);
            async move {
                let mut attempts = Vec::new();
                while let Some(attempt) = plan.next().await {
                    attempts.push((attempt.target, attempt.session_attrs));
                }
                attempts
            }
        };
        assert_eq!(
            plan(false).await,
            vec![(a1.clone(), None), (a2.clone(), None), (b.clone(), None)]
        );
        assert_eq!(
            plan(true).await,
            vec![
                (a1.clone(), Some(c"standby")),
                (a2.clone(), Some(c"standby")),
                (b.clone(), Some(c"standby")),
                (a1, Some(c"any")),
                (a2, Some(c"any")),
                (b, Some(c"any")),
            ]
        );
    }

    /// An option every attempt shares is recorded once even when a name that did not resolve falls between two attempts.
    #[test]
    fn a_shared_failure_is_recorded_once_around_an_unresolved_name() {
        let mut plan = AttemptPlan::new(vec![target(Some("a"), None, None)], false, false);
        let unresolved = "could not translate host name \"b\" to address: no such host\n";
        plan.failed("invalid sslmode value\n");
        plan.errors.push_str(unresolved);
        plan.failed("invalid sslmode value\n");
        assert_eq!(plan.errors, format!("invalid sslmode value\n{unresolved}"));
    }

    /// Runs `body` on a current-thread runtime whose only blocking thread is held for `hold`, so a name lookup queues behind it as it would behind a slow resolver.
    fn with_slow_name_lookups<F: std::future::Future>(hold: Duration, body: F) -> F::Output {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let output = rt.block_on(async {
            drop(tokio::task::spawn_blocking(move || {
                std::thread::sleep(hold)
            }));
            body.await
        });
        rt.shutdown_background();
        output
    }

    /// A name later in the list is resolved only when its turn comes, as `PQconnectPoll` does, so a slow lookup cannot delay a host that comes first.
    #[test]
    fn connect_async_tries_the_first_host_before_resolving_a_later_name() {
        with_slow_name_lookups(Duration::from_secs(2), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let conninfo = format!(
                "host=127.0.0.1,localhost port={port},{port} dbname=lazy user=lazy sslmode=disable gssencmode=disable connect_timeout=1"
            );
            let connect = tokio::spawn(async move {
                PgReplicationConnection::connect_async(&conninfo)
                    .await
                    .map(drop)
            });
            tokio::time::timeout(Duration::from_secs(1), listener.accept())
                .await
                .expect("the first host waited for the later name's lookup")
                .unwrap();
            connect.abort();
        });
    }

    /// A slow name lookup leaves the executor free, so an enclosing timeout fires on time.
    #[test]
    fn connect_async_does_not_block_the_executor_while_a_name_resolves() {
        with_slow_name_lookups(Duration::from_secs(2), async {
            let start = std::time::Instant::now();
            let outcome = tokio::time::timeout(
                Duration::from_millis(200),
                PgReplicationConnection::connect_async(
                    "host=localhost port=1 dbname=lazy user=lazy sslmode=disable gssencmode=disable",
                ),
            )
            .await;
            assert!(
                outcome.is_err(),
                "the lookup is queued, so the connect cannot have finished"
            );
            assert!(
                start.elapsed() < Duration::from_secs(1),
                "the timeout fired after {:?}: the executor was blocked",
                start.elapsed()
            );
        });
    }

    // === PgResult::get_bytes / get_bytes_owned ===

    /// One-row `PgResult` built via libpq's result API (no server). `None` is a
    /// SQL NULL cell, `Some(bytes)` a binary value (len may be 0).
    fn make_bytea_result(cells: &[Option<&[u8]>]) -> PgResult {
        use pq_sys::{
            ExecStatusType, PGresAttDesc, PQmakeEmptyPGresult, PQsetResultAttrs, PQsetvalue,
        };
        use std::os::raw::{c_char, c_int};

        let names: Vec<CString> = (0..cells.len())
            .map(|i| CString::new(format!("c{i}")).unwrap())
            .collect();
        let mut attrs: Vec<PGresAttDesc> = names
            .iter()
            .map(|name| PGresAttDesc {
                name: name.as_ptr() as *mut c_char,
                tableid: 0,
                columnid: 0,
                format: 1, // binary
                typid: 17, // BYTEA
                typlen: -1,
                atttypmod: -1,
            })
            .collect();

        unsafe {
            let res = PQmakeEmptyPGresult(std::ptr::null_mut(), ExecStatusType::PGRES_TUPLES_OK);
            assert!(!res.is_null(), "PQmakeEmptyPGresult returned null");
            assert_ne!(
                PQsetResultAttrs(res, cells.len() as c_int, attrs.as_mut_ptr()),
                0,
                "PQsetResultAttrs failed"
            );
            // libpq deep-copies the descriptors, so `names`/`attrs` can drop after this.
            for (col, cell) in cells.iter().enumerate() {
                let rc = match cell {
                    None => PQsetvalue(res, 0, col as c_int, std::ptr::null_mut(), -1),
                    Some(bytes) => PQsetvalue(
                        res,
                        0,
                        col as c_int,
                        bytes.as_ptr() as *mut c_char,
                        bytes.len() as c_int,
                    ),
                };
                assert_ne!(rc, 0, "PQsetvalue failed for col {col}");
            }
            PgResult::new(res)
        }
    }

    /// `put_copy_data` queues the message when called, so libpq's refusal is only visible when the
    /// returned future is awaited. The shared feedback commands surface it unchanged.
    #[tokio::test]
    async fn put_copy_data_reports_the_libpq_failure_when_awaited() {
        let mut conn = PgReplicationConnection::null_for_testing();
        let pending = conn.put_copy_data(Bytes::from_static(b"d"));
        let err = pending.await.unwrap_err();
        assert!(
            err.to_string()
                .contains("Failed to send data via COPY protocol"),
            "{err}"
        );

        conn.copy = CopyMode::Replication(CopyStream::default());
        let err = conn
            .send_standby_status_update(1, 2, 3, false)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Failed to send data via COPY protocol"),
            "{err}"
        );
        let err = conn
            .send_hot_standby_feedback(1, 2, 3, 4)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Failed to send data via COPY protocol"),
            "{err}"
        );
    }

    /// The crate-private `QueryResult` view the shared replication commands read returns what the
    /// inherent accessors do.
    #[test]
    fn query_result_forwards_to_the_inherent_accessors() {
        use crate::connection::commands::QueryResult;
        let res = make_bytea_result(&[Some(b"abc"), None]);

        assert!(QueryResult::is_ok(&res));
        assert_eq!(QueryResult::get_value(&res, 0, 0), res.get_value(0, 0));
        assert_eq!(QueryResult::get_value(&res, 0, 0).as_deref(), Some("abc"));
        assert_eq!(QueryResult::get_value(&res, 0, 1), None);
        assert_eq!(QueryResult::error_message(&res), res.error_message());
    }

    #[test]
    fn get_bytes_reads_ascii_payload() {
        let res = make_bytea_result(&[Some(b"hello")]);
        assert_eq!(res.get_bytes(0, 0), Some(&b"hello"[..]));
    }

    #[test]
    fn get_bytes_preserves_non_utf8() {
        let res = make_bytea_result(&[Some(&[0xDE, 0xAD, 0xBE, 0xEF])]);
        assert_eq!(res.get_bytes(0, 0), Some(&[0xDE, 0xAD, 0xBE, 0xEF][..]));
    }

    #[test]
    fn get_bytes_preserves_embedded_nul() {
        let res = make_bytea_result(&[Some(&[0x00, 0x01, 0x00, 0x02])]);
        // get_value stops at the first NUL via CStr; get_bytes must not.
        assert_eq!(res.get_bytes(0, 0), Some(&[0x00, 0x01, 0x00, 0x02][..]));
    }

    #[test]
    fn get_bytes_distinguishes_null_from_empty() {
        let res = make_bytea_result(&[None, Some(&[])]);
        assert_eq!(res.get_bytes(0, 0), None, "SQL NULL must be None");
        assert_eq!(
            res.get_bytes(0, 1),
            Some(&[][..]),
            "empty bytea must be Some(&[])"
        );
    }

    #[test]
    fn get_bytes_out_of_range_and_negative_return_none() {
        let res = make_bytea_result(&[Some(b"x")]);
        assert_eq!(res.ntuples(), 1);
        assert_eq!(res.nfields(), 1);
        assert_eq!(res.get_bytes(1, 0), None, "row past end");
        assert_eq!(res.get_bytes(0, 1), None, "col past end");
        assert_eq!(res.get_bytes(-1, 0), None, "negative row");
        assert_eq!(res.get_bytes(0, -1), None, "negative col");
    }

    #[test]
    fn get_bytes_owned_matches_borrowed() {
        let res = make_bytea_result(&[Some(&[0x00, 0xFF, 0x10])]);
        let borrowed = res.get_bytes(0, 0).map(<[u8]>::to_vec);
        let owned = res.get_bytes_owned(0, 0);
        assert_eq!(owned, Some(vec![0x00, 0xFF, 0x10]));
        assert_eq!(owned, borrowed);

        let res_null = make_bytea_result(&[None]);
        assert_eq!(res_null.get_bytes_owned(0, 0), None);
    }

    #[test]
    fn get_value_decodes_utf8_and_handles_null() {
        let res = make_bytea_result(&[Some(b"hello"), None]);
        // Valid UTF-8 round-trips through the get_bytes delegation.
        assert_eq!(res.get_value(0, 0), Some("hello".to_string()));
        // SQL NULL propagates as None.
        assert_eq!(res.get_value(0, 1), None);
        // Out-of-bounds is None (covers the negative-index guard get_value inherits).
        assert_eq!(res.get_value(-1, 0), None);
    }

    #[test]
    fn get_value_is_lossy_for_non_utf8() {
        let res = make_bytea_result(&[Some(&[0xFF, 0x00, 0xFE])]);
        let s = res.get_value(0, 0).expect("non-null");
        // Lossy decode replaces the invalid bytes, so it cannot equal the input.
        assert_ne!(s.as_bytes(), &[0xFF, 0x00, 0xFE][..]);
    }
}
