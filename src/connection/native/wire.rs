//! PostgreSQL wire protocol message framing.
//!
//! All PostgreSQL messages (except the startup message) follow the format:
//! `[tag: u8][length: i32][payload: length-4 bytes]`

use bytes::{BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::ReplicationError;

/// Minimum message size: 1 (tag) + 4 (length) = 5 bytes header.
pub(super) const HEADER_LEN: usize = 5;

/// Maximum allowed message body length (128 MiB).
///
/// Prevents OOM from a malicious or corrupt server sending a message with
/// `body_len` close to `i32::MAX` (2 GiB). PostgreSQL's own max message size
/// is 1 GiB, but 128 MiB is more than sufficient for any replication message
/// and provides a safety margin for large TOAST values.
///
/// It is also where the two backends part company: [`read_message`] rejects an
/// oversized frame with a `Protocol` error ("message length N exceeds maximum
/// allowed …"), so a `COPY` frame above the cap aborts the snapshot here while the
/// libpq backend, which applies no ceiling of its own to what `PQgetCopyData`
/// hands back, streams it.
pub(super) const MAX_MESSAGE_LEN: usize = 128 * 1024 * 1024;

/// Read a single complete PostgreSQL backend message from the transport.
///
/// Returns the raw message bytes INCLUDING the tag byte and length.
/// The caller can inspect `msg[0]` for the tag and `msg[5..]` for the payload.
///
/// This function is cancel-safe: it only advances `buf` when a
/// complete message is available (`split_to`).
pub(super) async fn read_message<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
) -> Result<Bytes, ReplicationError> {
    loop {
        // Try to parse a complete message from buffered data
        if buf.len() >= HEADER_LEN {
            let body_len = i32::from_be_bytes(buf[1..5].try_into().unwrap());

            // The length field includes its own 4 bytes, so body_len must be >= 4, validate on the i32 BEFORE casting to usize to catch negative values (which would wrap to huge usize, bypassing the check and causing OOM).
            if body_len < 4 {
                return Err(ReplicationError::protocol(format!(
                    "invalid message length {body_len} (must be >= 4)"
                )));
            }

            let body_len = body_len as usize;

            if body_len > MAX_MESSAGE_LEN {
                return Err(ReplicationError::protocol(format!(
                    "message length {} exceeds maximum allowed {} bytes",
                    body_len, MAX_MESSAGE_LEN
                )));
            }
            let total_len = 1 + body_len; // tag + body_len (body_len includes its own 4 bytes)

            if buf.len() >= total_len {
                // Complete message available — split it off as frozen Bytes (zero-copy)
                return Ok(buf.split_to(total_len).freeze());
            }

            // Ensure capacity for the rest of the message
            buf.reserve(total_len - buf.len());
        }

        // Need more data from the network
        let n = reader
            .read_buf(buf)
            .await
            .map_err(|e| ReplicationError::transient_connection(format!("read error: {e}")))?;
        if n == 0 {
            return Err(ReplicationError::transient_connection(
                "connection closed by server".to_string(),
            ));
        }
    }
}

/// Read a single-byte response (used for SSLRequest response).
pub(super) async fn read_byte<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<u8, ReplicationError> {
    let mut buf = [0u8; 1];
    reader
        .read_exact(&mut buf)
        .await
        .map_err(|e| ReplicationError::transient_connection(format!("read_byte error: {e}")))?;
    Ok(buf[0])
}

/// Write raw bytes to the transport.
pub(super) async fn write_all<W: AsyncWrite + Unpin>(
    writer: &mut W,
    data: &[u8],
) -> Result<(), ReplicationError> {
    writer
        .write_all(data)
        .await
        .map_err(|e| ReplicationError::transient_connection(format!("write error: {e}")))?;
    Ok(())
}

/// Flush the transport.
pub(super) async fn flush<W: AsyncWrite + Unpin>(writer: &mut W) -> Result<(), ReplicationError> {
    writer
        .flush()
        .await
        .map_err(|e| ReplicationError::transient_connection(format!("flush error: {e}")))?;
    Ok(())
}

/// Build a startup message (no tag byte, starts with length).
///
/// Format: `[Int32: length][Int32: protocol version 3.0][key\0value\0 pairs][\0]`
///
/// A key or value holding a NUL is refused with a `Config` error. Each is a
/// NUL-terminated string on the wire, so the NUL would end it early and the rest
/// would be read as further parameters: `postgresql://u%00replication%00database@h/db`
/// would switch the session to replication mode. libpq cannot express one at all
/// (C strings, and its URI parser refuses `%00`). The error names the parameter,
/// never the value.
pub(super) fn build_startup_message(params: &[(&str, &str)]) -> Result<BytesMut, ReplicationError> {
    if let Some((key, _)) = params
        .iter()
        .find(|(key, value)| key.contains('\0') || value.contains('\0'))
    {
        return Err(ReplicationError::config(format!(
            "startup parameter {key:?} contains a NUL byte"
        )));
    }

    let mut body = BytesMut::new();
    body.put_i32(196608); // protocol version 3.0 = 3 << 16 | 0
    for (key, val) in params {
        body.put_slice(key.as_bytes());
        body.put_u8(0);
        body.put_slice(val.as_bytes());
        body.put_u8(0);
    }
    body.put_u8(0); // terminator

    let mut msg = BytesMut::with_capacity(4 + body.len());
    msg.put_i32((4 + body.len()) as i32);
    msg.put(body);
    Ok(msg)
}

/// Build an SSLRequest message.
pub(super) fn build_ssl_request() -> BytesMut {
    let mut buf = BytesMut::with_capacity(8);
    buf.put_i32(8); // message length
    buf.put_i32(80877103); // SSL request code = 1234 << 16 | 5679
    buf
}

/// The longest secret key protocol 3.2 allows in `BackendKeyData`.
pub(super) const MAX_CANCEL_KEY_LEN: usize = 256;

/// Build a CancelRequest for the backend `process_id` holding `secret_key`.
pub(super) fn build_cancel_request(process_id: i32, secret_key: &[u8]) -> BytesMut {
    debug_assert!(secret_key.len() <= MAX_CANCEL_KEY_LEN);
    let len = 12 + secret_key.len();
    let mut buf = BytesMut::with_capacity(len);
    buf.put_i32(len as i32); // lossless, at most 12 + MAX_CANCEL_KEY_LEN
    buf.put_i32(80877102); // cancel request code = 1234 << 16 | 5678
    buf.put_i32(process_id);
    buf.put_slice(secret_key);
    buf
}

/// `[tag][length][s\0]`: the frame shared by Query, PasswordMessage and CopyFail.
fn cstr_frame(tag: u8, s: &str) -> BytesMut {
    let body_len = 4 + s.len() + 1;
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(tag);
    buf.put_i32(body_len as i32);
    buf.put_slice(s.as_bytes());
    buf.put_u8(0);
    buf
}

/// `[tag][length = 4]`: the frame shared by CopyDone and Terminate.
fn empty_frame(tag: u8) -> BytesMut {
    let mut buf = BytesMut::with_capacity(5);
    buf.put_u8(tag);
    buf.put_i32(4);
    buf
}

/// Build a Query message ('Q').
pub(super) fn build_query_message(sql: &str) -> BytesMut {
    cstr_frame(b'Q', sql)
}

/// Build a PasswordMessage ('p').
pub(super) fn build_password_message(password: &str) -> BytesMut {
    cstr_frame(b'p', password)
}

/// Build a CopyData message ('d') wrapping a payload.
pub(super) fn build_copy_data(payload: &[u8]) -> BytesMut {
    let body_len = 4 + payload.len();
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(b'd');
    buf.put_i32(body_len as i32);
    buf.put_slice(payload);
    buf
}

/// Build a CopyDone message ('c').
pub(super) fn build_copy_done() -> BytesMut {
    empty_frame(b'c')
}

/// Build a CopyFail message ('f') carrying an error message.
///
/// The client's way out of a CopyIn it cannot complete. The server answers with
/// an ErrorResponse and then ReadyForQuery, which is what lets the connection be
/// reused; abandoning the CopyIn without it leaves both sides waiting.
/// Only [`super::query::simple_query`] needs it, so it stays module-local.
pub(super) fn build_copy_fail(message: &str) -> BytesMut {
    cstr_frame(b'f', message)
}

/// Build a Terminate message ('X').
pub(super) fn build_terminate() -> BytesMut {
    empty_frame(b'X')
}

/// Parse a null-terminated C string from a byte slice.
/// Returns the string and the number of bytes consumed (including the null terminator).
/// If no null terminator exists, consumes the entire slice.
///
/// Uses `memchr` for SIMD-accelerated null-byte scanning.
pub(super) fn read_cstring(data: &[u8]) -> (&str, usize) {
    match memchr::memchr(0, data) {
        Some(null_pos) => {
            let s = std::str::from_utf8(&data[..null_pos]).unwrap_or("");
            (s, null_pos + 1) // consume string + null byte
        }
        None => {
            // No null terminator — consume everything
            let s = std::str::from_utf8(data).unwrap_or("");
            (s, data.len())
        }
    }
}

/// Fake backend traffic shared by the tests of the sibling modules.
#[cfg(test)]
pub(super) mod testing {
    use super::*;

    /// A backend message: `[tag][len: i32 BE][payload]`.
    pub(in super::super) fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
        out.push(tag);
        out.extend_from_slice(&((4 + payload.len()) as i32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    /// An ErrorResponse carrying severity, SQLSTATE and message.
    pub(in super::super) fn build_error_response(
        severity: &str,
        code: &str,
        message: &str,
    ) -> Vec<u8> {
        let mut payload = Vec::new();
        for (field, value) in [(b'S', severity), (b'C', code), (b'M', message)] {
            payload.push(field);
            payload.extend_from_slice(value.as_bytes());
            payload.push(0);
        }
        payload.push(0); // terminator
        frame(b'E', &payload)
    }

    /// What a fake server does with the client's first message before it replies.
    pub(in super::super) async fn discard_request<S: AsyncRead + Unpin>(server: &mut S) {
        let _ = server.read(&mut [0u8; 1024]).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_query_message() {
        let msg = build_query_message("IDENTIFY_SYSTEM");
        assert_eq!(msg[0], b'Q');
        let len = i32::from_be_bytes(msg[1..5].try_into().unwrap());
        assert_eq!(len as usize, 4 + 15 + 1); // 4 + "IDENTIFY_SYSTEM" + \0
        assert_eq!(msg[msg.len() - 1], 0); // null terminator
    }

    #[test]
    fn test_build_ssl_request() {
        let msg = build_ssl_request();
        assert_eq!(msg.len(), 8);
        let len = i32::from_be_bytes(msg[0..4].try_into().unwrap());
        assert_eq!(len, 8);
        let code = i32::from_be_bytes(msg[4..8].try_into().unwrap());
        assert_eq!(code, 80877103);
    }

    #[test]
    fn test_build_startup_message() {
        let msg = build_startup_message(&[("user", "test"), ("database", "mydb")]).unwrap();
        let len = i32::from_be_bytes(msg[0..4].try_into().unwrap());
        assert_eq!(len as usize, msg.len());
        let proto = i32::from_be_bytes(msg[4..8].try_into().unwrap());
        assert_eq!(proto, 196608); // v3.0
    }

    /// Each key and value is a NUL-terminated string on the wire, so a NUL inside
    /// one ends it early and the rest is read as further parameters. The server
    /// must see exactly the parameters that were passed in, or refuse to be sent
    /// any.
    #[test]
    fn build_startup_message_refuses_a_nul_in_a_key_or_value() {
        for params in [
            [("user", "u\0replication\0database")],
            [("us\0er", "u")],
            [("user", "\0")],
        ] {
            let err = build_startup_message(&params).unwrap_err();
            assert!(matches!(err, ReplicationError::Config(_)), "{err:?}");
            assert!(err.is_permanent(), "a config error must not be retried");
        }
        // The value is never echoed: `options` and friends can carry secrets.
        let err = build_startup_message(&[("options", "-c secret\0")]).unwrap_err();
        assert!(!err.to_string().contains("secret"), "{err}");
        assert!(err.to_string().contains("options"), "{err}");
    }

    #[test]
    fn test_read_cstring() {
        let data = b"hello\0world";
        let (s, consumed) = read_cstring(data);
        assert_eq!(s, "hello");
        assert_eq!(consumed, 6);
    }

    // --- Sync message builder tests ---

    #[test]
    fn test_build_password_message() {
        let msg = build_password_message("secret");
        assert_eq!(msg[0], b'p');
        let len = i32::from_be_bytes(msg[1..5].try_into().unwrap());
        assert_eq!(len as usize, msg.len() - 1); // length includes self but not tag
                                                 // Payload is "secret\0"
        assert_eq!(&msg[5..11], b"secret");
        assert_eq!(msg[11], 0); // null terminator
    }

    #[test]
    fn test_build_copy_data() {
        let payload = b"hello world";
        let msg = build_copy_data(payload);
        assert_eq!(msg[0], b'd');
        let len = i32::from_be_bytes(msg[1..5].try_into().unwrap());
        assert_eq!(len as usize, 4 + payload.len());
        assert_eq!(&msg[5..], payload);
    }

    #[test]
    fn test_build_copy_done() {
        let msg = build_copy_done();
        assert_eq!(msg.len(), 5);
        assert_eq!(msg[0], b'c');
        let len = i32::from_be_bytes(msg[1..5].try_into().unwrap());
        assert_eq!(len, 4);
    }

    #[test]
    fn test_build_terminate() {
        let msg = build_terminate();
        assert_eq!(msg.len(), 5);
        assert_eq!(msg[0], b'X');
        let len = i32::from_be_bytes(msg[1..5].try_into().unwrap());
        assert_eq!(len, 4);
    }

    // --- Async read_message tests ---

    #[tokio::test]
    async fn test_read_message_single_complete() {
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(8192);

        // Write a ReadyForQuery message: 'Z' + len(5) + 'I'
        let msg = vec![b'Z', 0, 0, 0, 5, b'I'];
        tokio::spawn(async move {
            server.write_all(&msg).await.unwrap();
            server.flush().await.unwrap();
        });

        let mut buf = BytesMut::new();
        let result = read_message(&mut client, &mut buf).await.unwrap();
        assert_eq!(result[0], b'Z');
        assert_eq!(result.len(), 6); // tag(1) + length(4) + status(1)
        assert_eq!(result[5], b'I');
    }

    #[tokio::test]
    async fn test_read_message_two_messages_sequentially() {
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(8192);

        // Two messages: 'Z' + len(5) + 'I', then 'Z' + len(5) + 'T'
        let mut msgs = Vec::new();
        msgs.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
        msgs.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'T']);
        tokio::spawn(async move {
            server.write_all(&msgs).await.unwrap();
            server.flush().await.unwrap();
        });

        let mut buf = BytesMut::new();
        let m1 = read_message(&mut client, &mut buf).await.unwrap();
        assert_eq!(m1[5], b'I');
        let m2 = read_message(&mut client, &mut buf).await.unwrap();
        assert_eq!(m2[5], b'T');
    }

    #[tokio::test]
    async fn test_read_message_partial_then_complete() {
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(8192);

        // Pre-load first 3 bytes into buf
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[b'Z', 0, 0]);

        // Write remaining bytes via stream
        tokio::spawn(async move {
            server.write_all(&[0, 5, b'I']).await.unwrap();
            server.flush().await.unwrap();
        });

        let result = read_message(&mut client, &mut buf).await.unwrap();
        assert_eq!(result[0], b'Z');
        assert_eq!(result.len(), 6);
    }

    #[tokio::test]
    async fn test_read_message_connection_closed() {
        let (mut client, server) = tokio::io::duplex(8192);
        drop(server); // Close the server end immediately

        let mut buf = BytesMut::new();
        let result = read_message(&mut client, &mut buf).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_read_message_negative_length() {
        let (mut client, _server) = tokio::io::duplex(8192);

        // Pre-load a message with negative body_len into the buffer
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[b'Z', 0xFF, 0xFF, 0xFF, 0xFF]); // length = -1

        let result = read_message(&mut client, &mut buf).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("invalid message length"),
            "Expected invalid length error, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_read_message_body_len_too_small() {
        let (mut client, _server) = tokio::io::duplex(8192);

        // Pre-load a message with body_len = 3 (must be >= 4)
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[b'Z', 0, 0, 0, 3]);

        let result = read_message(&mut client, &mut buf).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("invalid message length"),
            "Expected invalid length error, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_read_message_exceeds_max_len() {
        let (mut client, _server) = tokio::io::duplex(8192);

        // Pre-load a message with body_len exceeding MAX_MESSAGE_LEN (128 MiB)
        let huge_len: i32 = (MAX_MESSAGE_LEN as i32) + 1;
        let mut buf = BytesMut::new();
        buf.extend_from_slice(b"Z");
        buf.extend_from_slice(&huge_len.to_be_bytes());

        let result = read_message(&mut client, &mut buf).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("exceeds maximum"),
            "Expected max length error, got: {err}"
        );
    }

    // --- read_byte test ---

    #[tokio::test]
    async fn test_read_byte_ssl_response() {
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(8192);

        tokio::spawn(async move {
            server.write_all(b"S").await.unwrap();
            server.flush().await.unwrap();
        });

        let byte = read_byte(&mut client).await.unwrap();
        assert_eq!(byte, b'S');
    }

    // --- read_cstring edge case ---

    #[test]
    fn test_read_cstring_no_null_terminator() {
        // If no null terminator, should return the full data
        let data = b"no null here";
        let (s, _) = read_cstring(data);
        assert_eq!(s, "no null here");
    }
}
