//! CancelRequest, which asks the server to cancel the command a connection's backend is running.

use super::conninfo::ConnInfo;
use super::startup::{self, Transport};
use super::wire;
use crate::error::{ReplicationError, Result};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;

/// Where to send a CancelRequest for one connection's backend, usable after that connection closes.
#[derive(Clone)]
pub(crate) struct CancelHandle {
    info: ConnInfo,
    endpoint: Endpoint,
    process_id: i32,
    secret_key: Box<[u8]>,
}

#[derive(Clone, Copy)]
enum Endpoint {
    /// The address the connection reached, so a host resolving to several addresses cannot misdirect the request.
    Tcp { peer: SocketAddr, tls: bool },
    #[cfg(unix)]
    Unix,
}

impl CancelHandle {
    /// The handle for a connection over `transport` whose `BackendKeyData` payload is `key_data`.
    pub(super) fn new(info: &ConnInfo, transport: &Transport, key_data: &[u8]) -> Option<Self> {
        let endpoint = match transport {
            Transport::Plain(tcp) => Endpoint::Tcp {
                peer: tcp.peer_addr().ok()?,
                tls: false,
            },
            Transport::Tls(stream) => Endpoint::Tcp {
                peer: stream.get_ref().get_ref().0.peer_addr().ok()?,
                tls: true,
            },
            #[cfg(unix)]
            Transport::Unix(_) => Endpoint::Unix,
        };
        // Protocol 3.0 sends exactly 4 bytes.
        let (process_id, secret_key) = key_data.split_first_chunk::<4>()?;
        if !(4..=wire::MAX_CANCEL_KEY_LEN).contains(&secret_key.len()) {
            return None;
        }
        Some(Self {
            info: info.clone(),
            endpoint,
            process_id: i32::from_be_bytes(*process_id),
            secret_key: secret_key.into(),
        })
    }

    /// Ask the server to cancel the backend's current command, returning once the server has read the request.
    ///
    /// Runs its own runtime, so it must not be called from an async task.
    pub(crate) fn cancel(self) -> Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| {
                ReplicationError::backend(format!("failed to build cancel runtime: {error}"))
            })?
            .block_on(self.send())
    }

    async fn send(&self) -> Result<()> {
        if self.info.connect_timeout == 0 {
            return self.send_inner().await;
        }
        let budget = Duration::from_secs(self.info.connect_timeout);
        tokio::time::timeout(budget, self.send_inner())
            .await
            .map_err(|_| {
                ReplicationError::transient_connection(format!(
                    "Cancel request timed out after {}s",
                    self.info.connect_timeout
                ))
            })?
    }

    async fn send_inner(&self) -> Result<()> {
        let mut transport = match self.endpoint {
            Endpoint::Tcp { peer, tls } => {
                let addr = peer.to_string();
                let tcp = startup::tcp_connect(&addr, &self.info).await?;
                if !tls {
                    Transport::Plain(tcp)
                } else {
                    let config = Arc::new(startup::build_tls_config(&self.info)?);
                    match startup::negotiate_tls(tcp, &addr, &self.info, config).await? {
                        Transport::Plain(_) => {
                            return Err(ReplicationError::permanent_connection(
                                "Server refused TLS for the cancel request of a TLS connection"
                                    .to_string(),
                            ));
                        }
                        encrypted => encrypted,
                    }
                }
            }
            #[cfg(unix)]
            Endpoint::Unix => Transport::Unix(startup::unix_connect(&self.info).await?),
        };
        let request = wire::build_cancel_request(self.process_id, &self.secret_key);
        wire::write_all(&mut transport, &request).await?;
        wire::flush(&mut transport).await?;
        // The server closes the connection once it has acted on the request, and sends nothing.
        let _ = transport.read(&mut [0u8; 1]).await;
        Ok(())
    }
}
