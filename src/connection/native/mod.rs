//! Pure-Rust PostgreSQL connection using rustls for TLS.
//!
//! Drop-in replacement for the libpq backend. Exposes the same public API
//! so that `stream.rs` works unchanged.

mod auth;
mod cancel;
mod connection;
pub(crate) mod conninfo;
mod copy;
mod copy_out;
mod error;
mod query;
mod result;
mod startup;
mod wire;

pub(crate) use cancel::CancelHandle;
pub use connection::NativeConnection;
pub use result::NativePgResult;
use result::NativeResultStatus;
