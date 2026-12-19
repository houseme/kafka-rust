//! Network related functionality for `KafkaClient`.
//!
//! This module is crate private and not exposed to the public except
//! through re-exports of individual items from within
//! `rustfs_kafka::client`.

mod connection;
mod pool;
#[cfg(feature = "security")]
mod sasl;

pub(crate) use self::connection::KafkaConnection;
pub use self::pool::Connections;

#[cfg(feature = "security")]
pub use self::connection::{SaslConfig, SecurityConfig};

/// Grow a full response buffer as bytes arrive. A frame prefix alone should
/// never cause the client to reserve or zero a multi-gigabyte response.
#[doc(hidden)]
pub fn reserve_response_chunk(buffer: &mut Vec<u8>, frame_len: usize) -> crate::Result<()> {
    use std::io;

    if frame_len > isize::MAX as usize {
        return Err(io::Error::from(io::ErrorKind::OutOfMemory).into());
    }
    // One reservation for typical responses, then geometric growth up to
    // the declared frame size. Keep the full Kafka length range on the wire.
    let additional = frame_len
        .saturating_sub(buffer.len())
        .min(buffer.len().max(1024 * 1024));
    buffer
        .try_reserve_exact(additional)
        .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
    Ok(())
}

/// A wrapper to track the last checkout time of a pooled item.
pub(crate) struct Pooled<T> {
    pub item: T,
    pub last_checkout: std::time::Instant,
}

impl<T> Pooled<T> {
    pub(crate) fn new(last_checkout: std::time::Instant, item: T) -> Self {
        Pooled {
            item,
            last_checkout,
        }
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for Pooled<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Pooled {{ last_checkout: {:?}, item: {:?} }}",
            self.last_checkout, self.item
        )
    }
}
