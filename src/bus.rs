//! An in-process fan-out bus.
//!
//! A thin wrapper over [`tokio::sync::broadcast`] so the daemon has one place to
//! publish events to every subscriber (the RPC `subscribe` streams, the TUI and
//! the web front end). Subscribers that fall behind see
//! [`tokio::sync::broadcast::error::RecvError::Lagged`] rather than blocking
//! publishers, which is the behaviour `--follow` wants.

use std::fmt;

use tokio::sync::broadcast;

/// The capacity used by [`EventBus::default`].
pub const DEFAULT_CAPACITY: usize = 256;

/// A typed broadcast channel.
pub struct EventBus<T> {
    sender: broadcast::Sender<T>,
}

impl<T> fmt::Debug for EventBus<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventBus")
            .field("receivers", &self.sender.receiver_count())
            .finish()
    }
}

impl<T: Clone + Send + 'static> EventBus<T> {
    /// Creates a bus holding at most `capacity` buffered events per subscriber.
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(1));
        Self { sender }
    }

    /// Registers a new subscriber.
    pub fn subscribe(&self) -> broadcast::Receiver<T> {
        self.sender.subscribe()
    }

    /// Publishes an event, returning how many subscribers will observe it.
    ///
    /// Publishing with no subscribers is a no-op, not an error.
    pub fn publish(&self, event: T) -> usize {
        self.sender.send(event).unwrap_or(0)
    }

    /// The number of live subscribers.
    pub fn receiver_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

impl<T: Clone + Send + 'static> Default for EventBus<T> {
    fn default() -> Self {
        Self::new(DEFAULT_CAPACITY)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn events_reach_every_subscriber() {
        let bus: EventBus<&str> = EventBus::default();
        let mut first = bus.subscribe();
        let mut second = bus.subscribe();
        assert_eq!(bus.receiver_count(), 2);

        assert_eq!(bus.publish("hello"), 2);
        assert_eq!(first.recv().await.unwrap(), "hello");
        assert_eq!(second.recv().await.unwrap(), "hello");
    }

    #[tokio::test]
    async fn publishing_without_subscribers_is_not_an_error() {
        let bus: EventBus<u8> = EventBus::default();
        assert_eq!(bus.publish(7), 0);
    }

    #[tokio::test]
    async fn a_slow_receiver_lags_and_then_catches_up() {
        let bus = EventBus::new(1);
        let mut slow = bus.subscribe();

        assert_eq!(bus.publish(1), 1);
        assert_eq!(bus.publish(2), 1);
        assert_eq!(bus.publish(3), 1);

        // The receiver missed some events; the error reports how many.
        let error = slow.recv().await.unwrap_err();
        assert!(
            matches!(error, broadcast::error::RecvError::Lagged(missed) if missed >= 2),
            "expected a lag, got {error:?}"
        );
        // Once it resyncs, the newest buffered event is still delivered.
        assert_eq!(slow.recv().await.unwrap(), 3);
    }

    #[tokio::test]
    async fn dropping_the_last_subscriber_is_observed() {
        let bus: EventBus<u8> = EventBus::default();
        let receiver = bus.subscribe();
        assert_eq!(bus.receiver_count(), 1);
        drop(receiver);
        assert_eq!(bus.receiver_count(), 0);
    }
}
