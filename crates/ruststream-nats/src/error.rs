//! Error type returned by NATS broker operations.

use std::error::Error as StdError;

use thiserror::Error;

/// Errors surfaced by the NATS broker implementation.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum NatsError {
    /// Failed to establish or use the underlying `async-nats` connection.
    #[error("nats connection error: {0}")]
    Connect(#[source] Box<dyn StdError + Send + Sync>),

    /// Failed to publish a message to the broker.
    #[error("nats publish error: {0}")]
    Publish(#[source] Box<dyn StdError + Send + Sync>),

    /// Failed to subscribe to the requested subject.
    #[error("nats subscribe error: {0}")]
    Subscribe(#[source] Box<dyn StdError + Send + Sync>),

    /// JetStream-specific operation failed (consumer creation, publish acknowledgement, ack).
    #[error("nats jetstream error: {0}")]
    JetStream(#[source] Box<dyn StdError + Send + Sync>),

    /// During [`shutdown`](ruststream::ConnectedBroker::shutdown) the last messages could not be
    /// written, the client reconnected meanwhile, the server did not confirm them and the client
    /// is disconnected, the connection could not be drained, or a dead letter the crate was
    /// sending was not confirmed in time.
    #[error("nats shutdown error: {0}")]
    Shutdown(#[source] Box<dyn StdError + Send + Sync>),

    /// The time of a request ran out before the client took it, or, for the deprecated
    /// `RequestReply::request`, before a response came.
    #[error("nats request timed out")]
    RequestTimeout,

    /// A publisher aliasing the connection was used after the broker shut down.
    ///
    /// The lifecycle ladder makes misuse through the owner's handle a compile error:
    /// [`ConnectedBroker::shutdown`](ruststream::ConnectedBroker::shutdown) consumes the connected
    /// broker. Publishers paired off it earlier keep aliasing the closed connection, so their
    /// operations report this instead of silently succeeding against a dead connection.
    #[error("nats connection is closed; cannot reach {subject}")]
    Closed {
        /// The subject the closed publisher was asked to reach.
        subject: String,
    },

    /// The subscription descriptor names an empty subject. Combinations of settings the broker
    /// cannot honour are rejected by the types instead, so this is what is left: a subject is a
    /// string the caller supplies, often from configuration.
    #[error("invalid subscribe options: {0}")]
    InvalidOptions(String),
}

impl NatsError {
    /// The server's report on a request whose subject nobody serves.
    pub(crate) fn no_responders() -> Self {
        Self::Publish("no responders".into())
    }
}
