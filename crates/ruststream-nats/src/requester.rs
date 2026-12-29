//! Requests over Core NATS: the [`NatsRequest`] policy and its live [`NatsRequester`].

// Without the `testing` feature a connection link has one variant; see `broker.rs`.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::fmt::{Debug, Formatter};
use std::future::{Future, ready};
use std::time::Duration;

use async_nats::{StatusCode, Subscriber};
use bytes::BytesMut;
use futures::StreamExt;
use ruststream::{
    FromFramework, NoResponse, OutgoingMessage, PairError, PendingResponse, PublishMessageError,
    PublishOutcome, PublishPolicy, Publisher, Requester, Take,
};
use tokio::time::{Instant, timeout_at};

#[cfg(feature = "asyncapi")]
use crate::message::REPLY_ADDRESS_LOCATION;
use crate::{
    broker::{ConnectedNatsBroker, Link},
    convert::nats_parts,
    error::NatsError,
    message::{CoreMessage, NatsMessage},
    publisher::{NatsPublishPolicy, NatsPublisher, client_for},
};
#[cfg(feature = "testing")]
use crate::{convert::headers_to_nats, in_process::Feed};

/// How long a request waits when neither the policy nor the call says.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// The Core NATS request policy: what a slot bounded `Out<impl Requester, _>` is bound to.
///
/// A request goes out with an inbox of its own as the reply subject, and the first message on
/// the inbox is its response. It waits ten seconds; [`timeout`](Self::timeout) names another time
/// for the publisher, and `.timeout(..)` on the message builder for one request.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use std::time::Duration;
///
/// use ruststream_nats::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Deserialize)]
/// struct Quote {
///     price: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "prices.quote", response = Quote)]
/// struct QuoteRequest {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(QuoteRequest)]
/// struct Pricing;
///
/// #[subscriber("orders.created")]
/// async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
///     match pricing.message(&QuoteRequest { id: order.id }).request().response().await {
///         Ok(quote) => {
///             tracing::info!(order.id, quote.price, "priced");
///             HandlerOutcome::ack()
///         }
///         // Core NATS redelivers nothing, so the runtime publishes a copy of the order after
///         // the pause; it waits in the service's memory, and a process that exits
///         // before the pause is over loses it.
///         Err(_) => HandlerOutcome::retry_after(Duration::from_secs(5)),
///     }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         NatsBroker::new("nats://localhost:4222"),
///         |b| {
///             // `Request` is this policy under the prelude's mount-site name.
///             b.include(price)
///                 .out(Pricing, Request.timeout(Duration::from_secs(2)))
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[must_use]
pub struct NatsRequest;

impl NatsRequest {
    /// The same policy, whose requests wait `timeout` for their responses.
    pub const fn timeout(self, timeout: Duration) -> NatsTimedRequest {
        NatsTimedRequest { timeout }
    }
}

/// [`NatsRequest`] with a time of its own for the responses, made by [`NatsRequest::timeout`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub struct NatsTimedRequest {
    timeout: Duration,
}

impl NatsPublishPolicy for NatsRequest {
    fn bind(self, connected: &ConnectedNatsBroker) -> NatsRequester {
        self.timeout(DEFAULT_TIMEOUT).bind(connected)
    }
}

impl NatsPublishPolicy for NatsTimedRequest {
    fn bind(self, connected: &ConnectedNatsBroker) -> NatsRequester {
        NatsRequester {
            publisher: NatsPublisher::new(connected.link().clone()),
            timeout: self.timeout,
        }
    }
}

impl PublishPolicy<ConnectedNatsBroker> for NatsRequest {
    type Live = NatsRequester;

    fn pair(
        self,
        connected: &ConnectedNatsBroker,
    ) -> impl Future<Output = Result<NatsRequester, PairError>> {
        ready(Ok(self.bind(connected)))
    }

    /// The inbox travels in the protocol's reply field, which this crate surfaces as the
    /// `reply-to` header.
    #[cfg(feature = "asyncapi")]
    fn reply_address_location(&self) -> Option<&'static str> {
        Some(REPLY_ADDRESS_LOCATION)
    }
}

impl PublishPolicy<ConnectedNatsBroker> for NatsTimedRequest {
    type Live = NatsRequester;

    fn pair(
        self,
        connected: &ConnectedNatsBroker,
    ) -> impl Future<Output = Result<NatsRequester, PairError>> {
        ready(Ok(self.bind(connected)))
    }

    /// As [`NatsRequest`].
    #[cfg(feature = "asyncapi")]
    fn reply_address_location(&self) -> Option<&'static str> {
        Some(REPLY_ADDRESS_LOCATION)
    }
}

/// The live Core NATS publisher that also sends requests. Cheap to clone.
///
/// A service reaches one wherever a mount site names [`NatsRequest`]. A plain publish is the one
/// of [`NatsPublisher`]. After the broker shuts down both report [`NatsError::Closed`].
///
/// # Examples
///
/// See [`NatsRequest`].
#[derive(Clone)]
pub struct NatsRequester {
    publisher: NatsPublisher,
    timeout: Duration,
}

impl Debug for NatsRequester {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsRequester")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl Publisher for NatsRequester {
    type Payload = Take;
    type Error = NatsError;
    type Options = ();

    /// # Cancel safety
    ///
    /// As [`NatsPublisher`]'s own.
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, NatsError, Take> {
        self.publisher.send(msg, options, by).await
    }
}

/// Where the response to one request arrives.
enum Inbox {
    Nats(Subscriber),
    /// No inbox where nothing is subscribed to the subject.
    #[cfg(feature = "testing")]
    InProcess(Option<Feed>),
}

impl Inbox {
    /// The first message on the inbox, and nothing once the connection is gone.
    ///
    /// # Errors
    ///
    /// Returns [`NatsError::Publish`] when the server says that nobody serves the subject.
    async fn response(&mut self) -> Result<Option<async_nats::Message>, NatsError> {
        let response = match self {
            Self::Nats(inbox) => inbox.next().await,
            #[cfg(feature = "testing")]
            Self::InProcess(None) => return Err(NatsError::no_responders()),
            #[cfg(feature = "testing")]
            Self::InProcess(Some(inbox)) => inbox.recv().await.map(|delivery| delivery.message),
        };
        match response {
            Some(message) if message.status == Some(StatusCode::NO_RESPONDERS) => {
                Err(NatsError::no_responders())
            }
            response => Ok(response),
        }
    }
}

/// What waits for the response to a request sent through a [`NatsRequester`].
///
/// It holds the subscription to the request's inbox, so a response that comes before the wait is
/// kept there, and dropping it unsubscribes.
pub struct NatsPendingResponse {
    inbox: Inbox,
    subject: String,
    until: Option<Instant>,
}

impl Debug for NatsPendingResponse {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsPendingResponse")
            .field("subject", &self.subject)
            .finish_non_exhaustive()
    }
}

impl PendingResponse for NatsPendingResponse {
    type Response = NatsMessage;
    type Error = NatsError;

    /// A request to a subject nobody serves fails as soon as the server says so.
    async fn wait(mut self) -> Result<NatsMessage, NoResponse<NatsError>> {
        let response = match self.until {
            Some(until) => timeout_at(until, self.inbox.response())
                .await
                .map_err(|_| NoResponse::TimedOut)?,
            None => self.inbox.response().await,
        }
        .map_err(NoResponse::Failed)?;
        // The inbox ends without a response when the connection does.
        let response = response.ok_or(NoResponse::Failed(NatsError::Closed {
            subject: self.subject,
        }))?;
        Ok(NatsMessage::Core(Box::new(CoreMessage::new(response))))
    }

    fn time_left(&self) -> Duration {
        self.until.map_or(Duration::MAX, |until| {
            until.saturating_duration_since(Instant::now())
        })
    }
}

impl Requester for NatsRequester {
    type Pending = NatsPendingResponse;

    /// The time of the request bounds the sending too: a client that is reconnecting and whose
    /// queue is full takes nothing, and the request then fails with
    /// [`NatsError::RequestTimeout`], not sent.
    async fn send_request(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        _options: Option<&()>,
        timeout: Option<Duration>,
        _by: FromFramework,
    ) -> Result<NatsPendingResponse, NatsError> {
        // A time too long for the clock to hold is no limit at all.
        let until = Instant::now().checked_add(timeout.unwrap_or(self.timeout));
        let sending = self.open(msg);
        let (inbox, subject) = match until {
            Some(until) => timeout_at(until, sending)
                .await
                .map_err(|_| NatsError::RequestTimeout)??,
            None => sending.await?,
        };
        Ok(NatsPendingResponse {
            inbox,
            subject,
            until,
        })
    }
}

impl NatsRequester {
    /// Subscribes to a fresh inbox and publishes the request with it as the reply subject. The
    /// client writes both in that order on one connection, so no response can overtake the
    /// subscription.
    async fn open(&self, msg: OutgoingMessage<'_, BytesMut>) -> Result<(Inbox, String), NatsError> {
        let connection = match self.publisher.link() {
            Link::Nats(connection) => connection,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                headers_to_nats(msg.headers(), |_| false)?;
                let (subject, payload, headers) = msg.into_parts();
                let feed = bus.open_request(subject, payload.freeze(), &headers)?;
                return Ok((Inbox::InProcess(feed), subject.to_owned()));
            }
        };
        let client = client_for(connection, msg.name())?;
        // What waits for a response has no place for the message, so a refusal keeps its error.
        let (subject, payload, headers) =
            nats_parts(msg, |_| false).map_err(PublishMessageError::into_error)?;
        let inbox = client.new_inbox();
        let responses = client
            .subscribe(inbox.clone())
            .await
            .map_err(|err| NatsError::Subscribe(Box::new(err)))?;
        let sent = match headers {
            Some(headers) => {
                client
                    .publish_with_reply_and_headers(subject.clone(), inbox, headers, payload)
                    .await
            }
            None => {
                client
                    .publish_with_reply(subject.clone(), inbox, payload)
                    .await
            }
        };
        sent.map_err(|err| NatsError::Publish(Box::new(err)))?;
        Ok((Inbox::Nats(responses), subject))
    }
}
