//! Unified NATS subscriber wrapping either a Core or a `JetStream` pull consumer.

// Without the `testing` feature a Core feed has one variant; see `broker.rs`.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use async_nats::Client;
use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::consumer::{PullConsumer, pull::Stream as PullStream};
use futures::stream::poll_fn;
use futures::{Stream, StreamExt, future::Either};
use ruststream::{BatchStream, BatchSubscriber, BufferedSubscriber, Subscriber};
use std::fmt::{Debug, Formatter};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::{pin::Pin, time::Duration};
use tracing::warn;

use self::ask::{ASK_FOR, Question, Standing, ask};
#[cfg(feature = "testing")]
use self::fills::InProcessPulls;
use self::fills::{Pulls, Refused, Sides};

mod ask;
mod fills;
mod pull;

#[cfg(feature = "testing")]
use crate::in_process::{Consumer, Feed};
use crate::{
    consumer,
    error::NatsError,
    message::{CoreMessage, JetStreamMessage, NatsMessage},
    spent::Rule,
};

/// How long a partial Core NATS batch waits for further deliveries after its first one.
///
/// Core NATS has no wire-level batch, so its batches are assembled on the client and the deadline
/// that closes a partial one is this crate's own choice (the batch *size* is the registration's).
/// The window is short enough to add no meaningful latency to a batch that will not fill, and long
/// enough to gather a burst already in flight.
const CORE_BATCH_MAX_WAIT: Duration = Duration::from_millis(10);

enum SubscriberKind {
    // Core deliveries arrive one at a time, so the capability comes from the core adapter rather
    // than from the wire; everything else reaches through it unchanged.
    Core(BufferedSubscriber<CoreSubscriber>),
    // Box the JetStream variant: PullConsumer is large (~1400 bytes) and the enum would otherwise
    // penalise the Core path with the same footprint.
    JetStream(Box<JetStreamKind>),
    /// A consumer of the in-process transport, under the `testing` feature only.
    #[cfg(feature = "testing")]
    InProcessJetStream(Box<Consumer>),
}

struct JetStreamKind {
    inner: Pin<Box<PullStream>>,
    consumer: PullConsumer,
    // A batch sends its pulls on this and acknowledges through `jetstream`.
    client: Client,
    jetstream: JetStream,
    stream_name: String,
    /// As the descriptor named it; a batch stream measures it against the consumer's limit.
    pull_expires: Option<Duration>,
    /// What it learned of its consumer, kept from one batch stream to the next.
    standing: Standing,
    rule: Option<Arc<Rule>>,
}

/// The plain Core NATS subscription: one delivery per stream item, which is what
/// [`BufferedSubscriber`] batches on the client.
struct CoreSubscriber {
    inner: CoreFeed,
}

/// Where Core deliveries come from: the client's subscription, or, under the `testing` feature,
/// the in-process transport. Both hand over the client's own message, so batching and the
/// delivery type are the production ones either way.
enum CoreFeed {
    Nats(async_nats::Subscriber),
    #[cfg(feature = "testing")]
    InProcess(Feed),
}

// A production build holds the client's subscription and nothing else.
#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<CoreFeed>() == size_of::<async_nats::Subscriber>());

impl Subscriber for CoreSubscriber {
    type Message = NatsMessage;
    type Error = NatsError;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        // Poll the inner subscription in place rather than moving it into the returned stream,
        // so `stream` can be called again after the returned stream is dropped (the runtime and
        // the conformance helpers re-enter it per call).
        poll_fn(move |cx| match &mut self.inner {
            CoreFeed::Nats(inner) => Pin::new(inner)
                .poll_next(cx)
                .map(|msg| msg.map(core_message)),
            #[cfg(feature = "testing")]
            CoreFeed::InProcess(feed) => feed.poll_next(cx).map(|delivery| {
                delivery.map(|delivery| {
                    NatsMessage::Core(Box::new(CoreMessage::in_process(
                        delivery.message,
                        delivery.release,
                    )))
                })
            }),
        })
        .map(Ok)
    }
}

/// A NATS subscription.
///
/// Backed transparently by either a Core subscription (no ack) or a `JetStream` pull consumer
/// (full ack/nack/term). Construct via [`ConnectedNatsBroker::subscribe_with`] with
/// [`CoreSubject`] or [`JetStreamSubject`], or let the runtime resolve either source at startup.
///
/// A handler over `&[T]` takes its deliveries in batches, and the mount site sets the largest
/// batch with `batch(n)`. On `JetStream` one batch is gathered from one or more pull requests
/// and holds at most `n` messages; it takes what the consumer has, and
/// [`pull_expires`](crate::JetStreamSubject::pull_expires) is how long an empty one waits. Core
/// NATS has no batch on the wire, so the client assembles one and closes a partial batch 10 ms
/// after its first delivery.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_nats::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[subscriber(JetStreamSubject::new("orders.*", "ORDERS").durable("orders-worker"))]
/// async fn handle(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "handled");
///     HandlerOutcome::ack()
/// }
///
/// #[subscriber(JetStreamSubject::new("orders.*", "ORDERS").durable("orders-reconciler"))]
/// async fn reconcile(orders: &[Order]) -> HandlerOutcome {
///     tracing::info!(count = orders.len(), "reconciled");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         NatsBroker::new("nats://localhost:4222"),
///         |b| {
///             b.include(handle)
///                 // One pull request fetches at most six messages.
///                 .include(reconcile.batch(nonzero!(6)))
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
///
/// [`ConnectedNatsBroker::subscribe_with`]: crate::ConnectedNatsBroker::subscribe_with
/// [`CoreSubject`]: crate::CoreSubject
/// [`JetStreamSubject`]: crate::JetStreamSubject
pub struct NatsSubscriber {
    subject: String,
    kind: SubscriberKind,
}

impl Debug for NatsSubscriber {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("NatsSubscriber");
        s.field("subject", &self.subject);
        match &self.kind {
            SubscriberKind::Core(_) => {
                s.field("kind", &"core");
            }
            SubscriberKind::JetStream(js) => {
                s.field("kind", &"jetstream")
                    .field("stream", &js.stream_name);
            }
            #[cfg(feature = "testing")]
            SubscriberKind::InProcessJetStream(consumer) => {
                s.field("kind", &"jetstream")
                    .field("stream", &consumer.stream());
            }
        }
        s.finish_non_exhaustive()
    }
}

impl NatsSubscriber {
    pub(crate) fn from_core(subject: String, inner: async_nats::Subscriber) -> Self {
        Self {
            subject,
            kind: SubscriberKind::Core(
                BufferedSubscriber::new(CoreSubscriber {
                    inner: CoreFeed::Nats(inner),
                })
                .max_wait(CORE_BATCH_MAX_WAIT),
            ),
        }
    }

    /// A Core subscription of the in-process transport, batched on the client exactly as a live
    /// one is.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process_core(subject: String, feed: Feed) -> Self {
        Self {
            subject,
            kind: SubscriberKind::Core(
                BufferedSubscriber::new(CoreSubscriber {
                    inner: CoreFeed::InProcess(feed),
                })
                .max_wait(CORE_BATCH_MAX_WAIT),
            ),
        }
    }

    /// A subscription reading a consumer of the in-process transport.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process_jetstream(subject: String, consumer: Consumer) -> Self {
        Self {
            subject,
            kind: SubscriberKind::InProcessJetStream(Box::new(consumer)),
        }
    }

    pub(crate) fn from_jetstream(
        subject: String,
        stream_name: String,
        inner: PullStream,
        consumer: PullConsumer,
        pull_expires: Option<Duration>,
        jetstream: JetStream,
        rule: Option<Arc<Rule>>,
    ) -> Self {
        Self {
            subject,
            kind: SubscriberKind::JetStream(Box::new(JetStreamKind {
                inner: Box::pin(inner),
                consumer,
                client: jetstream.client(),
                jetstream,
                stream_name,
                pull_expires,
                standing: Standing::new(),
                rule,
            })),
        }
    }
}

fn core_message(msg: async_nats::Message) -> NatsMessage {
    NatsMessage::Core(Box::new(CoreMessage::new(msg)))
}

fn jetstream_message(msg: async_nats::jetstream::Message, rule: Option<&Arc<Rule>>) -> NatsMessage {
    NatsMessage::JetStream(Box::new(JetStreamMessage::new(msg, rule)))
}

impl Subscriber for NatsSubscriber {
    type Message = NatsMessage;
    type Error = NatsError;

    const DELIVERS_BATCHES: bool = true;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        // Poll the inner subscription in place rather than moving it into the returned stream,
        // so `stream` can be called again after the returned stream is dropped (the runtime and
        // the conformance helpers re-enter it per call).
        match &mut self.kind {
            // Batching does not change the per-message path: the adapter forwards it untouched.
            SubscriberKind::Core(core) => Either::Left(core.stream()),
            SubscriberKind::JetStream(js) => {
                let JetStreamKind { inner, rule, .. } = &mut **js;
                let stream =
                    poll_fn(move |cx| inner.as_mut().poll_next(cx)).map(|item| match item {
                        Ok(msg) => Ok(jetstream_message(msg, rule.as_ref())),
                        Err(err) => {
                            warn!(target: "ruststream::nats", error = %err, "jetstream fetch error");
                            Err(NatsError::JetStream(Box::new(err)))
                        }
                    });
                // The in-process arm is a second stream type, so the production one is nested
                // beside it only when the feature brings it.
                #[cfg(feature = "testing")]
                let stream = Either::Left(stream);
                Either::Right(stream)
            }
            #[cfg(feature = "testing")]
            SubscriberKind::InProcessJetStream(consumer) => Either::Right(Either::Right({
                let rule = consumer.rule();
                poll_fn(move |cx| consumer.poll_next(cx)).map(move |delivery| {
                    Ok(NatsMessage::JetStream(Box::new(
                        JetStreamMessage::in_process(delivery, rule.clone()),
                    )))
                })
            })),
        }
    }
}

impl BatchSubscriber for NatsSubscriber {
    type Batch = Vec<NatsMessage>;

    /// Returns a stream that fills the slot the runtime lends with batches of at most `size`
    /// messages.
    ///
    /// `size` is the registration's batch size, and each transport spends it in its own currency.
    /// `JetStream` batches on the wire: a batch is gathered from pull requests of up to `size`
    /// messages (none above the consumer's `max_batch`), and never holds more than the consumer's
    /// `max_ack_pending`. It takes what the consumer has, does not wait to fill up, and is handed
    /// over once the server has nothing more to give, also when `max_ack_pending` is what stops
    /// it. Over a slow link or a busy server, some of the waiting messages may come in the next
    /// batch. No pull stays open past its batch. An empty batch waits
    /// [`pull_expires`](crate::JetStreamSubject::pull_expires) for a message and asks again, so a
    /// fill never hands over an empty batch; a wait the server ends sooner, because the pulls
    /// already waiting would take all that is pending, is sent again after 100 ms. A subscription
    /// that finds nothing while it does not know the queue to be empty waits for one message, and
    /// may ask the server about its consumer beside that wait, at most once in `pull_expires`: the
    /// question takes the right to publish to `$JS.API.CONSUMER.INFO.<stream>.<consumer>`, and one
    /// that goes unanswered is logged, after which none of this kind is made. A batch that
    /// waited on an empty queue asks for all it may hold, so where a burst then reaches
    /// `max_ack_pending`, it is handed over when `pull_expires` runs out. Where the server does
    /// not say that a pull is over, the batch ends once nothing has come for `pull_expires` and
    /// 5 seconds more. Of several pulls, no further one is sent once `pull_expires` has passed
    /// since the first. Core NATS has no
    /// wire-level batching, so its batches are assembled on the client by the framework's
    /// [`BufferedSubscriber`]: a batch closes at `size` deliveries or 10 ms after its first one,
    /// whichever comes first.
    ///
    /// # Errors
    ///
    /// A fill returns [`NatsError::JetStream`] when a pull fails. The next pull then waits 100 ms,
    /// twice as long after each further failure up to 5 s, until a batch is delivered. Messages a
    /// batch had already gathered are handed over first, and the failure is then only logged.
    ///
    /// After a pull the server refused, the next one also waits for what the server says of the
    /// consumer, for 1 s at most. The stream yields one closing error and then ends when the
    /// consumer or its stream is gone, when the consumer was deleted and made anew since the
    /// subscription opened it, or when its `max_batch` or `max_expires` now forbids the refused
    /// pull. After that end only a service started anew reads the new consumer. A consumer deleted
    /// and made anew while no pull is open, as while a handler runs, refuses nothing, and the
    /// stream goes on with the new one. Anything else, a leader change and a server restart
    /// among it, leaves the stream reading. A question
    /// nothing answers, as without the right above, is repeated after a later refusal, at most
    /// once in `pull_expires`.
    ///
    /// A `pull_expires` named above the consumer's `max_expires` when the subscription opens is
    /// returned once, and the stream then ends.
    ///
    /// Drive a subscriber through either [`Subscriber::stream`] or `batches`, not both at once:
    /// on `JetStream` each issues its own pull requests, so deliveries would be split between
    /// them.
    ///
    /// # Cancel safety
    ///
    /// A fill that returns `Pending` keeps the messages it collected in the slot, and the next
    /// poll goes on from them. Dropping the returned stream between fills is allowed. On
    /// `JetStream`, dropping it mid-fetch can leave already-fetched, undelivered messages to be
    /// redelivered after the consumer's `ack_wait`.
    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = Self::Error> + Send + '_ {
        match &mut self.kind {
            SubscriberKind::Core(core) => Sides::left(core.batches(size)),
            SubscriberKind::JetStream(js) => {
                let consumer = &js.consumer;
                let client = &js.client;
                let standing = &mut js.standing;
                let rule = js.rule.clone();
                let jetstream = js.jetstream.clone();
                let pulls = match consumer::pull_expires(consumer, js.pull_expires) {
                    Ok(expires) => Sides::left(
                        Pulls::new(
                            move |max, at_most: Option<Duration>| {
                                let wait = at_most.map_or(expires, |at_most| at_most.min(expires));
                                pull::open(consumer, client, max, wait, expires)
                            },
                            jetstream,
                            expires,
                            size,
                            consumer.cached_info(),
                            Question::new(
                                move || ask(consumer, ASK_FOR.min(expires)),
                                standing,
                                consumer.cached_info(),
                            ),
                        )
                        .ruled(rule),
                    ),
                    // Every pull would be refused the same way, so the subscription ends.
                    Err(err) => Sides::right(Refused::new(err)),
                };
                // The in-process arm is a third stream type, so the production one is nested
                // beside it only when the feature brings it.
                #[cfg(feature = "testing")]
                let pulls = Sides::left(pulls);
                Sides::right(pulls)
            }
            #[cfg(feature = "testing")]
            SubscriberKind::InProcessJetStream(consumer) => {
                Sides::right(Sides::right(InProcessPulls::new(consumer, size)))
            }
        }
    }
}
