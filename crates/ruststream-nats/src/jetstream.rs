//! `JetStream` publishing: the [`JetStreamPublish`] policy, its [`JetStreamOptions`] per-message
//! settings, and the live [`JetStreamPublisher`].
//!
//! `JetStream` publishing is a different contract from Core NATS, not a mode of it: the server
//! answers every publish with an acknowledgement, and the message may state what it expects the
//! stream to look like. Both live on this pair, so the Core publisher keeps the fire-and-forget
//! shape the transport actually has.

// Without the `testing` feature a publisher's link has one variant; see `broker.rs`.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::fmt::{Debug, Formatter};
use std::future::{Future, ready};
use std::sync::Arc;

use async_nats::header::{
    NATS_EXPECTED_LAST_MESSAGE_ID, NATS_EXPECTED_LAST_SEQUENCE,
    NATS_EXPECTED_LAST_SUBJECT_SEQUENCE, NATS_EXPECTED_STREAM, NATS_MESSAGE_ID,
};
use async_nats::jetstream::Context;
#[cfg(feature = "testing")]
use async_nats::jetstream::context::{
    PublishError as StreamError, PublishErrorKind as StreamErrorKind,
};
use async_nats::jetstream::message::PublishMessage;
use async_nats::{HeaderName, HeaderValue};
use bytes::BytesMut;
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::{Binding, Bindings};
use ruststream::runtime::{PublishBuilder, PublishSink};
use ruststream::{
    FromFramework, OutgoingMessage, PairError, PublishMessageError, PublishOutcome, PublishPolicy,
    Publisher, Take,
};
#[cfg(feature = "asyncapi")]
use serde::Serialize;

use crate::broker::{ConnectedNatsBroker, Link, NatsConnection};
#[cfg(feature = "testing")]
use crate::convert::Refused;
#[cfg(feature = "testing")]
use crate::convert::headers_to_nats;
use crate::convert::{consumed, nats_parts, refused};
use crate::error::NatsError;
#[cfg(feature = "testing")]
use crate::in_process::{Bus, Origin, PublishMode};
use crate::publisher::NatsPublishPolicy;
#[cfg(feature = "asyncapi")]
use crate::subject::JETSTREAM_EXTENSION;

/// The acknowledgement a `JetStream` stream returns for an accepted publish.
pub use async_nats::jetstream::publish::PublishAck;

/// What one `JetStream` publish states about itself, over and above its subject and payload.
///
/// Every field is optional, and a call carries only what it set. These are protocol fields the
/// server reads, not headers of the application: a deduplication id, and the three expectations
/// that hold an optimistic-concurrency chain together. A `Nats-` header set by name does none of
/// this: it travels in lowercase, which the server does not read.
///
/// A publish that violates an expectation is refused by the stream, and the publish returns
/// [`NatsError::JetStream`]. That is the point of stating one: the writer learns that the stream
/// moved under it instead of appending over someone else's message.
///
/// The fields are public because a test names the value the publish carried, as
/// `tb.out::<Marker>().assert_called_once().with_options(&JetStreamOptions { .. })`.
///
/// A field that is set replaces a header of the same name, in any case, that the message carries:
/// a delivery forwarded with its headers leaves with the stated value alone. A header no setting
/// states travels on as it is.
///
/// # Examples
///
/// ```
/// # #[cfg(all(feature = "testing"))]
/// # mod demo {
/// use std::error::Error;
/// use std::time::Duration;
///
/// use ruststream::testing::TestApp;
/// use ruststream_nats::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "archive.orders")]
/// struct Archived {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Archived)]
/// struct Archive;
///
/// #[subscriber("orders.created")]
/// async fn archive(
///     order: &Order,
///     Out(out): Out<impl Publisher<Options = JetStreamOptions>, Archive>,
/// ) -> HandlerOutcome {
///     let sent = out
///         .message(&Archived { id: order.id })
///         .message_id(format!("order-{}", order.id))
///         .publish()
///         .await;
///     if sent.is_err() {
///         // The order came over Core NATS, so it waits in the service's memory: a process
///         // that exits before the delay is over loses it.
///         return HandlerOutcome::retry_after(Duration::from_secs(5));
///     }
///     HandlerOutcome::ack()
/// }
///
/// pub fn app() -> impl App {
///     RustStream::new(AppInfo::new("archive", "0.1.0")).with_broker(
///         NatsBroker::new("nats://localhost:4222"),
///         |b| {
///             b.include(archive).out(
///                 Archive,
///                 JetStreamPublish::default().expect_stream("ARCHIVE"),
///             )
///         },
///     )
/// }
///
/// pub async fn archives_once_per_order() -> Result<(), Box<dyn Error>> {
///     let tb = TestApp::start(app()).await?;
///
///     tb.broker::<NatsBroker>()
///         .message(&Order { id: 7 })
///         .to("orders.created")
///         .publish()
///         .await?;
///
///     tb.out::<Archive>()
///         .assert_called_once()
///         .with_options(&JetStreamOptions {
///             message_id: Some("order-7".into()),
///             ..JetStreamOptions::default()
///         });
///     tb.shutdown().await?;
///     Ok(())
/// }
/// # }
/// # #[cfg(all(feature = "testing"))]
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// #     demo::archives_once_per_order().await
/// # }
/// # #[cfg(not(all(feature = "testing")))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JetStreamOptions {
    /// The `Nats-Msg-Id` the stream's deduplication window recognises a repeat by.
    pub message_id: Option<String>,
    /// Requires the stream's last sequence to be this at the moment of the publish.
    pub expect_last_sequence: Option<u64>,
    /// Requires the last sequence *on the published subject* to be this.
    pub expect_last_subject_sequence: Option<u64>,
    /// Requires the stream's last `Nats-Msg-Id` to be this.
    pub expect_last_message_id: Option<String>,
    /// What reads the server's answer to this publish.
    pub status: OnStatus,
}

/// What reads the server's answer to a publish, set by
/// [`status`](JetStreamPublishSteps::status).
///
/// It says nothing about the message, so any two are equal: a test compares the options of a
/// recorded publish without naming it.
#[derive(Clone, Default)]
pub struct OnStatus(Option<Arc<ReadStatus>>);

type ReadStatus = dyn Fn(&PublishAck) + Send + Sync;

impl OnStatus {
    /// Hands the answer to `read`.
    pub fn new(read: impl Fn(&PublishAck) + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(read)))
    }
}

impl Debug for OnStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("OnStatus").field(&self.0.is_some()).finish()
    }
}

impl PartialEq for OnStatus {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for OnStatus {}

/// What a setting states for its protocol header. An empty text is a stated value.
enum Stating<'a> {
    Text(&'a str),
    Number(u64),
}

impl JetStreamOptions {
    /// Folds the fields that are set, each with its protocol name. The one place a field meets
    /// its name: what a publish writes and which headers of the message it leaves out both come
    /// from here. A fold, so it compiles to a branch per field.
    fn fold_stated<'a, T>(
        &'a self,
        init: T,
        fold: &mut impl FnMut(T, &'static HeaderName, Stating<'a>) -> T,
    ) -> T {
        let Self {
            message_id,
            expect_last_sequence,
            expect_last_subject_sequence,
            expect_last_message_id,
            status: _,
        } = self;
        let mut acc = init;
        if let Some(id) = message_id {
            acc = fold(acc, &NATS_MESSAGE_ID, Stating::Text(id));
        }
        if let Some(sequence) = *expect_last_sequence {
            let value = Stating::Number(sequence);
            acc = fold(acc, &NATS_EXPECTED_LAST_SEQUENCE, value);
        }
        if let Some(sequence) = *expect_last_subject_sequence {
            let value = Stating::Number(sequence);
            acc = fold(acc, &NATS_EXPECTED_LAST_SUBJECT_SEQUENCE, value);
        }
        if let Some(id) = expect_last_message_id {
            acc = fold(acc, &NATS_EXPECTED_LAST_MESSAGE_ID, Stating::Text(id));
        }
        acc
    }
}

/// What one `JetStream` publish states: the publisher's declaration and the call's settings.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Stated<'a> {
    policy: &'a JetStreamPublish,
    options: Option<&'a JetStreamOptions>,
}

impl<'a> Stated<'a> {
    fn fold<T>(self, init: T, mut fold: impl FnMut(T, &'static HeaderName, Stating<'a>) -> T) -> T {
        let acc = self.policy.fold_stated(init, &mut fold);
        match self.options {
            Some(options) => options.fold_stated(acc, &mut fold),
            None => acc,
        }
    }

    fn is_empty(self) -> bool {
        self.fold(true, |_, _, _| false)
    }

    /// The test for a header the publish writes itself, under this name in any case. The names
    /// are read once, so each header of the message costs their comparison alone.
    pub(crate) fn replaces(self) -> impl Fn(&str) -> bool {
        // One place per field of the two declarations.
        let mut names: [Option<&'static str>; 5] = [None; 5];
        self.fold(0, |at, name, _| {
            names[at] = Some(name.as_ref());
            at + 1
        });
        move |header| {
            names
                .iter()
                .map_while(|name| *name)
                .any(|name| name.eq_ignore_ascii_case(header))
        }
    }

    /// Writes the protocol headers onto one outgoing `JetStream` message.
    pub(crate) fn apply(self, message: PublishMessage) -> PublishMessage {
        self.fold(message, |message, name, value| match value {
            Stating::Text(text) => message.header(name.clone(), text),
            Stating::Number(number) => message.header(name.clone(), HeaderValue::from(number)),
        })
    }
}

/// The per-message `JetStream` settings, as steps on the publish builder.
///
/// A handler body that adjusts one of these names this crate's prelude and bounds its slot
/// `Out<impl Publisher<Options = JetStreamOptions>, Marker>`. That body is tied to `JetStream`,
/// and its signature says so; a body that publishes plainly stays on the framework prelude alone.
///
/// The steps sit on the builder rather than on a publisher of their own, so the publish they
/// finish still travels through the mount site's entry, with the codec and the transforms that
/// entry named.
///
/// # Examples
///
/// ```no_run
/// use ruststream_nats::prelude::*;
/// # use serde::Serialize;
/// #[derive(Serialize, Outgoing)]
/// struct Archived {
///     id: u64,
/// }
///
/// # async fn record(
/// #     archived: &Archived,
/// #     ledger: impl Publisher<Options = JetStreamOptions>,
/// # ) -> Result<(), Box<dyn std::error::Error>> {
/// ledger
///     .message(archived)
///     .to("orders.archived")
///     .message_id(format!("order-{}", archived.id))
///     .expect_last_subject_sequence(41)
///     .publish()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub trait JetStreamPublishSteps {
    /// Tags this message with a deduplication id, so a repeat inside the stream's deduplication
    /// window is stored once.
    #[must_use]
    fn message_id(self, id: impl Into<String>) -> Self;

    /// Requires the stream's last sequence to be `sequence`, or the stream refuses this message.
    #[must_use]
    fn expect_last_sequence(self, sequence: u64) -> Self;

    /// Requires the last sequence on this message's own subject to be `sequence`.
    #[must_use]
    fn expect_last_subject_sequence(self, sequence: u64) -> Self;

    /// Requires the stream's last `Nats-Msg-Id` to be `id`.
    #[must_use]
    fn expect_last_message_id(self, id: impl Into<String>) -> Self;

    /// Hands the server's answer to `read` once the stream has stored this message: the stream it
    /// landed in, its sequence there, and whether the deduplication window recognised it as a
    /// duplicate. A publish the stream rejects fails, and `read` is not called.
    ///
    /// Setting it allocates once per call; a publish without it costs nothing more.
    #[must_use]
    fn status(self, read: impl Fn(&PublishAck) + Send + Sync + 'static) -> Self;
}

/// The bound on the sink's options type is what keeps these steps off a builder over any other
/// publisher, this crate's Core NATS one included.
impl<Sink, Body, Enc, Hdrs, Dest> JetStreamPublishSteps
    for PublishBuilder<Sink, Body, Enc, Hdrs, Dest>
where
    Sink: PublishSink<Options = JetStreamOptions>,
{
    fn message_id(mut self, id: impl Into<String>) -> Self {
        self.options_mut()
            .get_or_insert_with(JetStreamOptions::default)
            .message_id = Some(id.into());
        self
    }

    fn expect_last_sequence(mut self, sequence: u64) -> Self {
        self.options_mut()
            .get_or_insert_with(JetStreamOptions::default)
            .expect_last_sequence = Some(sequence);
        self
    }

    fn expect_last_subject_sequence(mut self, sequence: u64) -> Self {
        self.options_mut()
            .get_or_insert_with(JetStreamOptions::default)
            .expect_last_subject_sequence = Some(sequence);
        self
    }

    fn expect_last_message_id(mut self, id: impl Into<String>) -> Self {
        self.options_mut()
            .get_or_insert_with(JetStreamOptions::default)
            .expect_last_message_id = Some(id.into());
        self
    }

    fn status(mut self, read: impl Fn(&PublishAck) + Send + Sync + 'static) -> Self {
        self.options_mut()
            .get_or_insert_with(JetStreamOptions::default)
            .status = OnStatus::new(read);
        self
    }
}

/// The `JetStream` publish policy: pure declaration, constructible anywhere.
///
/// It carries what belongs to the publisher rather than to a message, which on `JetStream` is one
/// thing: the stream the subject must be served by. A publisher that states
/// `expect_stream("ORDERS")` fails loudly if its subject is routed elsewhere, instead of writing
/// somewhere unintended.
///
/// The sequence and message-id expectations are not here. They belong to one message - an expected
/// last sequence fixed for the life of a publisher can hold for at most one publish - so they are
/// [`JetStreamOptions`] fields, set by the [`JetStreamPublishSteps`] steps at the call site.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_nats::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Payment {
///     order: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "orders.paid")]
/// struct Paid {
///     order: u64,
/// }
///
/// #[subscriber("payments.settled", reply)]
/// async fn record(payment: &Payment) -> Paid {
///     Paid { order: payment.order }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("payments", "0.1.0")).with_broker(
///         NatsBroker::new("nats://localhost:4222"),
///         |b| {
///             // The reply is stored, and a subject the ORDERS stream does not serve is an error.
///             b.include(record)
///                 .out_reply(JetStreamPublish::default().expect_stream("ORDERS"))
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[must_use]
pub struct JetStreamPublish {
    stream: Option<String>,
}

impl JetStreamPublish {
    /// Requires the subject to be served by the named stream. The server rejects the publish
    /// otherwise, so a misrouted subject surfaces as an error rather than a silent write. It
    /// replaces a `Nats-Expected-Stream` header, in any case, that a message carries.
    pub fn expect_stream(mut self, stream: impl Into<String>) -> Self {
        self.stream = Some(stream.into());
        self
    }

    /// The declaration's part of [`JetStreamOptions::fold_stated`].
    fn fold_stated<'a, T>(
        &'a self,
        init: T,
        fold: &mut impl FnMut(T, &'static HeaderName, Stating<'a>) -> T,
    ) -> T {
        let Self { stream } = self;
        match stream {
            Some(stream) => fold(init, &NATS_EXPECTED_STREAM, Stating::Text(stream)),
            None => init,
        }
    }
}

impl PublishPolicy<ConnectedNatsBroker> for JetStreamPublish {
    type Live = JetStreamPublisher;

    fn pair(
        self,
        connected: &ConnectedNatsBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(self.bind(connected)))
    }

    /// The stream this publisher requires, and the subject it requires that stream to serve.
    ///
    /// The `nats` binding has no field for either, so both travel under this crate's extension
    /// key. `channel` is the destination the mount site resolved, and naming it next to the
    /// stream is what makes the requirement readable: a reader sees which subject the stream has
    /// to carry, including where a naming transform decides the address per delivery and the
    /// channel reports none. A publisher that requires no stream has no requirement to state and
    /// contributes nothing.
    ///
    /// There is no reply address here: on a `JetStream` delivery the protocol's reply field is the
    /// acknowledgement inbox, not a request's, so a request is answered over Core NATS and
    /// [`NatsPublish`](crate::NatsPublish) is what reports it.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        self.stream
            .as_deref()
            .map(|stream| JetStreamPublishChannel {
                expected_stream: stream,
                subject: channel,
            })
            .and_then(|body| Binding::extension(JETSTREAM_EXTENSION, &body).ok())
            .map(|binding| Bindings::new().with(binding))
            .unwrap_or_default()
    }
}

/// The stream a publisher requires and the subject it must serve, under this crate's extension
/// key.
#[cfg(feature = "asyncapi")]
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JetStreamPublishChannel<'a> {
    expected_stream: &'a str,
    subject: &'a str,
}

impl NatsPublishPolicy for JetStreamPublish {
    fn bind(self, connected: &ConnectedNatsBroker) -> Self::Live {
        let link = match connected.link() {
            Link::Nats(connection) => JetStreamLink::Nats {
                connection: Arc::clone(connection),
                context: connection.jetstream(),
            },
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => JetStreamLink::InProcess(Arc::clone(bus)),
        };
        JetStreamPublisher { link, policy: self }
    }
}

/// What a `JetStream` publisher speaks over: the connection and its `JetStream` context, or, under
/// the `testing` feature, the in-process transport.
// The size difference exists only with the `testing` feature; boxing the production variant to
// even it out would cost every production publisher an allocation.
#[cfg_attr(feature = "testing", allow(clippy::large_enum_variant))]
#[derive(Clone)]
enum JetStreamLink {
    Nats {
        connection: Arc<NatsConnection>,
        context: Context,
    },
    #[cfg(feature = "testing")]
    InProcess(Arc<Bus>),
}

// A production build holds the connection and the context and nothing else.
#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<JetStreamLink>() == size_of::<(Arc<NatsConnection>, Context)>());

/// The live `JetStream` publisher. Cheap to clone.
///
/// Every publish waits for the stream's acknowledgement, so a rejected message (unknown stream,
/// violated expectation, storage failure) is an error rather than a silent drop. Like the Core
/// publisher it aliases the connection and may outlive it: after the broker shuts down every
/// publish reports [`NatsError::Closed`].
///
/// A service reaches one wherever a mount site names [`JetStreamPublish`]: a reply, an `Out` slot,
/// or a startup hook that publishes outside any delivery.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use std::io;
/// use std::time::Duration;
///
/// use ruststream::runtime::PublishExt;
/// use ruststream_nats::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "confirmations")]
/// struct Confirmation {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "archive.orders")]
/// struct Archived {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "orders.created")]
/// struct Created {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Archived)]
/// struct Archive;
///
/// #[subscriber(JetStreamSubject::new("orders.*", "ORDERS").durable("confirmer"), reply)]
/// async fn confirm(order: &Order) -> Confirmation {
///     Confirmation { id: order.id }
/// }
///
/// #[subscriber(JetStreamSubject::new("orders.*", "ORDERS").durable("archiver"))]
/// async fn archive(
///     order: &Order,
///     Out(out): Out<impl Publisher<Options = JetStreamOptions>, Archive>,
/// ) -> HandlerOutcome {
///     let archived = Archived { id: order.id };
///     if out
///         .message(&archived)
///         .message_id(format!("order-{}", order.id))
///         .publish()
///         .await
///         .is_err()
///     {
///         return HandlerOutcome::retry_after(Duration::from_secs(5));
///     }
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         NatsBroker::new("nats://localhost:4222"),
///         |b| {
///             b.after_startup(
///                 JetStreamPublish::default().expect_stream("ORDERS"),
///                 async move |publisher| -> io::Result<()> {
///                     publisher
///                         .message(&Created { id: 1 })
///                         .status(|stored| {
///                             tracing::info!(stream = %stored.stream, stored.sequence, "seeded");
///                         })
///                         .publish()
///                         .await
///                         .map_err(io::Error::other)?;
///                     Ok(())
///                 },
///             )
///             .include(confirm)
///             .out_reply(JetStreamPublish::default().expect_stream("CONFIRMATIONS"))
///             .include(archive)
///             .out(
///                 Archive,
///                 JetStreamPublish::default().expect_stream("ARCHIVE"),
///             )
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Clone)]
pub struct JetStreamPublisher {
    link: JetStreamLink,
    policy: JetStreamPublish,
}

impl Debug for JetStreamPublisher {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JetStreamPublisher")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl JetStreamPublisher {
    /// Publishes into the stream and waits for its answer.
    async fn store<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&JetStreamOptions>,
    ) -> Result<PublishAck, PublishMessageError<NatsError, OutgoingMessage<'msg, BytesMut>>> {
        let (connection, context) = match &self.link {
            JetStreamLink::Nats {
                connection,
                context,
            } => (connection, context),
            #[cfg(feature = "testing")]
            JetStreamLink::InProcess(bus) => return self.publish_in_process(bus, msg, options),
        };
        // Checked before the send: the context caches a client clone that would happily queue a
        // publish into a drained connection.
        if let Err(error) = connection.live_client(msg.name()) {
            return Err(refused(error, msg));
        }

        let stated = Stated {
            policy: &self.policy,
            options,
        };
        // Two calls, so a publish that states nothing does not look at the header names.
        let (subject, payload, headers) = if stated.is_empty() {
            nats_parts(msg, |_| false)?
        } else {
            nats_parts(msg, stated.replaces())?
        };
        let mut message = PublishMessage::build().payload(payload);
        // The application's headers go on first: `headers` replaces the map, and the protocol
        // fields below are written into it.
        if let Some(headers) = headers {
            message = message.headers(headers);
        }
        message = stated.apply(message);

        context
            .send_publish(subject, message)
            .await
            .map_err(|err| consumed(NatsError::Publish(Box::new(err))))?
            .await
            .map_err(|err| consumed(NatsError::JetStream(Box::new(err))))
    }
}

#[cfg(feature = "testing")]
impl JetStreamPublisher {
    /// The in-process publish: the client's own builder writes the protocol headers, and the
    /// in-process stream reads them off the wire as a server does. What the client refuses before
    /// it takes the message comes back with the refusal, as it does from the client.
    fn publish_in_process<'msg>(
        &self,
        bus: &Bus,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&JetStreamOptions>,
    ) -> Result<PublishAck, Refused<'msg>> {
        if let Err(error) = bus.ensure_live(msg.name()) {
            return Err(refused(error, msg));
        }
        let stated = Stated {
            policy: &self.policy,
            options,
        };
        if let Err(error) = headers_to_nats(msg.headers(), stated.replaces()) {
            return Err(refused(error, msg));
        }
        let (subject, payload, headers) = msg.into_parts();
        let stored = bus
            .publish(
                subject,
                payload.freeze(),
                &headers,
                None,
                PublishMode::JetStream(stated),
                Origin::Connection,
            )
            .map_err(consumed)?
            .ok_or_else(|| {
                consumed(NatsError::JetStream(Box::new(StreamError::new(
                    StreamErrorKind::StreamNotFound,
                ))))
            })?;
        Ok(PublishAck {
            stream: stored.stream,
            sequence: stored.sequence,
            duplicate: stored.duplicate,
            ..PublishAck::default()
        })
    }
}

impl Publisher for JetStreamPublisher {
    /// The same answer the Core publisher gives: a `JetStream` publish carries a `Bytes` the
    /// client keeps.
    type Payload = Take;

    type Error = NatsError;
    type Options = JetStreamOptions;

    /// # Cancel safety
    ///
    /// Not cancel-safe: dropping the future after the message is on the wire abandons the
    /// stream's answer, leaving the publish in an indeterminate state.
    ///
    /// # Errors
    ///
    /// Returns [`NatsError::Closed`] when the broker has shut down, [`NatsError::Publish`] when
    /// the message cannot be sent, and [`NatsError::JetStream`] when the stream rejects it (no
    /// such stream, or an expectation did not hold). A refusal raised before the client takes the
    /// message (a shut-down broker, a header with no NATS form) hands the message back in the
    /// error; once the client has the payload, it keeps it.
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Take> {
        let answer = self.store(msg, options).await?;
        if let Some(read) = options.and_then(|options| options.status.0.as_ref()) {
            read(&answer);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{JetStreamOptions, JetStreamPublish, OnStatus, Stated};

    #[test]
    fn an_empty_stated_value_is_stated_under_its_name_in_any_case() {
        let policy = JetStreamPublish::default().expect_stream("");
        let options = JetStreamOptions {
            expect_last_message_id: Some(String::new()),
            ..JetStreamOptions::default()
        };
        let stated = Stated {
            policy: &policy,
            options: Some(&options),
        };
        let replaces = stated.replaces();
        assert!(replaces("nats-expected-stream"));
        assert!(replaces("NATS-EXPECTED-LAST-MSG-ID"));
        assert!(!replaces("nats-msg-id"));
    }

    #[test]
    fn options_compare_by_what_they_say_about_the_message() {
        let named = JetStreamOptions {
            message_id: Some("order-7".into()),
            ..JetStreamOptions::default()
        };
        let asking = JetStreamOptions {
            status: OnStatus::new(|_| {}),
            ..named.clone()
        };
        assert_eq!(asking, named);
        assert_ne!(asking, JetStreamOptions::default());
    }
}
