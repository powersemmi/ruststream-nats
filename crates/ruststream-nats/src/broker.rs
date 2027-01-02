//! The broker ladder: [`NatsBroker`] -> [`ConnectedNatsBroker`] -> [`ClosedNatsBroker`].
//!
//! Construction is synchronous and I/O-free; the connection is dialled by the consuming
//! [`Broker::connect`], and the connected form is the only value carrying a publish or subscribe
//! surface. [`ConnectedBroker::shutdown`] consumes it in turn and returns the terminal witness.

// Without the `testing` feature a connection link has one variant, so a `match` on it has a
// single arm; the matches stay so that the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::fmt::{Debug, Formatter};
use std::future::Future;
#[cfg(feature = "testing")]
use std::future::ready;
use std::panic::resume_unwind;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::time::Duration;

use async_nats::client::{DrainError, FlushErrorKind};
use async_nats::connection::State;
use async_nats::jetstream;
use async_nats::{Client, ConnectOptions, RequestErrorKind};
use bytes::Bytes;
#[cfg(feature = "testing")]
use ruststream::testing::{Coordinator, InProcess, TestableBroker};
use ruststream::{
    AddressedCopies, Broker, ConnectedBroker, DefaultPublish, DescribeServer, RetryDeclaration,
    ServerSpec, Subscribe,
};
#[cfg(feature = "testing")]
use ruststream::{OutgoingMessage, RawMessage};
use tokio::runtime::Handle;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

use crate::consumer::{self, NamedSettings};
#[cfg(feature = "testing")]
use crate::in_process::{self, Bus, Origin, PublishMode, RouteBook};
use crate::{
    error::NatsError,
    publisher::{NatsPublish, NatsPublishPolicy},
    spent::{Letter, Rule},
    subject::{CoreSubject, NatsSubscription, SubscriptionPlan},
    subscriber::NatsSubscriber,
};

/// The live connection, shared by the connected broker and every publisher paired off it.
pub(crate) struct NatsConnection {
    client: Client,
    closed: AtomicBool,
    /// The runtime the broker connected on, where the tasks the client starts on the broker's
    /// behalf (a consumer's pull loop, a `JetStream` context's acknowledgement task) run whichever
    /// thread asks for them.
    ///
    /// Why optional: a client adopted through `from_client` may be handed over outside any
    /// runtime, and then the caller's runtime is the only one there is.
    runtime: Option<Handle>,
    /// The dead letters under way, which a stop waits for.
    letters: TaskTracker,
}

impl Debug for NatsConnection {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsConnection")
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl NatsConnection {
    fn new(client: Client, runtime: Option<Handle>) -> Arc<Self> {
        Arc::new(Self {
            client,
            closed: AtomicBool::new(false),
            runtime,
            letters: TaskTracker::new(),
        })
    }

    /// A place among the dead letters a stop waits for, `None` once the broker has shut down.
    pub(crate) fn admit_letter(&self) -> Option<TaskTrackerToken> {
        // Counted before the flag is read: a stop sets the flag and then reads the count, so it
        // waits for this letter or the letter sees the flag. The fences keep that order between
        // the two threads.
        let place = self.letters.token();
        fence(Ordering::SeqCst);
        (!self.closed.load(Ordering::Acquire)).then_some(place)
    }

    /// Runs the sending of a dead letter, which holds its `place` until it ends, on the runtime
    /// the broker connected on: the thread of the handler that asked for it may end first.
    pub(crate) fn spawn_letter(
        &self,
        place: TaskTrackerToken,
        letter: impl Future<Output = ()> + Send + 'static,
    ) {
        let letter = async move {
            letter.await;
            drop(place);
        };
        match &self.runtime {
            Some(runtime) => runtime.spawn(letter),
            None => tokio::spawn(letter),
        };
    }

    /// A `JetStream` context on this connection. The context starts its acknowledgement task as
    /// it is built, so it is built inside the runtime the broker connected on.
    pub(crate) fn jetstream(&self) -> jetstream::Context {
        let _entered = self.runtime.as_ref().map(Handle::enter);
        jetstream::new(self.client.clone())
    }

    /// Runs `work` on the runtime the broker connected on, so a task the client spawns inside it
    /// lands there and not on the caller's runtime.
    ///
    /// # Errors
    ///
    /// Returns [`NatsError::JetStream`] when that runtime is shutting down and drops the work.
    async fn on_runtime<Output: Send + 'static>(
        &self,
        work: impl Future<Output = Output> + Send + 'static,
    ) -> Result<Output, NatsError> {
        let Some(runtime) = &self.runtime else {
            return Ok(work.await);
        };
        runtime.spawn(work).await.map_err(|err| {
            if err.is_panic() {
                resume_unwind(err.into_panic());
            }
            NatsError::JetStream(Box::new(err))
        })
    }

    /// The client, or [`NatsError::Closed`] once the broker has shut down.
    ///
    /// Why this stays a runtime check: publishers paired before the shutdown alias the connection
    /// and outlive it, and the typed ladder can only rule out misuse through the owner's handle.
    pub(crate) fn live_client(&self, subject: &str) -> Result<&Client, NatsError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(NatsError::Closed {
                subject: subject.to_owned(),
            });
        }
        Ok(&self.client)
    }

    pub(crate) const fn client(&self) -> &Client {
        &self.client
    }
}

/// What a connected broker and every handle paired off it speak over: the live connection, or,
/// under the `testing` feature, the in-process transport the test harness connected instead.
///
/// Without the feature there is one variant, so the type is the connection handle itself and
/// every `match` on it is irrefutable: a production build carries no second transport and no
/// branch to it.
#[derive(Debug, Clone)]
pub(crate) enum Link {
    Nats(Arc<NatsConnection>),
    #[cfg(feature = "testing")]
    InProcess(Arc<Bus>),
}

// The zero-cost promise of the in-process mode, held by the compiler: a build without it gives the
// link exactly the size of the connection handle it wraps, and the connected broker nothing more.
#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<Link>() == size_of::<Arc<NatsConnection>>());
#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<ConnectedNatsBroker>() == size_of::<Arc<NatsConnection>>());

/// A NATS broker: configuration captured, no I/O performed yet.
///
/// [`new`](Self::new) is synchronous and records only the server address, so a NATS service is
/// assembled with the synchronous `#[ruststream::app]` builder like any other broker. The runtime
/// calls [`Broker::connect`] once at startup, which consumes this value and yields the
/// [`ConnectedNatsBroker`] witness: subscriptions and publishers exist only from there, so "not
/// connected" is not representable.
///
/// Authentication, TLS, and other client tuning ride an
/// [`async_nats::ConnectOptions`](ConnectOptions) attached with [`with_options`](Self::with_options);
/// building the options performs no I/O either.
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
/// #[subscriber("orders.created")]
/// async fn handle(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "accepted");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         NatsBroker::new("nats://nats-1:4222,nats://nats-2:4222"),
///         |b| b.include(handle),
///     )
/// }
/// # }
/// # fn main() {}
/// ```
///
/// A test runs the app `main` runs. With the `testing` feature, `TestApp::start` connects this
/// broker in process, with no `nats-server`, and the test addresses it by its production type:
///
/// ```
/// # #[cfg(feature = "testing")]
/// # mod demo {
/// use std::error::Error;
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
/// #[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
/// #[outgoing(name = "confirmations")]
/// struct Confirmation {
///     id: u64,
/// }
///
/// #[subscriber("orders.created", reply)]
/// async fn confirm(order: &Order) -> Confirmation {
///     Confirmation { id: order.id }
/// }
///
/// /// The app `main` runs.
/// pub fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .with_broker(NatsBroker::new("nats://localhost:4222"), |b| {
///             b.include(confirm).out_reply(Publish)
///         })
/// }
///
/// pub async fn confirms_an_order() -> Result<(), Box<dyn Error>> {
///     let tb = TestApp::start(app()).await?;
///
///     // The publish returns once the handler it woke has settled.
///     tb.broker::<NatsBroker>()
///         .message(&Order { id: 1 })
///         .to("orders.created")
///         .publish()
///         .await?;
///
///     tb.broker::<NatsBroker>()
///         .published::<Confirmation>("confirmations")
///         .assert_called_once()
///         .with(&Confirmation { id: 1 });
///     tb.shutdown().await?;
///     Ok(())
/// }
/// # }
/// # #[cfg(feature = "testing")]
/// # #[tokio::main(flavor = "multi_thread", worker_threads = 2)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// #     demo::confirms_an_order().await
/// # }
/// # #[cfg(not(feature = "testing"))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone)]
#[must_use]
pub struct NatsBroker {
    addrs: String,
    options: ConnectOptions,
}

impl NatsBroker {
    /// Records the server address (`nats://host:port`, or a comma-separated list). No I/O.
    pub fn new(addrs: impl Into<String>) -> Self {
        Self {
            addrs: addrs.into(),
            options: ConnectOptions::default(),
        }
    }

    /// Sets the `async-nats` connection options used when [`Broker::connect`] dials the server:
    /// credentials, TLS, ping interval, reconnect behaviour.
    ///
    /// # Examples
    ///
    /// ```
    /// # mod demo {
    /// use async_nats::ConnectOptions;
    /// use ruststream_nats::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("orders.created")]
    /// async fn handle(order: &Order) -> HandlerOutcome {
    ///     tracing::info!(order.id, "accepted");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let broker = NatsBroker::new("tls://nats.internal:4222").with_options(
    ///         ConnectOptions::with_user_and_password("orders".into(), "secret".into())
    ///             .require_tls(true),
    ///     );
    ///     RustStream::new(AppInfo::new("orders", "0.1.0"))
    ///         .with_broker(broker, |b| b.include(handle))
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn with_options(mut self, options: ConnectOptions) -> Self {
        self.options = options;
        self
    }

    /// The configured server address.
    #[must_use]
    pub fn addrs(&self) -> &str {
        &self.addrs
    }
}

impl Broker for NatsBroker {
    type Error = NatsError;
    type Connected = ConnectedNatsBroker;

    async fn connect(self) -> Result<Self::Connected, Self::Error> {
        #[cfg(feature = "testing")]
        let routes = RouteBook::new(in_process::settings(&self.options)?.no_echo);
        let client = self
            .options
            .connect(self.addrs.as_str())
            .await
            .map_err(|err| NatsError::Connect(Box::new(err)))?;
        Ok(ConnectedNatsBroker {
            link: Link::Nats(NatsConnection::new(client, Some(Handle::current()))),
            #[cfg(feature = "testing")]
            routes,
        })
    }
}

/// The in-process mode: the connected form a test runs the production app against, carrying the
/// in-process transport in place of the connection.
///
/// The addresses are parsed as `connect` parses them, so a broker a service could not connect is
/// not one a test can connect either, and the connection options that decide what the server
/// delivers (`no_echo`, the inbox prefix) are the ones [`with_options`](NatsBroker::with_options)
/// set.
#[cfg(feature = "testing")]
impl InProcess for NatsBroker {
    fn connect_in_process(self) -> impl Future<Output = Result<Self::Connected, Self::Error>> {
        ready(
            in_process::connect(&self.addrs, &self.options).map(|bus| ConnectedNatsBroker {
                routes: RouteBook::new(bus.no_echo()),
                link: Link::InProcess(bus),
            }),
        )
    }
}

#[cfg(feature = "testing")]
ruststream::register_testable_broker!(NatsBroker);

/// `DescribeServer` reports the host and port of every configured address, which is what the
/// `AsyncAPI` document records for the service. The live coordinates the server reports once
/// connected are on [`ConnectedNatsBroker`].
///
/// Credentials are not part of a coordinate. `addrs` goes to the client as written, and the client
/// accepts `nats://user:password@host` and `nats://token@host`, but the generated document is
/// published and shared, so what a URL carries to authenticate the connection stops here. The
/// framework's [`ServerSpec::host_from_url`] does the cutting, once per configured address.
impl DescribeServer for NatsBroker {
    fn describe_server(&self) -> ServerSpec {
        let hosts = self
            .addrs
            .split(',')
            .map(|addr| ServerSpec::host_from_url(addr.trim()))
            .filter(|host| !host.is_empty())
            .collect::<Vec<_>>()
            .join(",");
        ServerSpec::new(hosts, "nats")
    }
}

/// The typed witness that [`Broker::connect`] succeeded: holds the live connection.
///
/// Everything connection-bound hangs off this value: subscriptions ([`Subscribe`],
/// [`CoreSubject`]) and publishers ([`publisher`](Self::publisher)).
/// [`ConnectedBroker::shutdown`] consumes it, so a publish or subscribe after shutdown is a
/// compile error for the owner of the handle.
#[derive(Debug)]
pub struct ConnectedNatsBroker {
    link: Link,
    /// The subscriptions this broker opened, which the test harness asks its routing of.
    #[cfg(feature = "testing")]
    routes: RouteBook,
}

impl ConnectedNatsBroker {
    /// Adopts an already-connected `async-nats` client as the connected form.
    ///
    /// The escape hatch for a client built outside the framework (a shared client, or an
    /// authentication flow `ConnectOptions` cannot express). Prefer
    /// [`NatsBroker::with_options`] where it fits: only the plain [`NatsBroker`] slots into the
    /// synchronous app builder.
    ///
    /// The broker's own tasks run on the runtime this is called on, when there is one.
    #[must_use]
    pub fn from_client(client: Client) -> Self {
        Self {
            link: Link::Nats(NatsConnection::new(client, Handle::try_current().ok())),
            #[cfg(feature = "testing")]
            routes: RouteBook::new(false),
        }
    }

    /// A live publisher for `policy`.
    ///
    /// [`NatsPublish`] pairs into the Core NATS publisher, and [`NatsRequest`](crate::NatsRequest)
    /// into the one that also sends requests;
    /// [`JetStreamPublish`](crate::JetStreamPublish) pairs into the `JetStream` publisher, which
    /// awaits the stream's publish acknowledgement. All are cheap to build and cheap to clone.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::error::Error;
    ///
    /// use ruststream::runtime::PublishExt;
    /// use ruststream::{Broker, ConnectedBroker, Outgoing};
    /// use ruststream_nats::{JetStreamPublish, JetStreamPublishSteps, NatsBroker};
    /// use serde::Serialize;
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "orders.created")]
    /// struct Created {
    ///     id: u64,
    /// }
    ///
    /// // A one-off backfill: replay one order into the stream, outside any service.
    /// # async fn run() -> Result<(), Box<dyn Error>> {
    /// let connected = NatsBroker::new("nats://localhost:4222").connect().await?;
    /// let orders = connected.publisher(JetStreamPublish::default().expect_stream("ORDERS"));
    /// orders
    ///     .message(&Created { id: 7 })
    ///     .status(|stored| tracing::info!(stream = %stored.stream, stored.sequence, "replayed"))
    ///     .publish()
    ///     .await?;
    /// connected.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn publisher<P: NatsPublishPolicy>(&self, policy: P) -> P::Live {
        policy.bind(self)
    }

    /// A clone of the underlying `async-nats` client, for operations this crate does not wrap.
    ///
    /// # Panics
    ///
    /// Panics on a broker the test harness connected in process (the `testing` feature's
    /// `connect_in_process`): that broker has no client, and what a test does through one is
    /// outside the in-process transport.
    #[must_use]
    pub fn client(&self) -> Client {
        self.connection().client().clone()
    }

    /// The live connection.
    ///
    /// Why this can panic: under the `testing` feature the same connected type carries the
    /// in-process transport, which has no client to hand out; without the feature the match is
    /// irrefutable.
    fn connection(&self) -> &Arc<NatsConnection> {
        match &self.link {
            Link::Nats(connection) => connection,
            #[cfg(feature = "testing")]
            Link::InProcess(_) => panic!(
                "a broker connected in process has no async-nats client: `client` and \
                 `jetstream` are for a broker connected with `connect`"
            ),
        }
    }

    /// The coordinates the server announced on this connection, which may differ from the
    /// configured address (a cluster route, a discovered peer), together with the version of the
    /// NATS client protocol it speaks.
    ///
    /// The protocol version is a fact of the live connection, so it is here rather than on
    /// [`NatsBroker::describe_server`], which answers before anything is dialled and is what the
    /// generated `AsyncAPI` document takes its server from.
    #[must_use]
    pub fn server_spec(&self) -> ServerSpec {
        let connection = match &self.link {
            Link::Nats(connection) => connection,
            #[cfg(feature = "testing")]
            Link::InProcess(_) => return ServerSpec::in_process("nats"),
        };
        let info = connection.client().server_info();
        ServerSpec::new(format!("{}:{}", info.host, info.port), "nats")
            .protocol_version(info.proto.to_string())
    }

    /// A `JetStream` context on this connection, for stream and consumer administration
    /// (creating the stream a consumer reads, purging it, deleting it on teardown).
    ///
    /// # Panics
    ///
    /// Panics on a broker connected in process, as [`client`](Self::client) does.
    #[must_use]
    pub fn jetstream(&self) -> jetstream::Context {
        self.connection().jetstream()
    }

    /// What every handle paired off this broker speaks over.
    pub(crate) const fn link(&self) -> &Link {
        &self.link
    }

    /// Opens the subscription `source` describes: a Core subscription for [`CoreSubject`], a pull
    /// consumer for [`JetStreamSubject`](crate::JetStreamSubject).
    ///
    /// # Errors
    ///
    /// Returns [`NatsError::InvalidOptions`] when the subject is empty, [`NatsError::Subscribe`]
    /// when the broker rejects a Core subscription, or [`NatsError::JetStream`] when the
    /// `JetStream` stream or consumer cannot be resolved.
    pub async fn subscribe_with<S: NatsSubscription>(
        &self,
        source: S,
    ) -> Result<NatsSubscriber, NatsError> {
        source.ensure_subject()?;
        #[cfg(feature = "testing")]
        if let Link::InProcess(bus) = &self.link {
            return in_process::subscribe(bus, &self.routes, &source);
        }
        #[cfg(feature = "testing")]
        let route = in_process::route(&source);
        let subscriber = self.subscribe_live(source).await?;
        #[cfg(feature = "testing")]
        if let Some(route) = route {
            self.routes.record(route);
        }
        Ok(subscriber)
    }

    async fn subscribe_live<S: NatsSubscription>(
        &self,
        source: S,
    ) -> Result<NatsSubscriber, NatsError> {
        let subject = source.subject();
        match source.plan() {
            SubscriptionPlan::Core {
                queue_group,
                batch_wait,
            } => self.subscribe_core(subject, queue_group, batch_wait).await,
            SubscriptionPlan::JetStream {
                stream,
                consumer,
                pull_expires,
                retry,
            } => {
                self.subscribe_jetstream(subject, stream, consumer, pull_expires, retry)
                    .await
            }
        }
    }

    async fn subscribe_core(
        &self,
        subject: &str,
        queue_group: Option<&str>,
        batch_wait: Duration,
    ) -> Result<NatsSubscriber, NatsError> {
        let client = self.connection().live_client(subject)?;
        let subject = subject.to_owned();
        let inner = if let Some(queue) = queue_group {
            client
                .queue_subscribe(subject.clone(), queue.to_owned())
                .await
                .map_err(|err| NatsError::Subscribe(Box::new(err)))?
        } else {
            client
                .subscribe(subject.clone())
                .await
                .map_err(|err| NatsError::Subscribe(Box::new(err)))?
        };
        // Core `SUB` is only queued for the client's connection task, so a flush writes it before
        // startup goes on. A flush waits for the write, not for the server: a producer on another
        // connection can still publish before the server has registered the subscription. The
        // JetStream path needs none, its consumer creation is already a request/reply.
        client
            .flush()
            .await
            .map_err(|err| NatsError::Subscribe(Box::new(err)))?;
        Ok(NatsSubscriber::from_core(subject, inner, batch_wait))
    }

    async fn subscribe_jetstream(
        &self,
        subject: &str,
        stream_name: &str,
        named: NamedSettings<'_>,
        pull_expires: Option<Duration>,
        retry: &RetryDeclaration,
    ) -> Result<NatsSubscriber, NatsError> {
        let connection = self.connection();
        connection.live_client(subject)?;
        let ctx = connection.jetstream();
        let stream = ctx
            .get_stream(stream_name)
            .await
            .map_err(|err| NatsError::JetStream(Box::new(err)))?;

        let consumer = consumer::open(&ctx, &stream, stream_name, named).await?;
        // What `open` returned carries the consumer's configuration, so the server's limit takes
        // no request of its own.
        let info = consumer.cached_info();
        let letter = match retry.dead_letter() {
            Some(destination) => {
                Some(Letter::open(&ctx, Arc::clone(connection), destination, &info.config).await)
            }
            None => None,
        };
        let rule = Rule::new(subject, &info.name, retry, info.config.max_deliver, letter);
        // The stream spawns the consumer's pull loop as it opens.
        let pulling = consumer.clone();
        let messages = connection
            .on_runtime(async move { pulling.messages().await })
            .await?
            .map_err(|err| NatsError::JetStream(Box::new(err)))?;

        Ok(NatsSubscriber::from_jetstream(
            subject.to_owned(),
            stream_name.to_owned(),
            messages,
            consumer,
            pull_expires,
            ctx,
            rule,
        ))
    }
}

impl ConnectedBroker for ConnectedNatsBroker {
    type Error = NatsError;
    type Closed = ClosedNatsBroker;

    async fn shutdown(self) -> Result<Self::Closed, Self::Error> {
        let connection = match self.link {
            Link::Nats(connection) => connection,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                let (messages_sent, messages_received) = bus.close();
                return Ok(ClosedNatsBroker {
                    messages_sent,
                    messages_received,
                    connects: 1,
                });
            }
        };
        let client = connection.client();
        let stats = client.statistics();
        let connects = stats.connects.load(Ordering::Relaxed);
        // The client's own patience with a server that does not answer. A timeout past the end of
        // the clock is a client without one.
        let now = Instant::now();
        let deadline = client
            .timeout()
            .and_then(|patience| now.checked_add(patience))
            .unwrap_or(now + STOP_BOUND);

        // The dead letters under way publish and acknowledge through this connection. They get
        // half of the stop's time at most: a dead stream that never confirms must not leave the
        // flush, which carries what every other subscription wrote, with none.
        let letters_by = now + (deadline - now) / 2;
        connection.letters.close();
        // What is left is counted below, after the flag.
        let _ = timeout_at(letters_by, connection.letters.wait()).await;
        // Marked closed before the flush: a publisher aliasing the connection must not slip a
        // message into a connection that is already going away.
        connection.closed.store(true, Ordering::Release);
        // Pairs with the fence in `admit_letter`.
        fence(Ordering::SeqCst);
        // Why a second wait: a settlement may have been given its place after the first wait ended
        // and before the flag was set.
        let unsent = match timeout_at(letters_by, connection.letters.wait()).await {
            Ok(()) => 0,
            Err(_) => connection.letters.len(),
        };

        // A publish and an acknowledgement are only queued for the client's connection task, so
        // a process that ends now takes them with it. A flush returns once they are written, and
        // never while the client is disconnected.
        let written = match timeout_at(deadline, client.flush()).await {
            Ok(flushed) => flushed.map_err(|err| NatsError::Shutdown(Box::new(err))),
            Err(elapsed) => Err(NatsError::Shutdown(Box::new(elapsed))),
        };
        // Read before the confirmation, so the counters leave its own request and answer out.
        let messages_sent = stats.out_messages.load(Ordering::Relaxed);
        let messages_received = stats.in_messages.load(Ordering::Relaxed);
        // A tenth of the time left is held back, so a silent server leaves the close its share.
        let left = deadline.saturating_duration_since(Instant::now());
        let unanswered = written.is_ok() && !confirm_received(client, deadline - left / 10).await;
        // Read right after the wait: no answer and no server means nothing says what arrived.
        let lost = unanswered && client.connection_state() != State::Connected;
        // A flush succeeds on the connection a reconnect opens, whatever the broken one dropped.
        // The first connect of a client that retries it in the background had none before it.
        let reconnected = stats.connects.load(Ordering::Relaxed) > connects.max(1);
        // Queued after the round trip, since the drain ends the connection task without waiting
        // for the server.
        let drained = timeout_at(deadline, close(client)).await;
        if unsent > 0 {
            return Err(NatsError::Shutdown(
                format!(
                    "{unsent} dead letter(s) were not confirmed when the stop gave up, so their \
                     originals are not acknowledged"
                )
                .into(),
            ));
        }
        written?;
        if reconnected {
            return Err(NatsError::Shutdown(
                "the client reconnected during the stop, so the last messages may be lost".into(),
            ));
        }
        if lost {
            return Err(NatsError::Shutdown(
                "the connection broke during the stop and did not come back, so the last messages \
                 may be lost"
                    .into(),
            ));
        }
        drained
            .map_err(|elapsed| NatsError::Shutdown(Box::new(elapsed)))?
            .map_err(|err| NatsError::Shutdown(Box::new(err)))?;
        Ok(ClosedNatsBroker {
            messages_sent,
            messages_received,
            connects: stats.connects.load(Ordering::Relaxed),
        })
    }
}

/// How long a stop waits for a client that was given no request timeout.
pub(crate) const STOP_BOUND: Duration = Duration::from_secs(10);

/// How long a healthy server is given to answer a confirmation.
const CONFIRM_BOUND: Duration = Duration::from_secs(3);

/// The subject a confirmation is asked on. Every server answers it, with the account's `JetStream`
/// summary or with "no responders" where there is no `JetStream`, and no service is bothered by it.
/// An account that may not publish it gets no answer: the server logs a permissions violation at
/// every stop, and the confirmation takes its whole bound.
const CONFIRM_SUBJECT: &str = "$JS.API.INFO";

/// Waits for the server to have what was written before this call. A server reads one connection
/// in order, so an answer to a later request is that proof. Waits at most [`CONFIRM_BOUND`], and
/// never past `deadline`. Returns whether the server answered.
async fn confirm_received(client: &Client, deadline: Instant) -> bool {
    let deadline = deadline.min(Instant::now() + CONFIRM_BOUND);
    // Why not the write alone: a socket closed with incoming data under way answers with RST, and
    // what was sent is lost.
    let reason = match timeout_at(deadline, client.request(CONFIRM_SUBJECT, Bytes::new())).await {
        Ok(Ok(_)) => return true,
        Ok(Err(err)) if err.kind() == RequestErrorKind::NoResponders => return true,
        Ok(Err(err)) => err.to_string(),
        Err(elapsed) => elapsed.to_string(),
    };
    // No error by itself: an account that may not publish the subject gets no answer from a healthy
    // server either.
    tracing::warn!(
        subject = CONFIRM_SUBJECT,
        %reason,
        "the server did not confirm the last messages sent before the stop"
    );
    false
}

/// How long the close first waits for one of its flushes before it sends another.
const FLUSH_PATIENCE: Duration = Duration::from_millis(1);

/// The longest wait between those flushes, so a disconnected client queues few of them.
const FLUSH_PATIENCE_CAP: Duration = Duration::from_millis(100);

/// Drains the client and returns once it takes nothing more.
async fn close(client: &Client) -> Result<(), DrainError> {
    client.drain().await?;
    // A drain is only queued, and until the connection task drops its command queue a publish or
    // an acknowledgement is taken and then lost. A flush waits for the task. It fails with
    // `FlushError` when the task dropped it unserved while the queue still takes commands, and
    // with `SendError` only once the queue is gone for good. A flush that races that moment can
    // stay in the dropped queue and never be answered, so each one is waited for a bounded time.
    let mut patience = FLUSH_PATIENCE;
    loop {
        match timeout(patience, client.flush()).await {
            Ok(Err(err)) if err.kind() == FlushErrorKind::SendError => return Ok(()),
            Ok(_) => {}
            Err(_) => patience = (patience * 2).min(FLUSH_PATIENCE_CAP),
        }
    }
}

// By-subject subscription capability: the runtime's default `Name` source resolves through this
// for the common Core-subject case.
impl Subscribe for ConnectedNatsBroker {
    type Subscriber = NatsSubscriber;

    /// A NATS subject is subscribed to and published to under one name, so a bare
    /// `#[subscriber("orders.created")]` is a destination a copy of a delivery reaches: the
    /// framework publishes a deferred retry back to the name itself and the mount site owes
    /// nothing.
    ///
    /// A pattern is the exception, and it is not reachable from here: the by-name form takes one
    /// subject, and `CoreWildcard::new("orders.*")` is the descriptor that reads many.
    type Copies = AddressedCopies;

    async fn subscribe(&self, name: &str) -> Result<Self::Subscriber, Self::Error> {
        self.subscribe_with(CoreSubject::new(name)).await
    }
}

impl DefaultPublish for ConnectedNatsBroker {
    type Policy = NatsPublish;
}

/// The harness's view of the broker: the in-process transport it injects into and reads back,
/// the coordinator it counts in-flight deliveries with, and the routing of every subscription
/// this broker opened, in process or live (see [`routes`](TestableBroker::routes)).
///
/// # Panics
///
/// `inject` and `published` panic on a broker connected with `connect`: the harness drives only
/// the connection `connect_in_process` produced, and a live connection has no log to read and no
/// synchronous way to take a message.
#[cfg(feature = "testing")]
impl TestableBroker for ConnectedNatsBroker {
    fn install_coordinator(&self, coordinator: Coordinator) {
        if let Link::InProcess(bus) = &self.link {
            bus.install(coordinator);
        }
    }

    fn inject(&self, message: OutgoingMessage<'_>) {
        let bus = self.bus("inject");
        // An external producer: another connection, so `no_echo` does not hold it back.
        if let Err(err) = bus.publish(
            message.name(),
            Bytes::copy_from_slice(message.payload()),
            message.headers(),
            None,
            PublishMode::Core,
            Origin::External,
        ) {
            panic!(
                "the injected message to {:?} is not one the server takes: {err}",
                message.name()
            );
        }
    }

    fn published(&self, name: &str) -> Vec<RawMessage> {
        self.bus("published").published(name)
    }

    /// NATS routing, answered from the subscriptions this broker opened: every Core subscription
    /// whose subject matches, one member of a queue group, and the consumers of the stream that
    /// stores the subject under their filter. See the crate's testing overview for the rules.
    fn routes(&self, destination: &str, subscriptions: &[&str]) -> Vec<usize> {
        self.routes.routes(destination, subscriptions)
    }
}

#[cfg(feature = "testing")]
impl ConnectedNatsBroker {
    /// The in-process transport, which is all the harness drives.
    fn bus(&self, what: &str) -> &Arc<Bus> {
        match &self.link {
            Link::InProcess(bus) => bus,
            Link::Nats(_) => panic!(
                "TestableBroker::{what} reached a broker connected with `connect`; the harness \
                 drives the connection `connect_in_process` produces"
            ),
        }
    }
}

/// The terminal witness returned by shutting down a [`ConnectedNatsBroker`].
///
/// It has no publish or subscribe surface; it carries the drained connection's counters as plain
/// data, for a shutdown log line or a teardown assertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedNatsBroker {
    messages_sent: u64,
    messages_received: u64,
    connects: u64,
}

impl ClosedNatsBroker {
    /// How many messages the connection published over its lifetime.
    #[must_use]
    pub const fn messages_sent(&self) -> u64 {
        self.messages_sent
    }

    /// How many messages the connection received over its lifetime.
    #[must_use]
    pub const fn messages_received(&self) -> u64 {
        self.messages_received
    }

    /// How many times the connection was established, counting reconnects.
    #[must_use]
    pub const fn connects(&self) -> u64 {
        self.connects
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // `new` records the address without connecting: no server is needed to build the broker or to
    // describe it, which is what lets it slot into the synchronous app builder.
    #[test]
    fn new_performs_no_io_and_describes_the_configured_address() {
        let broker = NatsBroker::new("nats://127.0.0.1:4222");
        let spec = broker.describe_server();
        assert_eq!(spec.protocol, "nats");
        assert_eq!(spec.host.as_deref(), Some("127.0.0.1:4222"));
    }

    #[test]
    fn the_host_survives_every_address_shape_the_client_accepts() {
        for (addr, expected) in [
            ("nats://127.0.0.1:4222", "127.0.0.1:4222"),
            ("tls://nats.example.com:4222", "nats.example.com:4222"),
            // A bare address, which the client also takes.
            ("nats.example.com:4222", "nats.example.com:4222"),
            ("nats://nats.example.com", "nats.example.com"),
            // The document a service generates is meant to be published, so an address that
            // authenticates the connection must not describe the server it reaches. User and
            // password.
            (
                "nats://alice:s3cret@nats.example.com:4222",
                "nats.example.com:4222",
            ),
            // A token: no colon and no user name, so a parse looking for `user:pass` misses it.
            (
                "nats://s3cret-token@nats.example.com:4222",
                "nats.example.com:4222",
            ),
            // A password may contain the separator, so inside the authority the last `@` wins.
            (
                "nats://alice:p@ss@nats.example.com:4222",
                "nats.example.com:4222",
            ),
            // The authority ends before the path or the query, so an `@` past it separates
            // nothing. Cutting on `@` first would report a host of `b`.
            ("nats://nats.example.com:4222/a@b", "nats.example.com:4222"),
            (
                "nats://nats.example.com:4222/?token=a@b",
                "nats.example.com:4222",
            ),
            ("nats://nats.example.com:4222#a@b", "nats.example.com:4222"),
        ] {
            let spec = NatsBroker::new(addr).describe_server();
            assert_eq!(spec.host.as_deref(), Some(expected), "parsing {addr}");
        }
    }

    #[test]
    fn a_list_of_addresses_describes_every_host_and_no_credentials() {
        let spec = NatsBroker::new(
            "nats://alice:s3cret@one.example.com:4222, nats://tok@two.example.com:4223",
        )
        .describe_server();
        let host = spec.host.expect("a networked broker states its host");

        assert_eq!(host, "one.example.com:4222,two.example.com:4223");
        assert!(
            !host.contains('@'),
            "the userinfo separator is gone: {host}"
        );
    }
}
