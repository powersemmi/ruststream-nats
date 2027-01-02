//! The service surface, driven in process through `TestApp`: each test hands the harness an app
//! built on the production `NatsBroker`, which the harness connects in process.
//!
//! Every handler here is what a NATS service actually writes, and every assertion goes through the
//! framework's own harness: input rides the publish builder, the publish drives the whole reaction
//! to a standstill, and the harness reports what the body received, what it published and how the
//! delivery settled. No server, no docker, and no signalling of the test's own - a channel or a
//! counter threaded into a handler would only be a worse copy of what the harness already records.
//!
//! What genuinely needs a server - the `JetStream` protocol, the live connection's own contracts -
//! lives in `integration_nats.rs`. What the in-process transport itself must do lives in
//! `in_process_nats.rs`.

#![cfg(feature = "testing")]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

// The derive and the value a transform reads share the name in different namespaces: the derive
// on the types below is the macro the prelude carries, the value here is the type.
use ruststream::runtime::{Outgoing, PublishContext, RETRY_COUNT_HEADER};
use ruststream::testing::{Outcome, TestApp};
use ruststream_nats::PARTITION_KEY_HEADER;
use ruststream_nats::context::keys::{Delivered, StreamSequence};
use ruststream_nats::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

/// The address the service's broker is built with. `TestApp::start` dials nothing.
const URL: &str = "nats://localhost:4222";

/// How long the deferring handler asks the broker to hold a message.
const RETRY_DELAY: Duration = Duration::from_secs(30);

/// An order as the service models it. No declared destination: every call site here names one.
#[derive(Debug, PartialEq, Outgoing, Serialize, Deserialize)]
struct Order {
    id: u64,
}

/// The service's app, built on the production broker as `main` builds it, mounting what the
/// closure's chain registers. `TestApp::start` runs it in process.
///
/// A macro rather than a function: the closure is handed to `with_broker` itself, so its chain is
/// typed by the call a service writes, and the helper names no bound of the framework's machinery.
macro_rules! app {
    ($build:expr) => {
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(URL), $build)
    };
}

// --------------------------------------------------------------------- a body receives its input

#[subscriber("orders.created")]
async fn receive(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_receives_the_value_that_was_published() {
    let tb = TestApp::start(app!(|b| b.include(receive)))
        .await
        .expect("start");

    tb.message(&Order { id: 1 })
        .to("orders.created")
        .publish()
        .await
        .expect("publish");

    tb.broker::<NatsBroker>()
        .subscriber("orders.created")
        .assert_called_once()
        .with(&Order { id: 1 })
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

// ------------------------------------------------------------------- the delivery's headers

/// The contract a producer stamps on an order, read off the delivery before the body runs.
#[derive(Debug, Serialize, Deserialize)]
struct Trace {
    #[serde(rename = "x-trace-id")]
    trace_id: String,
}

/// The audit copy: what the delivery told the handler about itself.
#[derive(Debug, PartialEq, Outgoing, Serialize, Deserialize)]
#[outgoing(name = "orders.audited")]
struct Audited {
    id: u64,
    trace_id: String,
    content_type: Option<String>,
    partition_key: Option<String>,
}

#[derive(OutSlot)]
#[publishes(Audited)]
struct Audit;

/// Mirrors every order to an audit channel, carrying what its headers said. The typed contract
/// arrives parsed; the well-known partition key (which the broker reads for keyed worker lanes)
/// is read off the raw map, where the producer put it.
#[subscriber("orders.traced")]
async fn audit(
    order: &Order,
    ctx: &mut Context<'_>,
    Headers(trace): Headers<Trace>,
    Out(out): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    let audited = Audited {
        id: order.id,
        trace_id: trace.trace_id,
        content_type: ctx.headers().content_type().map(str::to_owned),
        partition_key: ctx
            .headers()
            .get_str(PARTITION_KEY_HEADER)
            .map(str::to_owned),
    };
    if out.message(&audited).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_reads_the_headers_the_delivery_arrived_with() {
    let tb = TestApp::start(app!(|b| b.include(audit).out(Audit, Publish)))
        .await
        .expect("start");

    let mut headers = HeaderMap::new();
    headers.insert("Content-Type", "application/json");
    headers.insert("X-Trace-Id", "abc-123");
    headers.insert(PARTITION_KEY_HEADER, "tenant-abc");
    tb.broker::<NatsBroker>()
        .message(&Order { id: 2 })
        .to("orders.traced")
        .with_headers(headers)
        .publish()
        .await
        .expect("publish");

    tb.out::<Audit>()
        .assert_called_once()
        .decoded_as::<Audited>()
        .with(&Audited {
            id: 2,
            trace_id: "abc-123".to_owned(),
            content_type: Some("application/json".to_owned()),
            partition_key: Some("tenant-abc".to_owned()),
        });

    // A delivery without the contract never reaches the body: the extractor settles it by the
    // decode failure policy, which drops by default.
    tb.broker::<NatsBroker>()
        .message(&Order { id: 3 })
        .to("orders.traced")
        .publish()
        .await
        .expect("publish");

    tb.out::<Audit>().assert_called_once();
    tb.broker::<NatsBroker>()
        .subscriber("orders.traced")
        .assert_outcome(Outcome::DecodeFailed)
        .settled(HandlerOutcome::drop());

    tb.shutdown().await.expect("shutdown");
}

// ------------------------------------------------------- a JetStream source and its context keys

/// What a `JetStream` handler records about the delivery it saw.
#[derive(Debug, PartialEq, Outgoing, Serialize, Deserialize)]
#[outgoing(name = "orders.metadata")]
struct Seen {
    id: u64,
    stream_sequence: Option<u64>,
    delivered: Option<i64>,
}

#[derive(OutSlot)]
#[publishes(Seen)]
struct Metadata;

/// Bound to a durable `JetStream` consumer and reading the delivery's native metadata by key.
#[subscriber(JetStreamSubject::new("orders.durable", "ORDERS").durable("worker"))]
async fn record_metadata(
    order: &Order,
    Ctx(stream_sequence): Ctx<StreamSequence>,
    Ctx(delivered): Ctx<Delivered>,
    Out(out): Out<impl Publisher, Metadata>,
) -> HandlerOutcome {
    let seen = Seen {
        id: order.id,
        stream_sequence,
        delivered,
    };
    if out.message(&seen).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

// A JetStream-configured source resolves against the in-process transport, and so does the
// JetStream policy on the way out: the mount is spelled here exactly as a stream-to-stream service
// spells it. The consumer numbers its deliveries as a server does, so the first message of the
// stream is at sequence 1 and on its first delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_jetstream_handler_reads_the_native_metadata_in_process() {
    let tb = TestApp::start(app!(|b| b.include(record_metadata).out(
        Metadata,
        JetStreamPublish::default().expect_stream("METADATA"),
    )))
    .await
    .expect("start");

    tb.message(&Order { id: 4 })
        .to("orders.durable")
        .publish()
        .await
        .expect("publish");

    tb.out::<Metadata>()
        .assert_called_once()
        .decoded_as::<Seen>()
        .with(&Seen {
            id: 4,
            stream_sequence: Some(1),
            delivered: Some(1),
        });
    tb.broker::<NatsBroker>()
        .subscriber("orders.durable")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

// ----------------------------------------------------------------- a batch and its batch size

/// A batch handler: one call per batch the subscription delivers, whatever the transport built it
/// out of.
#[subscriber("orders.bulk")]
async fn settle_bulk(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::ack()
}

// The batch size is the one thing a batch mount owes the broker, and the batch the body is handed
// is the batch the transport built - never a slice of it. How large a batch grows is a transport
// fact (a JetStream pull request's batch size), asserted against a real server in
// `integration_nats_batch.rs`; what this pins is that the mount runs end to end in process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_mount_names_its_size_and_the_body_is_handed_whole_batches() {
    let tb = TestApp::start(app!(|b| b.include(settle_bulk.batch(nonzero!(8)))))
        .await
        .expect("start");

    for id in 6..9 {
        tb.message(&Order { id })
            .to("orders.bulk")
            .publish()
            .await
            .expect("publish");
    }

    // A harness publish drives the reaction to a standstill before it returns, the wait of a short
    // Core batch included, so each delivery closes a batch of its own: the size caps a batch, it
    // never holds one open past the wait.
    tb.broker::<NatsBroker>()
        .subscriber("orders.bulk")
        .assert_batch_sizes(&[1, 1, 1])
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

// ------------------------------------------------- how long a short batch of a Core subject waits

#[subscriber(CoreSubject::new("orders.gathered").batch_wait(Duration::from_secs(1)))]
async fn gather(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::ack()
}

#[subscriber(CoreWildcard::new("regions.*").batch_wait(Duration::from_secs(1)))]
async fn gather_regions(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::ack()
}

#[subscriber(CoreSubject::new("orders.urgent").batch_wait(Duration::ZERO))]
async fn take_what_is_there(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::ack()
}

/// Publishes `id` to `subject` once `at` has passed on the paused clock, and returns once the
/// reaction stands still, which for an open batch is after it closes.
async fn publish_at(tb: &TestApp<()>, at: Duration, subject: &str, id: u64) {
    tokio::time::sleep(at).await;
    tb.message(&Order { id })
        .to(subject)
        .publish()
        .await
        .expect("publish");
}

#[tokio::test(start_paused = true)]
async fn a_short_batch_of_a_core_subject_waits_as_long_as_it_was_told() {
    let tb = TestApp::start(app!(|b| b.include(gather.batch(nonzero!(8)))))
        .await
        .expect("start");
    let broker = tb.broker::<NatsBroker>();
    let subscriber = || broker.subscriber("orders.gathered");
    let opened = Instant::now();

    tokio::join!(
        publish_at(&tb, Duration::ZERO, "orders.gathered", 1),
        publish_at(&tb, Duration::from_millis(100), "orders.gathered", 2),
        async {
            tokio::time::sleep(Duration::from_millis(999)).await;
            subscriber().assert_batch_sizes(&[]);
        },
    );

    assert_eq!(opened.elapsed(), Duration::from_secs(1));
    subscriber().assert_batch_sizes(&[2]);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_short_batch_of_a_core_pattern_waits_as_long_as_it_was_told() {
    let tb = TestApp::start(app!(|b| {
        // A pattern is no destination, so a delayed copy needs one named here.
        b.include(gather_regions.batch(nonzero!(8)))
            .out_retry(Publish)
            .to("regions-retry")
    }))
    .await
    .expect("start");
    let broker = tb.broker::<NatsBroker>();
    let subscriber = || broker.subscriber("regions.*");
    let opened = Instant::now();

    tokio::join!(
        publish_at(&tb, Duration::ZERO, "regions.north", 1),
        publish_at(&tb, Duration::from_millis(100), "regions.south", 2),
        async {
            tokio::time::sleep(Duration::from_millis(999)).await;
            subscriber().assert_batch_sizes(&[]);
        },
    );

    assert_eq!(opened.elapsed(), Duration::from_secs(1));
    subscriber().assert_batch_sizes(&[2]);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_short_batch_of_a_bare_name_waits_ten_milliseconds() {
    let tb = TestApp::start(app!(|b| b.include(settle_bulk.batch(nonzero!(8)))))
        .await
        .expect("start");
    let opened = Instant::now();

    tokio::join!(
        publish_at(&tb, Duration::ZERO, "orders.bulk", 1),
        publish_at(&tb, Duration::from_millis(9), "orders.bulk", 2),
    );

    assert_eq!(opened.elapsed(), Duration::from_millis(10));
    tb.broker::<NatsBroker>()
        .subscriber("orders.bulk")
        .assert_batch_sizes(&[2]);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_zero_batch_wait_takes_what_is_there_and_holds_nothing_back() {
    let tb = TestApp::start(app!(|b| b.include(take_what_is_there.batch(nonzero!(8)))))
        .await
        .expect("start");
    let broker = tb.broker::<NatsBroker>();
    let subscriber = || broker.subscriber("orders.urgent");
    let opened = Instant::now();

    // Both are waiting before the subscription is polled: one batch.
    tokio::join!(
        publish_at(&tb, Duration::ZERO, "orders.urgent", 1),
        publish_at(&tb, Duration::ZERO, "orders.urgent", 2),
    );
    // Alone: handed over within a timer tick, about a millisecond.
    publish_at(&tb, Duration::ZERO, "orders.urgent", 3).await;

    let waited = opened.elapsed();
    assert!(waited <= Duration::from_millis(4), "waited {waited:?}");
    subscriber().assert_batch_sizes(&[2, 1]);
    tb.shutdown().await.expect("shutdown");
}

// ------------------------------------------------------------------------ deferred redelivery

/// How many times the deferring handler has run, wired as typed application state.
#[derive(Clone, Default)]
struct Attempts(Arc<AtomicUsize>);

/// Work that is not ready yet: the first delivery asks the broker to come back later, the
/// redelivery does the job.
#[subscriber("orders.deferred")]
async fn defer_once(order: &Order, ctx: &mut Context<'_, (), Attempts>) -> HandlerOutcome {
    let _ = order.id;
    if ctx.state().0.fetch_add(1, Ordering::SeqCst) == 0 {
        HandlerOutcome::retry_after(RETRY_DELAY)
    } else {
        HandlerOutcome::ack()
    }
}

/// The header the retry transform stamps on a deferred copy, so a redelivery is recognisable
/// downstream.
const LEFT_THROUGH: &str = "x-left-through";

/// A transform on the retry position, which reads the delivery being retried. It states no NATS
/// setting of its own, so it is written generic over the options type and mounts over either
/// publish surface.
#[derive(Clone)]
struct DeferredStamp;

impl<Cx, Options> PublishTransform<ForReply<Cx>, Options> for DeferredStamp {
    type Destination = Reads;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, Cx>,
    ) {
        out.headers_mut().insert(LEFT_THROUGH, cx.name().to_owned());
    }
}

/// A Core subject has no acknowledgement to carry a delay, so the deferred copy is the whole
/// mechanism: `out_retry` names the publisher it leaves through, and the transform there reaches
/// it like any other slot publish.
#[tokio::test(start_paused = true)]
async fn a_deferred_retry_comes_back_through_the_publisher_the_mount_named() {
    let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Attempts::default()))
        .with_broker(NatsBroker::new(URL), |b| {
            b.include(defer_once)
                .out_retry(Publish)
                .transform(DeferredStamp)
        });
    let tb = TestApp::start(app).await.expect("start");

    // The publish records the deferring settlement and returns; the copy is still pending on the
    // delay.
    tb.message(&Order { id: 5 })
        .to("orders.deferred")
        .publish()
        .await
        .expect("publish");
    tb.broker::<NatsBroker>()
        .subscriber("orders.deferred")
        .assert_called_once()
        .settled(HandlerOutcome::retry_after(RETRY_DELAY));

    // Advancing past the delay sends the copy and drives the redelivery to settle.
    tb.advance(RETRY_DELAY).await.expect("advance");
    tb.broker::<NatsBroker>()
        .subscriber("orders.deferred")
        .assert_called(2)
        .settled(HandlerOutcome::ack());

    // The copy went out through the retry position: the subject saw the test's own publish and
    // then the deferred one, which carries the transform's stamp and the raised retry count.
    tb.broker::<NatsBroker>()
        .published::<Order>("orders.deferred")
        .assert_called(2)
        .with(&Order { id: 5 })
        .with_header(LEFT_THROUGH, "orders.deferred")
        .with_header(RETRY_COUNT_HEADER, "1");

    tb.shutdown().await.expect("shutdown");
}

// ------------------------------------------------------------ settling what the model settles

/// Asks for an immediate retry on the first delivery and acknowledges every later one, so a
/// redelivery shows up as a second call.
#[subscriber("orders.retried")]
async fn retry_once(order: &Order, ctx: &mut Context<'_, (), Attempts>) -> HandlerOutcome {
    let _ = order.id;
    if ctx.state().0.fetch_add(1, Ordering::SeqCst) == 0 {
        HandlerOutcome::retry()
    } else {
        HandlerOutcome::ack()
    }
}

/// Core NATS stores nothing and acknowledges nothing, so the requeue a retry asks for is refused
/// and, with no cap declared to make the framework publish a copy, the message never comes back.
/// The harness still reads the answer the handler gave; what shows the transport is the second
/// delivery that does not happen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_core_subject_does_not_redeliver_a_retried_delivery() {
    let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Attempts::default()))
        .with_broker(NatsBroker::new(URL), |b| b.include(retry_once));
    let tb = TestApp::start(app).await.expect("start");

    tb.message(&Order { id: 12 })
        .to("orders.retried")
        .publish()
        .await
        .expect("publish");

    tb.broker::<NatsBroker>()
        .subscriber("orders.retried")
        .assert_called_once()
        .assert_outcome(Outcome::Nack)
        .settled(HandlerOutcome::retry());

    tb.shutdown().await.expect("shutdown");
}

// ------------------------------------------------------------------- capping the retries

/// Never ready: every delivery asks to come back later, so only the declared cap ends the circle.
#[subscriber("orders.capped")]
async fn never_ready(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// The same handler over a pattern, which reads many subjects and addresses none of them.
#[subscriber(CoreWildcard::new("wild.*"))]
async fn never_ready_wild(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// A Core subject is a destination of its own, so the declaration is the whole mount: the copies
/// go back to the subject the delivery came from, and the delivery that reaches the cap leaves for
/// the dead-letter subject instead.
#[tokio::test(start_paused = true)]
async fn a_capped_subject_sends_a_spent_delivery_to_the_dead_letter_subject() {
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(URL), |b| {
            b.include(never_ready)
                .max_attempts(nonzero!(2u32))
                .dead_letter("orders.dead")
        });
    let tb = TestApp::start(app).await.expect("start");

    tb.message(&Order { id: 7 })
        .to("orders.capped")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");

    // Two deliveries, which is the cap, and no third copy on the subject.
    tb.broker::<NatsBroker>()
        .subscriber("orders.capped")
        .assert_called(2);
    tb.broker::<NatsBroker>()
        .published::<Order>("orders.capped")
        .assert_called(2);

    // The spent delivery left for the declared destination, carrying its payload and the count it
    // reached.
    tb.broker::<NatsBroker>()
        .published::<Order>("orders.dead")
        .assert_called_once()
        .with(&Order { id: 7 })
        .with_header(RETRY_COUNT_HEADER, "2");

    tb.shutdown().await.expect("shutdown");
}

/// A pattern names no destination of its own, so the mount site names where a copy goes. The cap
/// and the dead-letter subject read exactly as they do over one subject; the dead-letter subject
/// is outside the pattern, or the spent delivery would arrive back at the handler that gave up on
/// it.
#[tokio::test(start_paused = true)]
async fn a_capped_pattern_takes_its_destination_from_the_mount_site() {
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(URL), |b| {
            b.include(never_ready_wild)
                .max_attempts(nonzero!(2u32))
                .dead_letter("dead.wild")
                .out_retry(Publish)
                .to("wild.one")
        });
    let tb = TestApp::start(app).await.expect("start");

    tb.message(&Order { id: 9 })
        .to("wild.one")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");

    tb.broker::<NatsBroker>()
        .subscriber("wild.*")
        .assert_called(2);
    tb.broker::<NatsBroker>()
        .published::<Order>("dead.wild")
        .assert_called_once()
        .with(&Order { id: 9 })
        .with_header(RETRY_COUNT_HEADER, "2");

    tb.shutdown().await.expect("shutdown");
}

/// The same handler on a stream consumer, where the server holds the message and counts its own
/// redeliveries.
#[subscriber(JetStreamSubject::new("js.capped", "ORDERS").durable("worker"))]
async fn never_ready_stream(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// A consumer takes the delay in its negative acknowledgement, so nothing is published back to the
/// subject and the cap counts the server's own deliveries rather than copies. The delivery that
/// reaches the cap is the one that leaves for the dead-letter subject.
#[tokio::test(start_paused = true)]
async fn a_capped_consumer_counts_the_deliveries_the_server_made() {
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(URL), |b| {
            b.include(never_ready_stream)
                .max_attempts(nonzero!(2u32))
                .dead_letter("js.dead")
        });
    let tb = TestApp::start(app).await.expect("start");

    tb.message(&Order { id: 11 })
        .to("js.capped")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");

    tb.broker::<NatsBroker>()
        .subscriber("js.capped")
        .assert_called(2);
    // Held by the consumer, not republished: the subject saw the test's own publish and nothing
    // else.
    tb.broker::<NatsBroker>()
        .published::<Order>("js.capped")
        .assert_called_once();
    tb.broker::<NatsBroker>()
        .published::<Order>("js.dead")
        .assert_called_once()
        .with(&Order { id: 11 });

    tb.shutdown().await.expect("shutdown");
}

/// A pattern that names nowhere for its copies is refused at startup, so the service says so
/// instead of dropping every delayed message once it is running.
#[tokio::test(start_paused = true)]
async fn a_pattern_with_no_named_destination_refuses_to_start() {
    let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(NatsBroker::new(URL), |b| b.include(never_ready_wild));

    let Err(err) = TestApp::start(app).await else {
        panic!("a wildcard subscription with no retry destination must not start");
    };
    let message = err.to_string();
    assert!(
        message.contains("wild.*"),
        "the refusal must name the subscription it is about, got: {message}",
    );
}

// --------------------------------------------------------------------- answering a request

/// The request as it arrives from outside: opaque bytes, plus the inbox to answer on. NATS
/// surfaces a request's wire-level reply subject as the well-known `reply-to` header, so that is
/// what the contract names.
#[derive(Debug, Serialize, Deserialize)]
struct Inbox {
    #[serde(rename = "reply-to")]
    reply_to: Option<String>,
}

#[derive(Outgoing, Serialized)]
#[outgoing(headers = Inbox)]
struct Question(Vec<u8>);

/// The handler's side of the same payload: the bytes as they arrived, with no model of their own.
#[derive(Deserialized)]
struct Ping<'a>(&'a [u8]);

/// The answer is the request's bytes echoed back, so they are already the payload.
#[derive(Outgoing, Serialized)]
struct Pong(Vec<u8>);

#[derive(OutSlot)]
#[publishes(Pong)]
struct Answers;

/// Answers on the inbox the requester named. The destination is known only per request, which is
/// what `to(..)` names.
#[subscriber("questions")]
async fn respond(
    ping: &Ping<'_>,
    ctx: &mut Context<'_>,
    Out(out): Out<impl Publisher, Answers>,
) -> HandlerOutcome {
    let Some(reply_to) = ctx.headers().reply_to().map(str::to_owned) else {
        // Nowhere to answer: a redelivery would not grow an inbox, so the request is dropped.
        return HandlerOutcome::drop();
    };
    let pong = Pong(ping.0.to_vec());
    if out.message(&pong).to(reply_to).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_responder_answers_on_the_inbox_the_request_named() {
    let tb = TestApp::start(app!(|b| b.include(respond).out(Answers, Publish)))
        .await
        .expect("start");

    tb.broker::<NatsBroker>()
        .message(&Question(b"ping".to_vec()))
        .to("questions")
        .with_headers(&Inbox {
            reply_to: Some("_INBOX.42".to_owned()),
        })
        .publish()
        .await
        .expect("publish");

    let answered = tb.out::<Answers>().assert_called_once().with_raw(b"ping");
    assert_eq!(
        answered.messages()[0].name(),
        "_INBOX.42",
        "the answer must go to the inbox the request named",
    );
    tb.broker::<NatsBroker>()
        .subscriber("questions")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    // A request with no inbox is dropped rather than retried, and nothing is answered.
    tb.broker::<NatsBroker>()
        .message(&Question(b"ping".to_vec()))
        .to("questions")
        .with_headers(&Inbox { reply_to: None })
        .publish()
        .await
        .expect("publish");

    tb.broker::<NatsBroker>()
        .subscriber("questions")
        .assert_called(2)
        .assert_outcome(Outcome::Drop);
    tb.out::<Answers>().assert_called_once();

    tb.shutdown().await.expect("shutdown");
}

// ------------------------------------------------------------------------ replying with a value

/// The confirmation an order is answered with. It fixes its own destination, so a handler
/// returning one needs no name at the mount. The `accepted` field keeps a confirmation from
/// decoding out of an `Order`, so the assertions below cannot pass on the input by accident.
#[derive(Debug, PartialEq, Outgoing, Serialize, Deserialize)]
#[outgoing(name = "orders.confirmed")]
struct Confirmed {
    id: u64,
    accepted: bool,
}

/// Answers every order with a confirmation. The clause is bare because `Confirmed` already says
/// where it goes.
#[subscriber("orders.placed", reply)]
async fn confirm(order: &Order) -> Confirmed {
    Confirmed {
        id: order.id,
        accepted: true,
    }
}

/// The reply position is left unbound here, which is what a routes file writes when plain
/// publishing is what it wants: the runtime fills it from the broker's default policy, and on this
/// broker that default is the production one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_lands_on_the_destination_its_own_type_declares() {
    let tb = TestApp::start(app!(|b| b.include(confirm)))
        .await
        .expect("start");

    tb.message(&Order { id: 10 })
        .to("orders.placed")
        .publish()
        .await
        .expect("publish");

    tb.broker::<NatsBroker>()
        .published::<Confirmed>("orders.confirmed")
        .assert_called_once()
        .with(&Confirmed {
            id: 10,
            accepted: true,
        });
    tb.broker::<NatsBroker>()
        .subscriber("orders.placed")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

/// The receipt an order is answered with. It declares no destination, so each mount names one.
#[derive(Debug, PartialEq, Outgoing, Serialize, Deserialize)]
struct Receipt {
    id: u64,
    total: u64,
}

/// Answers every order with a receipt, on the subject the clause names.
#[subscriber("orders.billed", reply("orders.receipts"))]
async fn issue_receipt(order: &Order) -> Receipt {
    Receipt {
        id: order.id,
        total: order.id * 100,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_with_no_declared_destination_lands_where_the_mount_names() {
    let tb = TestApp::start(app!(|b| b.include(issue_receipt)))
        .await
        .expect("start");

    tb.message(&Order { id: 11 })
        .to("orders.billed")
        .publish()
        .await
        .expect("publish");

    tb.broker::<NatsBroker>()
        .published::<Receipt>("orders.receipts")
        .assert_called_once()
        .with(&Receipt {
            id: 11,
            total: 1100,
        });
    tb.broker::<NatsBroker>()
        .subscriber("orders.billed")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

// ------------------------------------------------------- what one JetStream message states itself

/// The copy of an order kept in the archive stream.
#[derive(Debug, PartialEq, Outgoing, Serialize, Deserialize)]
#[outgoing(name = "archive.orders")]
struct Archived {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Archived)]
struct Archive;

/// Archives every order twice: once saying nothing about the message, once tagging it for the
/// stream's deduplication window and requiring the first copy to be the subject's last message.
///
/// The body names the steps, so it imports this crate's prelude and bounds its slot on the
/// `JetStream` options type - the one place a handler body is allowed to name a broker.
#[subscriber("orders.archiving")]
async fn archive(
    order: &Order,
    Out(out): Out<impl Publisher<Options = JetStreamOptions>, Archive>,
) -> HandlerOutcome {
    let archived = Archived { id: order.id };
    if out.message(&archived).publish().await.is_err()
        || out
            .message(&archived)
            .message_id(format!("order-{}", order.id))
            .expect_last_subject_sequence(1)
            .publish()
            .await
            .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// A step is what one message says; the mount site says nothing about it. The slot view reads back
/// the value the publish carried, and the broker's log shows it reached the message as the
/// `JetStream` protocol header a server reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_states_a_jetstream_setting_for_one_message_only() {
    let tb = TestApp::start(app!(|b| b
        .include(archive)
        .out(Archive, JetStreamPublish::default().expect_stream("ORDERS"))))
    .await
    .expect("start");

    tb.message(&Order { id: 7 })
        .to("orders.archiving")
        .publish()
        .await
        .expect("publish");

    // --8<-- [start:options_assert]
    // The slot view reads back what the call site asked for; the broker's log shows it reached the
    // message as the JetStream protocol header a server reads.
    tb.out::<Archive>()
        .assert_called(2)
        .with_options(&JetStreamOptions {
            message_id: Some("order-7".into()),
            expect_last_subject_sequence: Some(1),
            ..JetStreamOptions::default()
        });
    tb.broker::<NatsBroker>()
        .published::<Archived>("archive.orders")
        .assert_called(2)
        .with(&Archived { id: 7 })
        .with_header("Nats-Msg-Id", "order-7")
        .with_header("Nats-Expected-Last-Subject-Sequence", "1");
    // --8<-- [end:options_assert]

    tb.shutdown().await.expect("shutdown");
}

/// The stepped publish first, then a plain one on the same publisher.
#[subscriber("orders.rearchiving")]
async fn rearchive(
    order: &Order,
    Out(out): Out<impl Publisher<Options = JetStreamOptions>, Archive>,
) -> HandlerOutcome {
    let archived = Archived { id: order.id };
    if out
        .message(&archived)
        .message_id(format!("order-{}", order.id))
        .expect_last_subject_sequence(0)
        .publish()
        .await
        .is_err()
        || out.message(&archived).publish().await.is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// What one message states stays on that message: the next publish carries only the mount site's
/// declaration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_does_not_carry_over_to_the_next_publish() {
    let tb = TestApp::start(app!(|b| b
        .include(rearchive)
        .out(Archive, JetStreamPublish::default().expect_stream("ORDERS"))))
    .await
    .expect("start");

    tb.message(&Order { id: 9 })
        .to("orders.rearchiving")
        .publish()
        .await
        .expect("publish");

    tb.out::<Archive>()
        .assert_called(2)
        .assert_options_default();
    let stored = tb
        .broker::<NatsBroker>()
        .published::<Archived>("archive.orders")
        .assert_called(2);
    let [stepped, plain] = stored.messages() else {
        unreachable!("two messages were asserted");
    };
    assert_eq!(stepped.headers().get_str("Nats-Msg-Id"), Some("order-9"));
    assert_eq!(plain.headers().get_str("Nats-Msg-Id"), None);
    assert_eq!(
        plain
            .headers()
            .get_str("Nats-Expected-Last-Subject-Sequence"),
        None
    );
    assert_eq!(
        plain.headers().get_str("Nats-Expected-Stream"),
        Some("ORDERS")
    );

    tb.shutdown().await.expect("shutdown");
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Mirror;

/// The same publish with no step on it.
#[subscriber("orders.mirroring")]
async fn mirror(
    order: &Order,
    Out(out): Out<impl Publisher<Options = JetStreamOptions>, Mirror>,
) -> HandlerOutcome {
    if out
        .message(order)
        .to("orders.mirrored")
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// A publish that names no step states nothing of its own, and what the mount site declared is the
/// whole answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_with_no_step_states_nothing_of_its_own() {
    let tb = TestApp::start(app!(|b| b
        .include(mirror)
        .out(Mirror, JetStreamPublish::default().expect_stream("ORDERS"))))
    .await
    .expect("start");

    tb.message(&Order { id: 8 })
        .to("orders.mirroring")
        .publish()
        .await
        .expect("publish");

    tb.out::<Mirror>()
        .assert_called_once()
        .assert_options_default();
    tb.broker::<NatsBroker>()
        .published::<Order>("orders.mirrored")
        .assert_called_once()
        .with(&Order { id: 8 })
        .with_header("Nats-Expected-Stream", "ORDERS");

    tb.shutdown().await.expect("shutdown");
}
