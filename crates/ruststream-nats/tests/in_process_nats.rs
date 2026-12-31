//! The broker's in-process mode: what `connect_in_process` connects, driven directly where the
//! transport is the subject, and through the `TestApp` harness where the production app is.
//!
//! The direct cases open subscriptions and publishers on the connected form the harness would
//! connect, to keep failures localised; the harness cases run a service's app unchanged and
//! address the broker by its production type. What only a server does is covered against a live
//! NATS by `tests/integration_nats.rs`.

#![cfg(feature = "testing")]

use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_nats::ConnectOptions;
use futures::{FutureExt, Stream, StreamExt};
use ruststream::runtime::{App, AppInfo, HandlerOutcome, PublishExt, RequestError, RustStream};
use ruststream::testing::{InProcess, TestApp, expect_published};
use ruststream::{
    AckError, BatchSubscriber, BytesMut, ConnectedBroker, FromFramework, HeaderMap,
    IncomingMessage, Outgoing, OutgoingMessage, Partitioned, Publisher, Settle, Subscriber,
    nonzero, subscriber,
};
use ruststream_nats::{
    ConnectedNatsBroker, CoreSubject, CoreWildcard, DeliverPolicy, JetStreamOptions,
    JetStreamPublish, JetStreamPublishSteps, JetStreamSubject, NatsBroker, NatsError, NatsMessage,
    NatsPublish, NatsRequest, NatsSubscriber, NonZeroDuration, PARTITION_KEY_HEADER,
};
use serde::{Deserialize, Serialize};

use crate::integration_nats_max_deliver::Log;
use crate::lent::Lent;
use crate::raw::{raw, refusal, request, store};

const WAIT: Duration = Duration::from_secs(1);

/// The address the service's broker is built with. The in-process mode dials nothing, so no
/// server has to answer here.
const URL: &str = "nats://localhost:4222";

/// The transition the harness connects through, run for every direct case: the production
/// broker, connected in process.
async fn connected() -> ConnectedNatsBroker {
    NatsBroker::new(URL)
        .connect_in_process()
        .await
        .expect("connect in process")
}

async fn next_message<S>(stream: &mut S) -> NatsMessage
where
    S: Stream<Item = Result<NatsMessage, NatsError>> + Unpin,
{
    tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("delivery within timeout")
        .expect("stream has next")
        .expect("delivery ok")
}

async fn next_payload<S>(stream: &mut S) -> Vec<u8>
where
    S: Stream<Item = Result<NatsMessage, NatsError>> + Unpin,
{
    next_message(stream).await.payload().to_vec()
}

/// Whether a delivery is waiting right now. An in-process publish has delivered by the time it
/// returns, so a delivery that is not here is one that has not been made.
fn has_waiting<S>(stream: &mut S) -> bool
where
    S: Stream<Item = Result<NatsMessage, NatsError>> + Unpin,
{
    stream.next().now_or_never().flatten().is_some()
}

/// Every payload waiting in the subscription right now.
fn waiting(subscriber: &mut NatsSubscriber) -> Vec<Vec<u8>> {
    let mut stream = Box::pin(subscriber.stream());
    let mut payloads = Vec::new();
    while let Some(Some(Ok(message))) = stream.next().now_or_never() {
        payloads.push(message.payload().to_vec());
    }
    payloads
}

/// One header as text, for an assertion that reads like the wire does.
fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|value| str::from_utf8(value).ok())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pub_sub_round_trip_through_broker_traits() {
    let broker = connected().await;

    let mut subscriber = broker
        .subscribe_with(CoreSubject::new("orders.created"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(NatsPublish);

    publisher
        .message(&raw(b"o1"))
        .to("orders.created")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    assert_eq!(next_payload(&mut stream).await, b"o1");
    drop(stream);

    broker.shutdown().await.expect("shutdown");
}

// The address is parsed as `connect` parses it, so a broker a service could not connect is not
// one a test connects either.
#[tokio::test]
async fn an_address_connect_refuses_is_refused_in_process() {
    let err = NatsBroker::new("http://localhost:4222")
        .connect_in_process()
        .await
        .expect_err("the client takes nats:// and tls:// addresses only");
    assert!(matches!(err, NatsError::Connect(_)), "got {err}");
}

#[tokio::test]
async fn an_in_process_broker_describes_an_in_process_server() {
    let spec = connected().await.server_spec();
    assert_eq!(spec.protocol, "nats");
    assert_eq!(spec.host, None);
}

// ------------------------------------------------------------------------------ subjects

// The client refuses only what the frame cannot carry; any other character belongs to a subject.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_takes_any_subject_the_frame_carries() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(CoreWildcard::new("orders:v1.>"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(NatsPublish);

    publisher
        .message(&raw(b"x"))
        .to("orders:v1.created")
        .publish()
        .await
        .expect("a colon is an ordinary character");
    let err = publisher
        .message(&raw(b"x"))
        .to("orders created")
        .publish()
        .await
        .expect_err("whitespace breaks the frame");
    assert!(matches!(refusal(&err), NatsError::Publish(_)), "got {err}");

    assert_eq!(waiting(&mut subscriber), [b"x".to_vec()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_the_server_refuses_is_refused() {
    let broker = connected().await;
    for subject in ["orders..created", "orders.>.eu", "orders created"] {
        let err = broker
            .subscribe_with(CoreWildcard::new(subject))
            .await
            .expect_err("not a subject a server subscribes to");
        assert!(matches!(err, NatsError::Subscribe(_)), "{subject}: {err}");
    }
    let err = broker
        .subscribe_with(CoreSubject::new("orders").queue_group("two words"))
        .await
        .expect_err("a queue group is one token");
    assert!(matches!(err, NatsError::Subscribe(_)), "got {err}");
    for (stream, durable) in [("OR.DERS", "worker"), ("ORDERS", "wor ker")] {
        let err = broker
            .subscribe_with(JetStreamSubject::new("orders", stream).durable(durable))
            .await
            .expect_err("not a name the server takes");
        assert!(matches!(err, NatsError::JetStream(_)), "got {err}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wildcard_subscription_receives_matching_subjects() {
    let broker = connected().await;
    let mut star = broker
        .subscribe_with(CoreWildcard::new("orders.*"))
        .await
        .expect("subscribe *");
    let mut tail = broker
        .subscribe_with(CoreWildcard::new(">"))
        .await
        .expect("subscribe >");
    let publisher = broker.publisher(NatsPublish);

    for (subject, payload) in [
        ("orders.created", b"a"),
        ("orders.updated", b"b"),
        ("payments.captured", b"c"),
    ] {
        publisher
            .message(&raw(payload))
            .to(subject)
            .publish()
            .await
            .expect("publish");
    }

    assert_eq!(waiting(&mut star), [b"a".to_vec(), b"b".to_vec()]);
    assert_eq!(
        waiting(&mut tail),
        [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
    );
}

// ------------------------------------------------------------------------------ queue groups

// Competing consumers are the reason a queue group exists, so a transport that gave every member
// a copy would let two workers do the same job and call it a pass. The split rotates, so it is
// the same on every run; against a server it is the server's pick, which
// `a_queue_group_splits_the_work_across_its_members` in `integration_nats.rs` asserts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queue_group_splits_the_subject_between_its_members() {
    let broker = connected().await;
    let mut worker_a = broker
        .subscribe_with(CoreSubject::new("jobs").queue_group("workers"))
        .await
        .expect("subscribe worker a");
    let mut worker_b = broker
        .subscribe_with(CoreSubject::new("jobs").queue_group("workers"))
        .await
        .expect("subscribe worker b");
    let mut observer = broker
        .subscribe_with(CoreSubject::new("jobs"))
        .await
        .expect("subscribe observer");
    let publisher = broker.publisher(NatsPublish);

    for payload in [b"1".as_slice(), b"2"] {
        publisher
            .message(&raw(payload))
            .to("jobs")
            .publish()
            .await
            .expect("publish");
    }

    assert_eq!(waiting(&mut worker_a), [b"1".to_vec()]);
    assert_eq!(waiting(&mut worker_b), [b"2".to_vec()]);
    // Both jobs ran once between the two workers, and the subscription outside the group still
    // saw everything.
    assert_eq!(waiting(&mut observer), [b"1".to_vec(), b"2".to_vec()]);
}

// The server groups queue subscriptions by name over every subject a message matches, so one
// name on two patterns is one group: a message both patterns match is handled once. Asserted
// against a server by the test of the same name in `integration_nats.rs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_queue_group_name_is_one_group_across_subjects() {
    let broker = connected().await;
    let mut narrow = broker
        .subscribe_with(CoreWildcard::new("orders.*").queue_group("workers"))
        .await
        .expect("subscribe narrow");
    let mut wide = broker
        .subscribe_with(CoreWildcard::new("orders.>").queue_group("workers"))
        .await
        .expect("subscribe wide");
    let publisher = broker.publisher(NatsPublish);

    for _ in 0..4 {
        publisher
            .message(&raw(b"job"))
            .to("orders.created")
            .publish()
            .await
            .expect("publish");
    }

    assert_eq!(
        waiting(&mut narrow).len() + waiting(&mut wide).len(),
        4,
        "each message goes to one member of the group, whichever pattern it joined through",
    );
}

// ------------------------------------------------------------------------------ settlement

/// Core NATS has no acknowledgement, so both settlements report `AckError::Unsupported`, exactly
/// as a delivery from a server does, and a requeue brings nothing back: a transport that
/// redelivered here would pass a handler whose retry loses the message in production.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_core_delivery_refuses_both_settlements_and_is_not_redelivered() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(CoreSubject::new("orders"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(NatsPublish);

    for payload in [b"acked".as_slice(), b"requeued", b"dropped"] {
        publisher
            .message(&raw(payload))
            .to("orders")
            .publish()
            .await
            .expect("publish");
    }

    let mut stream = Box::pin(subscriber.stream());
    let acked = next_message(&mut stream).await;
    assert!(matches!(acked.ack().await, Err(AckError::Unsupported)));
    let requeued = next_message(&mut stream).await;
    assert!(matches!(
        requeued.nack(true).await,
        Err(AckError::Unsupported)
    ));
    let dropped = next_message(&mut stream).await;
    assert!(matches!(
        dropped.nack(false).await,
        Err(AckError::Unsupported)
    ));
    assert!(
        !has_waiting(&mut stream),
        "a Core subject redelivers nothing"
    );
}

// The runtime chooses between the native delay and its own deferred re-publish on what the
// delivery reports, so a Core delivery reports what the transport reports: no acknowledgement to
// carry a delay. Claiming it would let a service that never binds `.out_retry(..)` pass here and
// lose the message against a server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_core_delivery_reports_no_native_delayed_redelivery() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(CoreSubject::new("orders.core"))
        .await
        .expect("subscribe");
    broker
        .publisher(NatsPublish)
        .message(&raw(b"once"))
        .to("orders.core")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    let msg = next_message(&mut stream).await;
    assert!(!msg.supports_nack_after());
    let err = msg
        .nack_after(Duration::from_secs(1))
        .await
        .expect_err("a Core delivery cannot hold a message back");
    assert!(matches!(err, AckError::Unsupported));
}

/// A `JetStream` consumer settles: a requeue brings the delivery back, counted as its second
/// delivery, and a termination drops it for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_jetstream_requeue_redelivers_and_a_termination_drops() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(JetStreamSubject::new("orders.requeued", "ORDERS").durable("worker"))
        .await
        .expect("subscribe");
    broker
        .publisher(NatsPublish)
        .message(&raw(b"once"))
        .to("orders.requeued")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    let first = next_message(&mut stream).await;
    assert_eq!(first.redelivery_count(), Some(1));
    first.nack(true).await.expect("nack requeue");

    let second = next_message(&mut stream).await;
    assert_eq!(second.payload(), b"once");
    assert_eq!(second.redelivery_count(), Some(2));
    second.nack(false).await.expect("terminate");
    assert!(!has_waiting(&mut stream), "a terminated message is gone");
}

#[tokio::test(start_paused = true)]
async fn a_jetstream_delivery_holds_a_delayed_redelivery_itself() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(JetStreamSubject::new("orders.durable", "ORDERS").durable("worker"))
        .await
        .expect("subscribe");
    broker
        .publisher(NatsPublish)
        .message(&raw(b"once"))
        .to("orders.durable")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    let msg = next_message(&mut stream).await;
    assert!(msg.supports_nack_after());
    msg.nack_after(Duration::from_secs(5))
        .await
        .expect("a JetStream delivery holds the message back itself");

    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(!has_waiting(&mut stream), "not before the delay");
    tokio::time::advance(Duration::from_secs(1)).await;
    let again = next_message(&mut stream).await;
    assert_eq!(again.payload(), b"once");
    assert_eq!(again.redelivery_count(), Some(2));
}

// A delivery nobody settles is not lost on a server: once the consumer's `ack_wait` has passed it
// is delivered again.
#[tokio::test(start_paused = true)]
async fn a_jetstream_delivery_dropped_unsettled_comes_back_after_ack_wait() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(
            JetStreamSubject::new("orders.slow", "ORDERS")
                .durable("slow")
                .ack_wait(NonZeroDuration::from_secs(nonzero!(10))),
        )
        .await
        .expect("subscribe");
    broker
        .publisher(NatsPublish)
        .message(&raw(b"lost?"))
        .to("orders.slow")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    drop(next_message(&mut stream).await);
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(!has_waiting(&mut stream), "not before ack_wait");
    tokio::time::advance(Duration::from_secs(1)).await;

    let again = next_message(&mut stream).await;
    assert_eq!(again.payload(), b"lost?");
    assert_eq!(again.redelivery_count(), Some(2));
    again.ack().await.expect("ack");
}

// The consumer keeps what an earlier subscription gave it: one that names nothing changes nothing.
#[tokio::test(start_paused = true)]
async fn a_durable_keeps_the_ack_wait_a_later_subscription_does_not_name() {
    let broker = connected().await;
    let durable = || JetStreamSubject::new("orders.kept", "ORDERS").durable("kept");
    let first = broker
        .subscribe_with(durable().ack_wait(NonZeroDuration::from_secs(nonzero!(10))))
        .await
        .expect("subscribe");
    drop(first);
    let mut second = broker.subscribe_with(durable()).await.expect("subscribe");
    broker
        .publisher(NatsPublish)
        .message(&raw(b"slow"))
        .to("orders.kept")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(second.stream());
    drop(next_message(&mut stream).await);
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(next_message(&mut stream).await.redelivery_count(), Some(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_refuses_another_deliver_policy() {
    let broker = connected().await;
    let durable = || JetStreamSubject::new("orders.from", "ORDERS").durable("from");
    let _first = broker
        .subscribe_with(durable().deliver_policy(DeliverPolicy::New))
        .await
        .expect("subscribe");
    let _same = broker.subscribe_with(durable()).await.expect("subscribe");
    let refused = broker
        .subscribe_with(durable().deliver_policy(DeliverPolicy::Last))
        .await
        .expect_err("a server does not move a consumer's start");
    assert!(matches!(refused, NatsError::JetStream(_)), "{refused:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settling_after_the_connection_closed_is_refused() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(JetStreamSubject::new("orders.late", "ORDERS"))
        .await
        .expect("subscribe");
    for _ in 0..4 {
        broker
            .publisher(NatsPublish)
            .message(&raw(b"x"))
            .to("orders.late")
            .publish()
            .await
            .expect("publish");
    }
    let mut stream = Box::pin(subscriber.stream());
    let acked = next_message(&mut stream).await;
    let requeued = next_message(&mut stream).await;
    let dropped = next_message(&mut stream).await;
    let delayed = next_message(&mut stream).await;
    drop(stream);
    drop(subscriber);

    broker.shutdown().await.expect("shutdown");

    assert!(matches!(acked.ack().await, Err(AckError::Broker(_))));
    assert!(matches!(
        requeued.nack(true).await,
        Err(AckError::Broker(_))
    ));
    assert!(matches!(
        dropped.nack(false).await,
        Err(AckError::Broker(_))
    ));
    assert!(matches!(
        delayed.nack_after(Duration::from_secs(1)).await,
        Err(AckError::Broker(_))
    ));
}

// ------------------------------------------------------------------------------ streams

// A consumer reads its filter subject, which may be narrower than the subject the descriptor
// reports.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consumer_reads_its_filter_subject() {
    let broker = connected().await;
    let mut created = broker
        .subscribe_with(
            JetStreamSubject::new("orders.*", "ORDERS").filter_subject("orders.created"),
        )
        .await
        .expect("subscribe");
    let publisher = broker.publisher(NatsPublish);
    for subject in ["orders.created", "orders.cancelled"] {
        publisher
            .message(&raw(subject.as_bytes()))
            .to(subject)
            .publish()
            .await
            .expect("publish");
    }

    assert_eq!(waiting(&mut created), [b"orders.created".to_vec()]);
}

// A stream stores what it captures, and a consumer created later starts where its deliver policy
// says: from the first message, or with the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_consumer_starts_where_its_deliver_policy_says() {
    let broker = connected().await;
    broker
        .publisher(JetStreamPublish::default().expect_stream("ORDERS"))
        .message(&raw(b"stored"))
        .to("orders.created")
        .publish()
        .await
        .expect("the stream the publish expects stores it");

    let mut from_start = broker
        .subscribe_with(JetStreamSubject::new("orders.*", "ORDERS"))
        .await
        .expect("subscribe");
    let mut from_now = broker
        .subscribe_with(
            JetStreamSubject::new("orders.*", "ORDERS").deliver_policy(DeliverPolicy::New),
        )
        .await
        .expect("subscribe");

    assert_eq!(waiting(&mut from_start), [b"stored".to_vec()]);
    assert_eq!(waiting(&mut from_now), Vec::<Vec<u8>>::new());
}

// A JetStream publish is acknowledged by the stream that stored it; with no stream to take it,
// or one other than it expects, it is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_jetstream_publish_is_acknowledged_by_the_stream_that_stores_it() {
    let broker = connected().await;
    let _consumer = broker
        .subscribe_with(JetStreamSubject::new("orders.>", "ORDERS"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(JetStreamPublish::default());

    let ack = store(
        &publisher,
        "orders.created",
        b"a",
        JetStreamOptions::default(),
    )
    .await
    .expect("the ORDERS stream captures the subject");
    assert_eq!((ack.stream.as_str(), ack.sequence), ("ORDERS", 1));
    let ack = store(
        &publisher,
        "orders.shipped",
        b"b",
        JetStreamOptions::default(),
    )
    .await
    .expect("publish");
    assert_eq!(ack.sequence, 2);

    let err = store(
        &publisher,
        "payments.captured",
        b"c",
        JetStreamOptions::default(),
    )
    .await
    .expect_err("no stream stores this subject");
    assert!(
        matches!(refusal(&err), NatsError::JetStream(_)),
        "got {err}"
    );

    let err = store(
        &broker.publisher(JetStreamPublish::default().expect_stream("PAYMENTS")),
        "orders.created",
        b"d",
        JetStreamOptions::default(),
    )
    .await
    .expect_err("the subject is stored in ORDERS");
    assert!(
        matches!(refusal(&err), NatsError::JetStream(_)),
        "got {err}"
    );
}

// What asks for the stream's answer is read once the stream has stored the message, beside the
// expectations of the policy, which a call that names no option of its own still publishes under.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_status_of_a_publish_is_read_once_the_stream_stores_it() {
    let broker = connected().await;
    let publisher = broker.publisher(JetStreamPublish::default().expect_stream("ORDERS"));
    let read = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&read);

    publisher
        .message(&raw(b"a"))
        .to("orders.created")
        .status(move |stored| {
            seen.lock().expect("unpoisoned").push((
                stored.stream.clone(),
                stored.sequence,
                stored.duplicate,
            ));
        })
        .publish()
        .await
        .expect("the ORDERS stream stores it");

    assert_eq!(
        read.lock().expect("unpoisoned").as_slice(),
        [("ORDERS".to_owned(), 1, false)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_status_of_a_refused_publish_is_not_read() {
    let broker = connected().await;
    let _consumer = broker
        .subscribe_with(JetStreamSubject::new("orders.>", "ORDERS"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(JetStreamPublish::default().expect_stream("ORDERS"));
    let read = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&read);

    let err = publisher
        .message(&raw(b"a"))
        .to("payments.captured")
        .status(move |_| {
            seen.fetch_add(1, Ordering::Relaxed);
        })
        .publish()
        .await
        .expect_err("the policy expects ORDERS, which does not store this subject");

    assert!(
        matches!(refusal(&err), NatsError::JetStream(_)),
        "got {err}"
    );
    assert_eq!(read.load(Ordering::Relaxed), 0);
}

// A stream serves the subjects it captures: naming it on a publish to another subject does not
// make it store that subject, and the server refuses the publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_named_stream_refuses_a_subject_it_does_not_serve() {
    let broker = connected().await;
    let mut consumer = broker
        .subscribe_with(JetStreamSubject::new("orders.*", "ORDERS"))
        .await
        .expect("subscribe");
    let err = store(
        &broker.publisher(JetStreamPublish::default().expect_stream("ORDERS")),
        "payments.created",
        b"x",
        JetStreamOptions::default(),
    )
    .await
    .expect_err("ORDERS does not serve payments.created");
    assert!(
        matches!(refusal(&err), NatsError::JetStream(_)),
        "got {err}"
    );
    assert_eq!(waiting(&mut consumer), Vec::<Vec<u8>>::new());
}

// A durable consumer outlives its subscriptions: what one left unread, and a redelivery it had
// scheduled, reach the next subscription on the same durable.
#[tokio::test(start_paused = true)]
async fn a_durable_hands_what_a_closed_subscription_left_to_the_next_one() {
    let broker = connected().await;
    let durable = || JetStreamSubject::new("orders.parked", "ORDERS").durable("worker");
    let mut first = broker.subscribe_with(durable()).await.expect("subscribe");
    let publisher = broker.publisher(NatsPublish);
    for payload in [b"delayed", b"unread!"] {
        publisher
            .message(&raw(payload))
            .to("orders.parked")
            .publish()
            .await
            .expect("publish");
    }
    {
        let mut stream = Box::pin(first.stream());
        let delayed = next_message(&mut stream).await;
        delayed
            .nack_after(Duration::from_secs(5))
            .await
            .expect("nack after");
    }
    drop(first);

    let mut second = broker.subscribe_with(durable()).await.expect("subscribe");
    assert_eq!(waiting(&mut second), [b"unread!".to_vec()]);
    tokio::time::advance(Duration::from_secs(5)).await;
    let mut stream = Box::pin(second.stream());
    let again = next_message(&mut stream).await;
    assert_eq!(again.payload(), b"delayed");
    assert_eq!(again.redelivery_count(), Some(2));
}

// A durable has one filter, the one it was last opened with: the client creates or updates the
// consumer, so a second subscription with another filter moves both onto it.
#[tokio::test(start_paused = true)]
async fn a_durable_reads_through_the_filter_it_was_last_opened_with() {
    let broker = connected().await;
    let durable = |filter| JetStreamSubject::new(filter, "ORDERS").durable("mixed");
    let mut first = broker
        .subscribe_with(durable("orders.a.*"))
        .await
        .expect("subscribe");
    let mut second = broker
        .subscribe_with(durable("orders.b.*"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(NatsPublish);
    for subject in ["orders.a.created", "orders.b.created"] {
        publisher
            .message(&raw(subject.as_bytes()))
            .to(subject)
            .publish()
            .await
            .expect("publish");
    }
    let mut read = waiting(&mut first);
    read.extend(waiting(&mut second));
    assert_eq!(read, [b"orders.b.created".to_vec()]);
}

// A publish racing the shutdown either lands before it, counted, or is refused: the bus never
// takes a message once it has closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_racing_shutdown_never_lands_after_it() {
    for _ in 0..3000 {
        let broker = connected().await;
        let mut consumer = broker
            .subscribe_with(CoreSubject::new("race"))
            .await
            .expect("subscribe");
        let publisher = broker.publisher(NatsPublish);
        let racing = tokio::spawn(async move {
            let mut landed = 0_u64;
            while publisher
                .message(&raw(b"x"))
                .to("race")
                .publish()
                .await
                .is_ok()
            {
                landed += 1;
            }
            landed
        });
        tokio::task::yield_now().await;
        let closed = broker.shutdown().await.expect("shutdown");
        let landed = racing.await.expect("the publisher task");
        assert_eq!(
            closed.messages_sent(),
            landed,
            "every accepted publish is counted"
        );
        drop(waiting(&mut consumer));
    }
}

// The stream checks what a publish states about it, and a repeated message id inside the
// duplicate window is acknowledged without being stored or delivered again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stream_checks_the_expectations_a_publish_states() {
    let broker = connected().await;
    let mut consumer = broker
        .subscribe_with(JetStreamSubject::new("ledger.>", "LEDGER"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(JetStreamPublish::default().expect_stream("LEDGER"));
    let publish = async |payload: &'static [u8], options: JetStreamOptions| {
        store(&publisher, "ledger.entry", payload, options.clone()).await
    };

    let first = publish(
        b"1",
        JetStreamOptions {
            message_id: Some("entry-1".into()),
            expect_last_sequence: Some(0),
            ..JetStreamOptions::default()
        },
    )
    .await
    .expect("an empty stream is at sequence 0");
    assert!(!first.duplicate);

    let repeat = publish(
        b"1",
        JetStreamOptions {
            message_id: Some("entry-1".into()),
            ..JetStreamOptions::default()
        },
    )
    .await
    .expect("a duplicate is acknowledged");
    assert!(repeat.duplicate);
    assert_eq!(repeat.sequence, first.sequence);

    for stale in [
        JetStreamOptions {
            expect_last_sequence: Some(0),
            ..JetStreamOptions::default()
        },
        JetStreamOptions {
            expect_last_subject_sequence: Some(7),
            ..JetStreamOptions::default()
        },
        JetStreamOptions {
            expect_last_message_id: Some("entry-0".into()),
            ..JetStreamOptions::default()
        },
    ] {
        let err = publish(b"2", stale.clone())
            .await
            .expect_err("the stream moved on");
        assert!(
            matches!(refusal(&err), NatsError::JetStream(_)),
            "{stale:?}: {err}"
        );
    }

    publish(
        b"2",
        JetStreamOptions {
            expect_last_sequence: Some(1),
            expect_last_subject_sequence: Some(1),
            expect_last_message_id: Some("entry-1".into()),
            ..JetStreamOptions::default()
        },
    )
    .await
    .expect("every expectation holds");

    assert_eq!(waiting(&mut consumer), [b"1".to_vec(), b"2".to_vec()]);
}

// Writing the JetStream protocol headers is the client's half of a publish, so a subscriber reads
// what the mount site declared and what the call site asked for, as the server saw it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_jetstream_settings_reach_the_message_as_protocol_headers() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(CoreSubject::new("orders.created"))
        .await
        .expect("subscribe");
    broker
        .publisher(JetStreamPublish::default().expect_stream("ORDERS"))
        .message(&raw(b"js"))
        .to("orders.created")
        .message_id("order-7")
        .expect_last_sequence(0)
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    let message = next_message(&mut stream).await;
    let headers = message.headers();
    assert_eq!(header(headers, "Nats-Expected-Stream"), Some("ORDERS"));
    assert_eq!(header(headers, "Nats-Msg-Id"), Some("order-7"));
    assert_eq!(header(headers, "Nats-Expected-Last-Sequence"), Some("0"));
    assert_eq!(header(headers, "Nats-Expected-Last-Msg-Id"), None);
}

// ------------------------------------------------------------------------------ what is refused

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_over_the_server_payload_limit_is_refused() {
    let broker = connected().await;
    let publisher = broker.publisher(NatsPublish);
    let payload = vec![0; 1024 * 1024 + 1];
    let err = publisher
        .message(&raw(payload.as_slice()))
        .to("orders")
        .publish()
        .await
        .expect_err("over the server's default max_payload");
    assert!(matches!(refusal(&err), NatsError::Publish(_)), "got {err}");
    publisher
        .message(&raw(vec![0; 1024 * 1024].as_slice()))
        .to("orders")
        .publish()
        .await
        .expect("at the limit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_with_no_nats_form_is_refused() {
    let broker = connected().await;
    let mut headers = HeaderMap::new();
    headers.insert("x-note", "line one\r\nline two");
    let err = broker
        .publisher(NatsPublish)
        .message(&raw(b"x"))
        .to("orders")
        .with_headers(headers)
        .publish()
        .await
        .expect_err("a header value is one line");
    assert!(err.to_string().contains("x-note"), "got {err}");
}

// A publisher paired before the shutdown aliases the transport and outlives it, so it must report
// the closed connection rather than route into a dead one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publisher_errors_after_shutdown() {
    let broker = connected().await;
    let publisher = broker.publisher(NatsPublish);

    broker.shutdown().await.expect("shutdown");

    let err = publisher
        .message(&raw(b"too late"))
        .to("orders.created")
        .publish()
        .await
        .expect_err("publishing through a closed transport must fail");
    assert!(
        matches!(refusal(&err), NatsError::Closed { subject } if subject == "orders.created"),
        "the error must name the subject it could not reach, got: {err}",
    );
}

// The closed broker reports what the connection carried, as a drained client does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_closed_broker_reports_what_the_connection_carried() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(CoreSubject::new("counted"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(NatsPublish);
    for subject in ["counted", "unheard"] {
        publisher
            .message(&raw(b"x"))
            .to(subject)
            .publish()
            .await
            .expect("publish");
    }
    assert_eq!(waiting(&mut subscriber).len(), 1);
    drop(subscriber);

    let closed = broker.shutdown().await.expect("shutdown");
    assert_eq!(
        (
            closed.messages_sent(),
            closed.messages_received(),
            closed.connects()
        ),
        (2, 1, 1)
    );
}

// `no_echo` keeps a connection's own publishes from its own subscriptions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_without_echo_does_not_hear_itself() {
    let broker = NatsBroker::new(URL)
        .with_options(ConnectOptions::new().no_echo())
        .connect_in_process()
        .await
        .expect("connect in process");
    let mut subscriber = broker
        .subscribe_with(CoreSubject::new("orders"))
        .await
        .expect("subscribe");

    broker
        .publisher(NatsPublish)
        .message(&raw(b"mine"))
        .to("orders")
        .publish()
        .await
        .expect("publish");
    assert_eq!(waiting(&mut subscriber), Vec::<Vec<u8>>::new());
}

// ------------------------------------------------------------------------------ request and reply

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn request_reply_round_trip() {
    let broker = connected().await;
    let mut responder = broker
        .subscribe_with(CoreSubject::new("echo"))
        .await
        .expect("subscribe echo");
    let responder_publisher = broker.publisher(NatsPublish);
    let requester = broker.publisher(NatsRequest);

    let hello = request(b"hello");
    let request = requester
        .message(&hello)
        .to("echo")
        .timeout(Duration::from_secs(1))
        .request()
        .response();
    let answer = async {
        let mut stream = Box::pin(responder.stream());
        let req = next_message(&mut stream).await;
        let reply_to = req
            .headers()
            .reply_to()
            .expect("a request carries its inbox")
            .to_owned();
        assert!(reply_to.starts_with("_INBOX."), "got {reply_to}");
        let payload = format!("reply:{}", String::from_utf8_lossy(req.payload()));
        responder_publisher
            .message(&raw(payload.as_bytes()))
            .to(&reply_to)
            .publish()
            .await
            .expect("reply");
    };
    let (reply, ()) = tokio::join!(request, answer);
    assert_eq!(reply.expect("reply").bytes(), b"reply:hello");
}

// A request to a subject nobody subscribes to is answered by the server at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_nobody_subscribes_to_has_no_responders() {
    let broker = connected().await;
    let err = broker
        .publisher(NatsRequest)
        .message(&request(b"hi"))
        .to("echo.absent")
        .timeout(Duration::from_mins(1))
        .request()
        .response()
        .await
        .expect_err("no responders");
    // The request left, and the server reported that nobody serves the subject.
    assert!(matches!(err, RequestError::Failed(_)), "got {err}");
    assert!(err.to_string().contains("no responders"), "got {err}");
}

#[tokio::test(start_paused = true)]
async fn a_request_nobody_answers_times_out() {
    let broker = connected().await;
    let _silent = broker
        .subscribe_with(CoreSubject::new("echo.silent"))
        .await
        .expect("subscribe");
    let err = broker
        .publisher(NatsRequest)
        .message(&request(b"hi"))
        .to("echo.silent")
        .timeout(Duration::from_millis(50))
        .request()
        .response()
        .await
        .expect_err("must time out");
    assert!(matches!(err, RequestError::TimedOut), "got {err}");
}

// ------------------------------------------------------------------------------ what a delivery carries

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn headers_are_propagated_to_subscribers() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(CoreSubject::new("orders"))
        .await
        .expect("subscribe");

    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/json");
    headers.insert("correlation-id", "abc-1");
    broker
        .publisher(NatsPublish)
        .message(&raw(b"{}"))
        .to("orders")
        .with_headers(headers)
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    let msg = next_message(&mut stream).await;
    assert_eq!(msg.headers().content_type(), Some("application/json"));
    assert_eq!(msg.headers().correlation_id(), Some("abc-1"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_key_header_is_surfaced() {
    let broker = connected().await;
    let mut sub = broker
        .subscribe_with(CoreSubject::new("events"))
        .await
        .expect("subscribe");
    let mut headers = HeaderMap::new();
    headers.insert(PARTITION_KEY_HEADER, "tenant-a");
    let publisher = broker.publisher(NatsPublish);
    publisher
        .message(&raw(b"keyed"))
        .to("events")
        .with_headers(headers)
        .publish()
        .await
        .expect("publish");
    publisher
        .message(&raw(b"bare"))
        .to("events")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(sub.stream());
    let keyed = next_message(&mut stream).await;
    assert_eq!(
        Partitioned::partition_key(&keyed),
        Some(b"tenant-a".as_slice())
    );
    let bare = next_message(&mut stream).await;
    assert_eq!(Partitioned::partition_key(&bare), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broker_observes_published_log() {
    let broker = connected().await;
    let publisher = broker.publisher(NatsPublish);
    for payload in [b"first".as_slice(), b"second"] {
        publisher
            .message(&raw(payload))
            .to("events")
            .publish()
            .await
            .expect("publish");
    }

    let observed = expect_published(&broker, "events", 2, WAIT).await;
    assert_eq!(observed.len(), 2);
    assert_eq!(observed[0].payload(), b"first");
    assert_eq!(observed[1].payload(), b"second");
}

/// The transport answers the way `async-nats` answers: it keeps the payload, so the buffer the
/// framework wrote reaches the log rather than a copy of it. Content equality cannot tell the two
/// apart, so the assertion is on the address.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_payload_is_the_buffer_the_framework_wrote() {
    let broker = connected().await;
    let payload = BytesMut::from(&b"first"[..]);
    let written_at = payload.as_ptr();
    broker
        .publisher(NatsPublish)
        .send(
            OutgoingMessage::produced("events", payload),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("publish");

    let observed = expect_published(&broker, "events", 1, WAIT).await;
    assert_eq!(observed[0].payload().as_ptr(), written_at);
}

// ------------------------------------------------------------------------------ streams and batches

// The runtime and the conformance helpers re-enter `stream()` per call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_can_be_reentered() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_with(CoreSubject::new("orders"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(NatsPublish);

    publisher
        .message(&raw(b"one"))
        .to("orders")
        .publish()
        .await
        .expect("publish one");
    {
        let mut stream = Box::pin(subscriber.stream());
        assert_eq!(next_payload(&mut stream).await, b"one");
    }
    publisher
        .message(&raw(b"two"))
        .to("orders")
        .publish()
        .await
        .expect("publish two");
    let mut stream = Box::pin(subscriber.stream());
    assert_eq!(next_payload(&mut stream).await, b"two");
}

// A Core batch is assembled on the client exactly as against a server: up to the size, closed
// early by the client's short deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_core_batch_is_capped_by_the_size_the_stream_is_opened_with() {
    let broker = connected().await;
    let publisher = broker.publisher(NatsPublish);
    let mut sub = broker
        .subscribe_with(CoreSubject::new("batch.order"))
        .await
        .expect("subscribe");
    for i in 0u8..5 {
        publisher
            .message(&raw([i]))
            .to("batch.order")
            .publish()
            .await
            .expect("publish");
    }

    let batches = pin!(sub.batches(nonzero!(3)));
    let mut batches = Lent::new(batches);
    let mut sizes = Vec::new();
    let mut payloads = Vec::new();
    while payloads.len() < 5 {
        let batch = tokio::time::timeout(WAIT, batches.next())
            .await
            .expect("batch within timeout")
            .expect("stream has next")
            .expect("ok batch");
        sizes.push(batch.len());
        payloads.extend(batch.iter().map(|msg| msg.payload().to_vec()));
    }
    assert_eq!(sizes, [3, 2]);
    assert_eq!(payloads, (0u8..5).map(|i| vec![i]).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_jetstream_batch_hands_over_what_the_consumer_has() {
    let broker = connected().await;
    let publisher = broker.publisher(NatsPublish);
    let mut sub = broker
        .subscribe_with(JetStreamSubject::new("batch.js", "BATCH"))
        .await
        .expect("subscribe");
    for i in 0u8..5 {
        publisher
            .message(&raw([i]))
            .to("batch.js")
            .publish()
            .await
            .expect("publish");
    }

    let batches = pin!(sub.batches(nonzero!(4)));
    let mut batches = Lent::new(batches);
    let batch = tokio::time::timeout(WAIT, batches.next())
        .await
        .expect("batch within timeout")
        .expect("stream has next")
        .expect("ok batch");
    assert_eq!(batch.len(), 4);
    for msg in batch {
        msg.ack().await.expect("ack");
    }
}

// ------------------------------------------------------------------------------ the production app

#[derive(Serialize, Deserialize, PartialEq, Debug, Outgoing)]
struct Order {
    id: u64,
}

#[subscriber("orders")]
async fn ack_order(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

#[subscriber(JetStreamSubject::new("orders.durable", "ORDERS").durable("worker"))]
async fn durable_order(order: &Order) -> HandlerOutcome {
    let _ = order;
    HandlerOutcome::ack()
}

/// Counts how many times the retry handler ran, wired as typed app state.
#[derive(Clone, Default)]
struct Attempts(Arc<AtomicUsize>);

// A stream consumer, because a requeue is a `JetStream` settlement: a Core subject refuses it.
#[subscriber(JetStreamSubject::new("retry", "RETRIES").durable("retrier"))]
async fn retry_then_ack(order: &Order, ctx: &mut Context<'_, (), Attempts>) -> HandlerOutcome {
    let _ = order;
    if ctx.state().0.fetch_add(1, Ordering::SeqCst) == 0 {
        HandlerOutcome::retry()
    } else {
        HandlerOutcome::ack()
    }
}

/// The service's app, as `main` builds it.
fn app() -> impl App<State = Attempts> {
    RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, std::convert::Infallible>(Attempts::default()))
        .with_broker(NatsBroker::new(URL), |b| {
            b.include(ack_order)
                .include(durable_order)
                .include(retry_then_ack)
        })
}

// The harness connects the production broker in process, and a publish drives the reaction to
// quiescence (every delivery counted in flight has settled) before it returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_app_drives_the_production_app_to_quiescence() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<NatsBroker>()
        .message(&Order { id: 1 })
        .to("orders")
        .publish()
        .await
        .expect("publish");
    tb.broker::<NatsBroker>()
        .subscriber("orders")
        .assert_called_once()
        .with(&Order { id: 1 })
        .settled(HandlerOutcome::ack());

    tb.broker::<NatsBroker>()
        .message(&Order { id: 2 })
        .to("orders.durable")
        .publish()
        .await
        .expect("publish");
    tb.broker::<NatsBroker>()
        .subscriber("orders.durable")
        .assert_called_once()
        .with(&Order { id: 2 })
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

// A requeue re-enqueues a fresh delivery, so the harness still reaches quiescence: the second
// delivery's ack balances the count. The handler is called exactly twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_app_requeue_stays_balanced() {
    let tb = TestApp::start(app()).await.expect("start");

    tb.broker::<NatsBroker>()
        .message(&Order { id: 7 })
        .to("retry")
        .publish()
        .await
        .expect("publish");
    tb.broker::<NatsBroker>()
        .subscriber("retry")
        .assert_called(2)
        .settled(HandlerOutcome::ack());

    tb.shutdown().await.expect("shutdown");
}

// ------------------------------------------------------------------------------ pending responses

#[tokio::test(start_paused = true)]
async fn a_response_that_came_before_the_wait_is_kept() {
    let broker = connected().await;
    let mut responder = broker
        .subscribe_with(CoreSubject::new("echo.early"))
        .await
        .expect("subscribe");
    let requester = broker.publisher(NatsRequest);
    let pending = requester
        .message(&request(b"ping"))
        .to("echo.early")
        .timeout(Duration::from_millis(50))
        .request()
        .await
        .expect("sent");

    let heard = next_message(&mut Box::pin(responder.stream())).await;
    broker
        .publisher(NatsPublish)
        .message(&raw(b"pong"))
        .to(heard.headers().reply_to().expect("an inbox"))
        .publish()
        .await
        .expect("respond");
    // Past the time the request was given: what is already here is still its response.
    tokio::time::advance(Duration::from_secs(1)).await;

    let response = pending.response().await.expect("kept");
    assert_eq!(response.bytes(), b"pong");
}

#[tokio::test]
async fn dropping_a_pending_response_unsubscribes_its_inbox() {
    let broker = connected().await;
    let mut responder = broker
        .subscribe_with(CoreSubject::new("echo.dropped"))
        .await
        .expect("subscribe");
    let requester = broker.publisher(NatsRequest);
    let pending = requester
        .message(&request(b"ping"))
        .to("echo.dropped")
        .request()
        .await
        .expect("sent");
    let heard = next_message(&mut Box::pin(responder.stream())).await;
    let inbox = heard.headers().reply_to().expect("an inbox").to_owned();

    drop(pending);
    broker
        .publisher(NatsPublish)
        .message(&raw(b"pong"))
        .to(&inbox)
        .publish()
        .await
        .expect("a response nobody waits for is still accepted");

    drop(responder);
    let closed = broker.shutdown().await.expect("shutdown");
    // The request reached its responder; the response reached nobody.
    assert_eq!(closed.messages_received(), 1);
}

#[tokio::test]
async fn a_request_waiting_when_the_connection_goes_fails_with_closed() {
    let broker = connected().await;
    let _silent = broker
        .subscribe_with(CoreSubject::new("echo.lost"))
        .await
        .expect("subscribe");
    let requester = broker.publisher(NatsRequest);
    let pending = requester
        .message(&request(b"ping"))
        .to("echo.lost")
        .request()
        .await
        .expect("sent");

    broker.shutdown().await.expect("shutdown");

    let err = pending
        .response()
        .await
        .expect_err("the connection is gone");
    assert!(
        matches!(err, RequestError::Failed(NatsError::Closed { .. })),
        "got {err}"
    );
}

#[tokio::test(start_paused = true)]
async fn the_time_of_a_request_counts_from_its_sending() {
    let broker = connected().await;
    let _silent = broker
        .subscribe_with(CoreSubject::new("echo.late"))
        .await
        .expect("subscribe");
    let requester = broker.publisher(NatsRequest);
    let pending = requester
        .message(&request(b"ping"))
        .to("echo.late")
        .timeout(Duration::from_millis(50))
        .request()
        .await
        .expect("sent");
    tokio::time::advance(Duration::from_millis(100)).await;

    let waiting = tokio::time::Instant::now();
    let err = pending.response().await.expect_err("time is up");

    assert!(matches!(err, RequestError::TimedOut), "got {err}");
    assert_eq!(waiting.elapsed(), Duration::ZERO);
}

#[tokio::test]
async fn a_refused_request_keeps_its_error() {
    let broker = connected().await;
    let requester = broker.publisher(NatsRequest);
    let mut headers = HeaderMap::new();
    headers.insert("x-note", "two\nlines");

    let err = requester
        .message(&request(b"ping"))
        .to("echo.refused")
        .with_headers(headers)
        .request()
        .await
        .expect_err("a header with a newline has no NATS form");
    let RequestError::NotSent(err) = err else {
        panic!("the request never left, got {err}");
    };
    assert!(
        matches!(refusal(&err), NatsError::Publish(_)) && err.to_string().contains("x-note"),
        "got {err}"
    );

    broker.shutdown().await.expect("shutdown");
    let err = requester
        .message(&request(b"ping"))
        .to("echo.refused")
        .request()
        .await
        .expect_err("the broker has shut down");
    let RequestError::NotSent(err) = err else {
        panic!("the request never left, got {err}");
    };
    assert!(
        matches!(refusal(&err), NatsError::Closed { .. }),
        "got {err}"
    );
}

// What the crate does with a delivery the consumer will not repeat, on the production app. The
// live suite holds the server to the same counts.

/// The consumer stops at three, before the registration's cap of five.
#[subscriber(JetStreamSubject::new("spent.named", "SPENT")
    .durable("named")
    .max_deliver(nonzero!(3u32)))]
async fn spent_at_the_limit(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry()
}

/// The registration's cap of two is reached before the consumer's limit.
#[subscriber(JetStreamSubject::new("spent.capped", "SPENT")
    .durable("capped")
    .max_deliver(nonzero!(5u32)))]
async fn spent_at_the_cap(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry()
}

#[subscriber(JetStreamSubject::new("spent.delayed", "SPENT")
    .durable("delayed")
    .max_deliver(nonzero!(1u32)))]
async fn spent_at_once(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(Duration::from_secs(60))
}

#[subscriber(JetStreamSubject::new("spent.silent", "SPENT")
    .durable("silent")
    .max_deliver(nonzero!(2u32)))]
async fn spent_with_nowhere_to_go(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry()
}

#[subscriber(JetStreamSubject::new("spent.refused", "SPENT")
    .durable("refused")
    .max_deliver(nonzero!(3u32)))]
async fn spent_with_a_refused_letter(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry()
}

#[tokio::test(start_paused = true)]
async fn a_spent_delivery_ends_in_one_dead_letter() -> Result<(), Box<dyn std::error::Error>> {
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(URL), |b| {
            b.include(spent_at_the_limit)
                .max_attempts(nonzero!(5u32))
                .dead_letter("spent.named.dead")
                .include(spent_at_the_cap)
                .max_attempts(nonzero!(2u32))
                .dead_letter("spent.capped.dead")
                .include(spent_at_once)
                .dead_letter("spent.delayed.dead")
                .include(spent_with_nowhere_to_go)
        });
    let tb = TestApp::start(app).await?;
    let cases = [
        ("spent.named", 3),
        ("spent.capped", 2),
        ("spent.delayed", 1),
        ("spent.silent", 2),
    ];
    for (subject, _) in cases {
        tb.broker::<NatsBroker>()
            .message(&Order { id: 7 })
            .to(subject)
            .publish()
            .await?;
    }
    // Long past the delay and the ack wait: nothing comes back.
    tb.advance(Duration::from_secs(120)).await?;

    let broker = tb.broker::<NatsBroker>();
    for (subject, deliveries) in cases {
        broker.subscriber(subject).assert_called(deliveries);
    }
    for dead in [
        "spent.named.dead",
        "spent.capped.dead",
        "spent.delayed.dead",
    ] {
        broker
            .published::<Order>(dead)
            .assert_called_once()
            .with(&Order { id: 7 });
    }
    tb.shutdown().await?;
    Ok(())
}

// A letter the server refuses leaves the original unacknowledged, so the consumer redelivers it
// after its ack wait, and no more than its limit allows.
#[tokio::test(start_paused = true)]
async fn a_refused_letter_is_tried_again_up_to_the_limit() -> Result<(), Box<dyn std::error::Error>>
{
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(URL), |b| {
            b.include(spent_with_a_refused_letter)
                .max_attempts(nonzero!(1u32))
                .dead_letter("not a subject")
        });
    let tb = TestApp::start(app).await?;
    tb.broker::<NatsBroker>()
        .message(&Order { id: 1 })
        .to("spent.refused")
        .publish()
        .await?;
    // One ack wait per redelivery, and two more for any the consumer should not make.
    for _ in 0..4 {
        tb.advance(Duration::from_secs(31)).await?;
    }

    tb.broker::<NatsBroker>()
        .subscriber("spent.refused")
        .assert_called(3);
    tb.shutdown().await?;
    Ok(())
}

/// A durable keeps the limit it has until a subscription names another, and an unsettled delivery
/// stops at it too.
#[tokio::test(start_paused = true)]
async fn an_unsettled_delivery_stops_at_the_consumers_limit() {
    let broker = connected().await;
    let named = JetStreamSubject::new("orders.limited", "ORDERS").durable("limited");
    drop(
        broker
            .subscribe_with(named.clone().max_deliver(nonzero!(2u32)))
            .await
            .expect("subscribe"),
    );
    let mut subscriber = broker.subscribe_with(named).await.expect("subscribe again");
    broker
        .publisher(NatsPublish)
        .message(&raw(b"once"))
        .to("orders.limited")
        .publish()
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    for _ in 0..2 {
        drop(next_message(&mut stream).await);
        tokio::time::sleep(Duration::from_secs(31)).await;
    }
    assert!(
        !has_waiting(&mut stream),
        "the consumer delivers it no more"
    );
}

#[subscriber(JetStreamSubject::new("spent.unbounded", "SPENT").durable("unbounded"))]
async fn never_spent(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(JetStreamSubject::new("spent.free", "SPENT").durable("free"))]
async fn free_at_once(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry()
}

#[subscriber(JetStreamSubject::new("spent.later", "SPENT").durable("later"))]
async fn free_later(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(Duration::from_secs(60))
}

#[subscriber(JetStreamSubject::new("spent.lost", "SPENT").durable("lost"))]
async fn free_with_a_refused_letter(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry()
}

// With nothing to bound the deliveries a retry at once would loop, so it takes the dead letter.
// A delayed retry is waited for and comes back.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_nothing_bounds_takes_a_retry_at_once_and_not_a_delayed_one()
-> Result<(), Box<dyn std::error::Error>> {
    let (log, _guard) = Log::capture();
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(URL), |b| {
            b.include(free_at_once)
                .dead_letter("spent.free.dead")
                .include(free_later)
                .dead_letter("spent.later.dead")
        });
    let tb = TestApp::start(app).await?;
    for subject in ["spent.free", "spent.later"] {
        tb.broker::<NatsBroker>()
            .message(&Order { id: 7 })
            .to(subject)
            .publish()
            .await?;
    }
    for _ in 0..3 {
        tb.advance(Duration::from_secs(60)).await?;
    }

    let broker = tb.broker::<NatsBroker>();
    broker.subscriber("spent.free").assert_called_once();
    broker
        .published::<Order>("spent.free.dead")
        .assert_called_once()
        .with(&Order { id: 7 });
    broker.subscriber("spent.later").assert_called(4);
    broker
        .published::<Order>("spent.later.dead")
        .assert_not_called();
    assert_eq!(log.lines("WARN", "exhausted"), Vec::<String>::new());
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_refused_letter_nothing_bounds_is_sent_again() -> Result<(), Box<dyn std::error::Error>> {
    let (log, _guard) = Log::capture();
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(URL), |b| {
            b.include(free_with_a_refused_letter)
                .dead_letter("not a subject")
        });
    let tb = TestApp::start(app).await?;
    tb.broker::<NatsBroker>()
        .message(&Order { id: 1 })
        .to("spent.lost")
        .publish()
        .await?;
    for _ in 0..3 {
        tb.advance(Duration::from_secs(31)).await?;
    }

    tb.broker::<NatsBroker>()
        .subscriber("spent.lost")
        .assert_called(4);
    assert_eq!(log.lines("WARN", "it comes back").len(), 4);
    tb.shutdown().await?;
    Ok(())
}

/// A dead letter that nothing bounds is said at start, and the service starts.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_nothing_bounds_is_warned_about_at_start()
-> Result<(), Box<dyn std::error::Error>> {
    let (log, _guard) = Log::capture();
    let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(NatsBroker::new(URL), |b| {
            b.include(never_spent).dead_letter("spent.unbounded.dead")
        });
    let tb = TestApp::start(app).await?;

    let warned = log.lines("WARN", "nothing bounds the deliveries");
    assert_eq!(warned.len(), 1, "{warned:?}");
    for part in [
        "spent.unbounded",
        "\"unbounded\"",
        "spent.unbounded.dead",
        "max_deliver",
        "at once",
        "never ends",
    ] {
        assert!(warned[0].contains(part), "no {part} in {}", warned[0]);
    }
    tb.shutdown().await?;
    Ok(())
}
