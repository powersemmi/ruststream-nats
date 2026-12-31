//! What a [`JetStreamSubject`] asks the server for, read back from the consumer the server
//! created.
//!
//! Every setting on the descriptor is a field of a `JetStream` consumer, and the server is the
//! only place that can say which value it actually holds. So each test here names a setting,
//! opens the subscription, and asserts twice: the consumer's own configuration carries the value,
//! and the deliveries behave the way that value promises. A descriptor that names nothing is
//! asserted the same way, because the defaults this crate documents are its own and differ from
//! the server's.
//!
//! Skipped unless `NATS_TEST_URL` is set (see `integration_nats.rs` for how to run).

use std::collections::HashMap;
use std::io;
use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use async_nats::ConnectOptions;
use async_nats::jetstream::consumer::{AckPolicy, ReplayPolicy, pull, push};
use async_nats::jetstream::response::Response;
use async_nats::jetstream::stream::ConsumerLimits;
use futures::{FutureExt, Stream, StreamExt};
use ruststream::{Broker, IncomingMessage, Settle, Subscriber, nonzero};
use ruststream_nats::{
    ConnectedNatsBroker, CoreWildcard, DeliverPolicy, JetStreamSubject, NatsBroker, NatsError,
    NatsMessage, NonZeroDuration,
};
use serde_json::Value;
use tokio::runtime::Builder;
use tokio::task::block_in_place;
use tokio::time::timeout;

use crate::fixtures::{
    JetStreamFixture, connect_or_skip, consumer_info, next_delivery, until_consumer,
};

/// How long a delivery that is expected may take to arrive.
const WAIT: Duration = Duration::from_secs(5);
/// How long a delivery that must not arrive is waited for before the subject is called quiet.
const IDLE: Duration = Duration::from_millis(400);
/// The defaults this crate documents for a descriptor that names no window and no cap. The cap
/// differs from the server's own default of 1000, which is what makes it visible in the consumer
/// the server created.
const DEFAULT_ACK_WAIT: Duration = Duration::from_secs(30);
const DEFAULT_MAX_ACK_PENDING: i64 = 1024;

/// Asserts that nothing arrives on `stream` within [`IDLE`].
async fn stays_quiet<S>(stream: &mut S, why: &str)
where
    S: Stream<Item = Result<NatsMessage, NatsError>> + Unpin,
{
    if let Ok(Some(Ok(msg))) = timeout(IDLE, stream.next()).await {
        panic!(
            "{why}, but a delivery of {:?} arrived",
            String::from_utf8_lossy(msg.payload())
        );
    }
}

// Every setting the descriptor carries is a field of the consumer the server created, so the
// server is asked what it holds. The negative half is the descriptor that names nothing: the
// defaults it gets are this crate's, and the cap makes that visible, since a server left to
// itself writes 1000.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_settings_a_descriptor_names_reach_the_consumer_the_server_created() {
    let Some(fx) = JetStreamFixture::open("consumer", "config").await else {
        return;
    };

    let named = fx
        .consumer("named")
        .durable("it-configured")
        .filter_subject(fx.subject("named"))
        .ack_wait(NonZeroDuration::from_secs(nonzero!(2)))
        .max_ack_pending(7)
        .deliver_policy(DeliverPolicy::New);
    let subscriber = fx
        .connected
        .subscribe_with(named)
        .await
        .expect("consumer create failed");

    let config = consumer_info(&fx.connected, &fx.stream, "it-configured")
        .await
        .config;
    assert_eq!(config.durable_name.as_deref(), Some("it-configured"));
    assert_eq!(config.filter_subject, fx.subject("named"));
    assert_eq!(config.ack_wait, Duration::from_secs(2));
    assert_eq!(config.max_ack_pending, 7);
    assert_eq!(config.deliver_policy, DeliverPolicy::New);
    drop(subscriber);

    let plain = fx.consumer("plain").durable("it-default");
    let subscriber = fx
        .connected
        .subscribe_with(plain)
        .await
        .expect("consumer create failed");

    let config = consumer_info(&fx.connected, &fx.stream, "it-default")
        .await
        .config;
    assert_eq!(
        config.ack_wait, DEFAULT_ACK_WAIT,
        "a descriptor that names no window gets the documented 30 seconds",
    );
    assert_eq!(
        config.max_ack_pending, DEFAULT_MAX_ACK_PENDING,
        "a descriptor that names no cap gets this crate's 1024, not the server's own default",
    );
    assert_eq!(config.deliver_policy, DeliverPolicy::All);
    assert_eq!(
        config.filter_subject,
        fx.subject("plain"),
        "the filter defaults to the subject the descriptor was constructed with",
    );
    drop(subscriber);

    fx.teardown().await;
}

// The delivery policy decides where a newly created consumer starts, which is only observable
// against a stream that already holds something: `New` must skip what is there and `All` must
// replay it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_consumer_starts_where_the_deliver_policy_says() {
    let Some(fx) = JetStreamFixture::open("consumer", "policy").await else {
        return;
    };
    fx.publish("events", b"before").await;

    let mut fresh = fx
        .connected
        .subscribe_with(
            fx.consumer("events")
                .durable("it-only-new")
                .deliver_policy(DeliverPolicy::New),
        )
        .await
        .expect("consumer create failed");
    {
        let mut stream = std::pin::pin!(fresh.stream());
        stays_quiet(
            &mut stream,
            "a consumer starting at New must skip the stream's history",
        )
        .await;

        fx.publish("events", b"after").await;
        let msg = next_delivery(&mut stream, WAIT).await;
        assert_eq!(
            msg.payload(),
            b"after",
            "the first delivery must be the message published after the consumer was created",
        );
        msg.ack().await.expect("ack failed");
    }
    drop(fresh);

    // The same stream, read by a consumer that names no policy: the default replays everything.
    let mut replay = fx
        .connected
        .subscribe_with(fx.consumer("events").durable("it-replays"))
        .await
        .expect("consumer create failed");
    {
        let mut stream = std::pin::pin!(replay.stream());
        let msg = next_delivery(&mut stream, WAIT).await;
        assert_eq!(
            msg.payload(),
            b"before",
            "the default policy replays the stream from its first message",
        );
        msg.ack().await.expect("ack failed");
    }
    drop(replay);

    fx.teardown().await;
}

// The ack window is the server's own timer: a delivery left unsettled comes back once it runs
// out, and the server counts that as a redelivery. What is timed is the redelivery arriving, so
// no sleep takes part.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unacknowledged_delivery_comes_back_after_the_ack_wait() {
    const ACK_WAIT: Duration = Duration::from_secs(1);

    let Some(fx) = JetStreamFixture::open("consumer", "ackwait").await else {
        return;
    };
    fx.publish("slow", b"unsettled").await;

    let mut consumer = fx
        .connected
        .subscribe_with(
            fx.consumer("slow")
                .durable("it-ack-wait")
                .ack_wait(NonZeroDuration::from_secs(nonzero!(1))),
        )
        .await
        .expect("consumer create failed");

    {
        let mut stream = std::pin::pin!(consumer.stream());
        // Taken before the receipt: the window opens when the server sends the delivery, so an
        // instant taken after it has arrived measures less than the window.
        let requested_at = Instant::now();
        let first = next_delivery(&mut stream, WAIT).await;
        assert_eq!(first.redelivery_count(), Some(1));
        // Dropped without settling: the window is what brings it back, not a negative
        // acknowledgement.
        drop(first);

        let again = next_delivery(&mut stream, WAIT).await;
        let elapsed = requested_at.elapsed();
        assert!(
            elapsed >= ACK_WAIT,
            "the redelivery came back after {elapsed:?}, before the {ACK_WAIT:?} window elapsed",
        );
        assert_eq!(again.payload(), b"unsettled");
        assert_eq!(
            again.redelivery_count(),
            Some(2),
            "an expired window counts as a redelivery, exactly as a nack does",
        );
        again.ack().await.expect("ack failed");
    }

    let info = until_consumer(
        &fx.connected,
        &fx.stream,
        "it-ack-wait",
        "the redelivery it made",
        WAIT,
        |info| info.num_redelivered > 0 || info.ack_floor.stream_sequence > 0,
    )
    .await;
    assert!(
        info.config.ack_wait == ACK_WAIT,
        "the window the descriptor named must be the consumer's own",
    );

    drop(consumer);
    fx.teardown().await;
}

// A filter narrows a consumer to part of its stream. The stream keeps both messages, so the one
// outside the filter is proved absent from the subscription rather than absent from the server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filtered_consumer_reads_only_the_subject_its_filter_names() {
    let Some(fx) = JetStreamFixture::open("consumer", "filter").await else {
        return;
    };

    let mut consumer = fx
        .connected
        .subscribe_with(
            JetStreamSubject::new(format!("{}.>", fx.base), fx.stream.clone())
                .durable("it-filtered")
                .filter_subject(fx.subject("kept")),
        )
        .await
        .expect("consumer create failed");

    fx.publish("skipped", b"not for this consumer").await;
    fx.publish("kept", b"for this consumer").await;

    {
        let mut stream = std::pin::pin!(consumer.stream());
        let msg = next_delivery(&mut stream, WAIT).await;
        assert_eq!(msg.payload(), b"for this consumer");
        msg.ack().await.expect("ack failed");
        stays_quiet(
            &mut stream,
            "the filtered-out subject must not reach this consumer",
        )
        .await;
    }

    let info = until_consumer(
        &fx.connected,
        &fx.stream,
        "it-filtered",
        "the acknowledgement it took",
        WAIT,
        |info| info.num_ack_pending == 0,
    )
    .await;
    assert_eq!(
        info.num_pending, 0,
        "the consumer has nothing left to deliver, though the stream still holds both messages",
    );
    let stream_messages = fx
        .connected
        .jetstream()
        .get_stream(&fx.stream)
        .await
        .expect("get_stream failed")
        .info()
        .await
        .expect("stream info failed")
        .state
        .messages;
    assert_eq!(
        stream_messages, 2,
        "the filter is the consumer's, so the stream keeps the message it filtered out",
    );

    drop(consumer);
    fx.teardown().await;
}

// The cap on in-flight unacknowledged deliveries is the server's back-pressure: with one allowed,
// a second message waits for the first to be acknowledged. Both halves are asserted, so a cap
// that never reached the server would fail here rather than pass by arriving in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_ack_pending_caps_the_deliveries_in_flight() {
    let Some(fx) = JetStreamFixture::open("consumer", "pending").await else {
        return;
    };
    fx.publish("queue", b"first").await;
    fx.publish("queue", b"second").await;

    let mut consumer = fx
        .connected
        .subscribe_with(
            fx.consumer("queue")
                .durable("it-one-in-flight")
                .max_ack_pending(1),
        )
        .await
        .expect("consumer create failed");

    {
        let mut stream = std::pin::pin!(consumer.stream());
        let first = next_delivery(&mut stream, WAIT).await;
        assert_eq!(first.payload(), b"first");
        stays_quiet(
            &mut stream,
            "one unacknowledged delivery fills a cap of one, so the second must wait",
        )
        .await;

        let info = consumer_info(&fx.connected, &fx.stream, "it-one-in-flight").await;
        assert_eq!(
            info.num_ack_pending, 1,
            "the server holds one delivery open"
        );
        assert_eq!(info.num_pending, 1, "and keeps the other waiting");

        first.ack().await.expect("ack failed");
        let second = next_delivery(&mut stream, WAIT).await;
        assert_eq!(
            second.payload(),
            b"second",
            "the acknowledgement frees the cap and the next message follows",
        );
        second.ack().await.expect("ack failed");
    }

    drop(consumer);
    fx.teardown().await;
}

// A durable name is what makes the server keep a consumer's position, so a subscription that
// opens under the same name resumes rather than replays. A different name is a different
// consumer, and it replays from the start - which is what proves the first one resumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_consumer_resumes_where_it_left_off() {
    let Some(fx) = JetStreamFixture::open("consumer", "durable").await else {
        return;
    };
    fx.publish("log", b"one").await;

    let mut consumer = fx
        .connected
        .subscribe_with(fx.consumer("log").durable("it-durable"))
        .await
        .expect("consumer create failed");
    {
        let mut stream = std::pin::pin!(consumer.stream());
        let msg = next_delivery(&mut stream, WAIT).await;
        assert_eq!(msg.payload(), b"one");
        msg.ack().await.expect("ack failed");
    }
    drop(consumer);

    let info = until_consumer(
        &fx.connected,
        &fx.stream,
        "it-durable",
        "the acknowledgement it took",
        WAIT,
        |info| info.ack_floor.stream_sequence == 1,
    )
    .await;
    assert_eq!(
        info.config.durable_name.as_deref(),
        Some("it-durable"),
        "the consumer the server keeps is the named one",
    );

    fx.publish("log", b"two").await;
    let mut resumed = fx
        .connected
        .subscribe_with(fx.consumer("log").durable("it-durable"))
        .await
        .expect("consumer create failed");
    {
        let mut stream = std::pin::pin!(resumed.stream());
        let msg = next_delivery(&mut stream, WAIT).await;
        assert_eq!(
            msg.payload(),
            b"two",
            "the named consumer resumes past what it acknowledged",
        );
        msg.ack().await.expect("ack failed");
    }
    drop(resumed);

    let mut fresh = fx
        .connected
        .subscribe_with(fx.consumer("log").durable("it-fresh"))
        .await
        .expect("consumer create failed");
    {
        let mut stream = std::pin::pin!(fresh.stream());
        let msg = next_delivery(&mut stream, WAIT).await;
        assert_eq!(
            msg.payload(),
            b"one",
            "a consumer under another name has no position to resume from",
        );
        msg.ack().await.expect("ack failed");
    }
    drop(fresh);

    fx.teardown().await;
}

// A handler on a dedicated thread runs on that thread's own runtime. A consumer opened from such a
// runtime keeps its pull loop on the runtime the broker connected on, so it still delivers once
// the runtime it was opened from has stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consumer_opened_from_a_runtime_that_stopped_keeps_delivering() {
    let Some(fx) = JetStreamFixture::open("consumer", "foreign").await else {
        return;
    };
    let source = fx.consumer("opened");
    let opened = block_in_place(|| {
        thread::scope(|scope| {
            scope
                .spawn(|| {
                    let runtime = Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("a current-thread runtime must build");
                    let opened = runtime.block_on(fx.connected.subscribe_with(source));
                    drop(runtime);
                    opened
                })
                .join()
                .expect("the foreign runtime's thread panicked")
        })
    });
    let mut subscriber = opened.expect("consumer create failed");

    fx.publish("opened", b"after").await;
    {
        let mut stream = pin!(subscriber.stream());
        let msg = next_delivery(&mut stream, WAIT).await;
        assert_eq!(
            msg.payload(),
            b"after",
            "a consumer opened from a runtime that stopped must still deliver",
        );
        msg.ack().await.expect("ack failed");
    }
    drop(subscriber);

    fx.teardown().await;
}

/// The consumer's configuration as the server words it, fields the client has no name for
/// included.
async fn server_config(connected: &ConnectedNatsBroker, stream: &str, name: &str) -> Value {
    let response: Response<Value> = connected
        .jetstream()
        .request(
            format!("CONSUMER.INFO.{stream}.{name}"),
            &serde_json::json!({}),
        )
        .await
        .expect("CONSUMER.INFO failed");
    match response {
        Response::Ok(mut info) => info["config"].take(),
        Response::Err { error } => panic!("CONSUMER.INFO was refused: {error}"),
    }
}

/// Creates the consumer somebody other than the service made.
async fn operators_consumer<C>(fx: &JetStreamFixture, config: C)
where
    C: async_nats::jetstream::consumer::IntoConsumerConfig
        + async_nats::jetstream::consumer::FromConsumer,
{
    fx.connected
        .jetstream()
        .get_stream(&fx.stream)
        .await
        .expect("get_stream failed")
        .create_consumer(config)
        .await
        .expect("the operator's consumer was refused");
}

/// A consumer with every setting a pull consumer takes moved off its default.
fn tuned(fx: &JetStreamFixture, name: &str) -> pull::Config {
    pull::Config {
        durable_name: Some(name.to_owned()),
        description: Some("made by ops".to_owned()),
        metadata: HashMap::from([("owner".to_owned(), "ops".to_owned())]),
        filter_subject: fx.subject("tuned"),
        deliver_policy: DeliverPolicy::New,
        replay_policy: ReplayPolicy::Original,
        ack_wait: Duration::from_secs(7),
        max_deliver: 5,
        backoff: vec![Duration::from_secs(7), Duration::from_secs(9)],
        max_ack_pending: 17,
        max_waiting: 9,
        sample_frequency: 50,
        headers_only: true,
        max_batch: 10,
        max_bytes: 1 << 20,
        max_expires: Duration::from_secs(60),
        inactive_threshold: Duration::from_secs(3600),
        memory_storage: true,
        ..Default::default()
    }
}

/// The requests that create or change a consumer of the fixture's stream, as they pass.
async fn writes_to(fx: &JetStreamFixture) -> ruststream_nats::NatsSubscriber {
    fx.connected
        .subscribe_with(CoreWildcard::new(format!(
            "$JS.API.CONSUMER.CREATE.{}.>",
            fx.stream
        )))
        .await
        .expect("the watch on the JetStream API was refused")
}

/// How many of the requests seen so far could change a consumer that exists. A strict create, which
/// the server refuses when the consumer differs, is not one.
fn changes_among(writes: &mut ruststream_nats::NatsSubscriber) -> usize {
    let mut requests = pin!(writes.stream());
    let mut changes = 0;
    while let Some(Some(Ok(request))) = requests.next().now_or_never() {
        let body: Value = serde_json::from_slice(request.payload()).expect("a JSON request");
        if body["action"] != "create" {
            changes += 1;
        }
    }
    changes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_leaves_a_durable_consumer_as_somebody_else_made_it() {
    let Some(fx) = JetStreamFixture::open("consumer", "kept").await else {
        return;
    };
    operators_consumer(&fx, tuned(&fx, "it-kept")).await;
    let before = server_config(&fx.connected, &fx.stream, "it-kept").await;
    let mut writes = writes_to(&fx).await;

    let subscriber = fx
        .connected
        .subscribe_with(fx.consumer("tuned").durable("it-kept"))
        .await
        .expect("a consumer somebody else tuned stopped the service");

    assert_eq!(
        server_config(&fx.connected, &fx.stream, "it-kept").await,
        before
    );
    assert_eq!(
        changes_among(&mut writes),
        0,
        "a start with nothing new must write nothing"
    );
    drop(subscriber);
    fx.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_changes_only_what_the_descriptor_names() {
    let Some(fx) = JetStreamFixture::open("consumer", "named_only").await else {
        return;
    };
    let mut config = tuned(&fx, "it-named-only");
    // With a backoff the server takes the ack wait from it.
    config.backoff = Vec::new();
    operators_consumer(&fx, config).await;
    let mut expected = server_config(&fx.connected, &fx.stream, "it-named-only").await;
    expected["ack_wait"] = Value::from(3_000_000_000_u64);
    expected["max_ack_pending"] = Value::from(5);

    let subscriber = fx
        .connected
        .subscribe_with(
            fx.consumer("tuned")
                .durable("it-named-only")
                .ack_wait(NonZeroDuration::from_secs(nonzero!(3)))
                .max_ack_pending(5),
        )
        .await
        .expect("consumer update failed");

    assert_eq!(
        server_config(&fx.connected, &fx.stream, "it-named-only").await,
        expected
    );
    drop(subscriber);
    fx.teardown().await;
}

/// What the service logged while the guard lives.
#[derive(Clone, Default)]
pub(crate) struct Log(pub(crate) Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log lock").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_filter_the_service_moves_is_reported_once_with_both_values() {
    let Some(fx) = JetStreamFixture::open("consumer", "moved").await else {
        return;
    };
    operators_consumer(
        &fx,
        pull::Config {
            durable_name: Some("it-moved".to_owned()),
            filter_subject: fx.subject("orders.*"),
            ..Default::default()
        },
    )
    .await;
    let log = Log::default();
    let writer = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    );

    let subscriber = fx
        .connected
        .subscribe_with(fx.consumer("orders.new").durable("it-moved"))
        .await
        .expect("consumer update failed");

    let config = consumer_info(&fx.connected, &fx.stream, "it-moved")
        .await
        .config;
    assert_eq!(config.filter_subject, fx.subject("orders.new"));
    let logged = String::from_utf8(log.0.lock().expect("log lock").clone()).expect("utf-8");
    let warnings: Vec<&str> = logged
        .lines()
        .filter(|line| line.contains("WARN"))
        .collect();
    assert_eq!(warnings.len(), 1, "{logged}");
    for part in [
        "it-moved".to_owned(),
        fx.subject("orders.*"),
        fx.subject("orders.new"),
    ] {
        assert!(warnings[0].contains(&part), "no {part} in {}", warnings[0]);
    }
    drop(subscriber);
    fx.teardown().await;
}

// The crate acknowledges every delivery by itself, so a consumer that does not wait for that is
// one a requeue would silently lose messages on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consumer_of_another_kind_refuses_the_start() {
    let Some(fx) = JetStreamFixture::open("consumer", "kind").await else {
        return;
    };
    let mut writes = writes_to(&fx).await;
    for (name, policy) in [("it-none", AckPolicy::None), ("it-all", AckPolicy::All)] {
        operators_consumer(
            &fx,
            pull::Config {
                durable_name: Some(name.to_owned()),
                ack_policy: policy,
                filter_subject: fx.subject("kind"),
                ..Default::default()
            },
        )
        .await;
        let refused = fx
            .connected
            .subscribe_with(fx.consumer("kind").durable(name))
            .await
            .expect_err("a consumer that does not wait for each ack was accepted");
        println!("{name}: {refused:?}");
        let config = consumer_info(&fx.connected, &fx.stream, name).await.config;
        assert_eq!(config.ack_policy, policy);
    }

    operators_consumer(
        &fx,
        push::Config {
            durable_name: Some("it-push".to_owned()),
            deliver_subject: format!("elsewhere.{}", fx.stream),
            ack_policy: AckPolicy::Explicit,
            filter_subject: fx.subject("other"),
            ..Default::default()
        },
    )
    .await;
    let before = server_config(&fx.connected, &fx.stream, "it-push").await;
    while pin!(writes.stream()).next().now_or_never().is_some() {}
    let refused = fx
        .connected
        .subscribe_with(fx.consumer("kind").durable("it-push"))
        .await
        .expect_err("a push consumer was accepted");
    println!("it-push: {refused:?}");
    assert_eq!(
        server_config(&fx.connected, &fx.stream, "it-push").await,
        before
    );
    fx.teardown().await;
}

// Two replicas find no consumer at the same moment. One of them creates it, the other puts what it
// names into that one, so the outcome does not depend on who came first. The two name different
// settings, which is what a rollout of a new version looks like.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_starting_at_once_end_with_one_consumer_that_has_what_each_names() {
    let Some(fx) = JetStreamFixture::open("consumer", "replicas").await else {
        return;
    };
    let Some((_, other)) = connect_or_skip().await else {
        return;
    };
    for round in 0..20 {
        let name = format!("it-replica-{round}");
        let descriptor = || fx.consumer("replicas").durable(name.clone());
        let (first, second) = tokio::join!(
            fx.connected
                .subscribe_with(descriptor().ack_wait(NonZeroDuration::from_secs(nonzero!(9)))),
            other.subscribe_with(descriptor().max_ack_pending(5)),
        );
        first.expect("the first replica did not start");
        second.expect("the second replica did not start");

        let config = consumer_info(&fx.connected, &fx.stream, &name).await.config;
        assert_eq!(config.ack_wait, Duration::from_secs(9), "round {round}");
        assert_eq!(config.max_ack_pending, 5, "round {round}");
    }
    fx.teardown().await;
}

// A lookup of a name with a dot is a request nothing answers, so such a name has to be refused the
// way the server refuses it, at once and in its own words.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_name_the_server_refuses_is_reported_in_its_words() {
    let Some(fx) = JetStreamFixture::open("consumer", "name").await else {
        return;
    };
    let refused = fx
        .connected
        .subscribe_with(fx.consumer("name").durable("it.dotted"))
        .await
        .expect_err("a name with a dot was accepted");
    assert!(refused.to_string().contains("10017"), "{refused}");
    fx.teardown().await;
}

/// The stand's account that may not read a consumer, so a start that asks for one gets no answer.
async fn without_the_right_to_read(url: &str) -> ConnectedNatsBroker {
    as_user(url, "no-consumer-info").await
}

/// The stand's account `user`, whose password is its name.
async fn as_user(url: &str, user: &str) -> ConnectedNatsBroker {
    NatsBroker::new(url)
        .with_options(ConnectOptions::with_user_and_password(
            user.to_owned(),
            user.to_owned(),
        ))
        .connect()
        .await
        .expect("the stand has no such user")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_that_may_not_read_consumers_starts_on_one_it_creates() {
    let Some(fx) = JetStreamFixture::open("consumer", "norightabsent").await else {
        return;
    };
    let Some((url, _)) = connect_or_skip().await else {
        return;
    };
    let limited = without_the_right_to_read(&url).await;
    let mut subscriber = limited
        .subscribe_with(fx.consumer("norightabsent").durable("it-limited"))
        .await
        .expect("a consumer that does not exist was not created");

    fx.publish("norightabsent", b"one").await;
    let mut deliveries = pin!(subscriber.stream());
    let delivery = next_delivery(&mut deliveries, WAIT).await;
    assert_eq!(delivery.payload(), b"one");
    delivery.ack().await.expect("ack failed");

    let config = consumer_info(&fx.connected, &fx.stream, "it-limited")
        .await
        .config;
    assert_eq!(config.ack_wait, DEFAULT_ACK_WAIT);
    fx.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_that_may_not_read_consumers_starts_on_one_that_matches() {
    let Some(fx) = JetStreamFixture::open("consumer", "norightsame").await else {
        return;
    };
    let Some((url, _)) = connect_or_skip().await else {
        return;
    };
    let descriptor = || {
        fx.consumer("norightsame")
            .durable("it-limited")
            .max_ack_pending(5)
    };
    fx.connected
        .subscribe_with(descriptor())
        .await
        .expect("the first start failed");

    let limited = without_the_right_to_read(&url).await;
    limited
        .subscribe_with(descriptor())
        .await
        .expect("a consumer that matches was not accepted");
    fx.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_that_may_not_read_consumers_is_told_which_right_a_different_one_takes() {
    let Some(fx) = JetStreamFixture::open("consumer", "norightother").await else {
        return;
    };
    let Some((url, _)) = connect_or_skip().await else {
        return;
    };
    operators_consumer(&fx, tuned(&fx, "it-limited")).await;
    let before = server_config(&fx.connected, &fx.stream, "it-limited").await;

    let limited = without_the_right_to_read(&url).await;
    let refused = limited
        .subscribe_with(fx.consumer("tuned").durable("it-limited"))
        .await
        .expect_err("a consumer nothing can read was taken over");

    let right = format!("$JS.API.CONSUMER.INFO.{}.it-limited", fx.stream);
    assert!(refused.to_string().contains(&right), "{refused}");
    let after = server_config(&fx.connected, &fx.stream, "it-limited").await;
    assert_eq!(after, before);
    fx.teardown().await;
}

// A stream may since have been given a limit the crate's defaults exceed. The server then refuses
// the create for that limit and not because the consumer exists, which changes nothing for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consumer_under_a_stream_limit_below_the_default_is_kept() {
    let Some(fx) = JetStreamFixture::open("consumer", "limited").await else {
        return;
    };
    let jetstream = fx.connected.jetstream();
    let mut stream = jetstream
        .get_stream(&fx.stream)
        .await
        .expect("get_stream failed");
    let mut config = stream.info().await.expect("stream info").config.clone();
    config.consumer_limits = Some(ConsumerLimits {
        max_ack_pending: 100,
        ..Default::default()
    });
    jetstream
        .update_stream(config)
        .await
        .expect("the stream limit was refused");
    let ops = pull::Config {
        durable_name: Some("it-under".to_owned()),
        filter_subject: fx.subject("limited"),
        max_ack_pending: 50,
        ..Default::default()
    };
    operators_consumer(&fx, ops).await;

    fx.connected
        .subscribe_with(fx.consumer("limited").durable("it-under"))
        .await
        .expect("an existing consumer was not kept");

    let kept = consumer_info(&fx.connected, &fx.stream, "it-under")
        .await
        .config;
    assert_eq!(kept.max_ack_pending, 50);
    fx.teardown().await;
}

/// Asserts that a failed start says which consumer of which stream it was about.
fn assert_names(refused: &NatsError, stream: &str, consumer: &str) {
    let message = refused.to_string();
    for part in [stream, consumer] {
        assert!(message.contains(part), "no {part} in {message}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_the_server_refuses_names_the_consumer_and_the_stream() {
    let Some(fx) = JetStreamFixture::open("consumer", "refused").await else {
        return;
    };
    operators_consumer(
        &fx,
        pull::Config {
            durable_name: Some("it-refused".to_owned()),
            filter_subject: fx.subject("refused"),
            ..Default::default()
        },
    )
    .await;

    // The server does not move the deliver policy of a consumer.
    let refused = fx
        .connected
        .subscribe_with(
            fx.consumer("refused")
                .durable("it-refused")
                .deliver_policy(DeliverPolicy::New),
        )
        .await
        .expect_err("the server moved a deliver policy");

    assert_names(&refused, &fx.stream, "it-refused");
    assert!(refused.to_string().contains("10012"), "{refused}");
    fx.teardown().await;
}

// The stream may have been given a limit the crate's defaults exceed, with no consumer yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consumer_the_stream_refuses_is_named_with_it() {
    let Some(fx) = JetStreamFixture::open("consumer", "over").await else {
        return;
    };
    let jetstream = fx.connected.jetstream();
    let mut stream = jetstream
        .get_stream(&fx.stream)
        .await
        .expect("get_stream failed");
    let mut config = stream.info().await.expect("stream info").config.clone();
    config.consumer_limits = Some(ConsumerLimits {
        max_ack_pending: 100,
        ..Default::default()
    });
    jetstream
        .update_stream(config)
        .await
        .expect("the stream limit was refused");

    let durable = fx
        .connected
        .subscribe_with(fx.consumer("over").durable("it-over"))
        .await
        .expect_err("the limit was not held");
    assert_names(&durable, &fx.stream, "it-over");

    let ephemeral = fx
        .connected
        .subscribe_with(fx.consumer("over"))
        .await
        .expect_err("the limit was not held");
    assert_names(&ephemeral, &fx.stream, "consumer");
    fx.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_that_may_not_create_consumers_is_told_which_right_it_takes() {
    let Some(fx) = JetStreamFixture::open("consumer", "nocreate").await else {
        return;
    };
    let Some((url, _)) = connect_or_skip().await else {
        return;
    };
    let denied = as_user(&url, "no-consumer-create").await;

    let refused = denied
        .subscribe_with(fx.consumer("nocreate").durable("it-denied"))
        .await
        .expect_err("a consumer was created without the right");

    assert_names(&refused, &fx.stream, "it-denied");
    let right = format!(
        "$JS.API.CONSUMER.CREATE.{}.it-denied.{}",
        fx.stream,
        fx.subject("nocreate")
    );
    assert!(refused.to_string().contains(&right), "{refused}");
    fx.teardown().await;
}

// With a `backoff` the server takes the ack wait from its first step whatever is written, so a
// named one that differs is reported and not written again at every start.
#[tokio::test]
async fn a_named_ack_wait_is_not_written_over_the_consumers_backoff() {
    let Some(fx) = JetStreamFixture::open("consumer", "backoff").await else {
        return;
    };
    operators_consumer(
        &fx,
        pull::Config {
            durable_name: Some("it-backoff".to_owned()),
            filter_subject: fx.subject("backoff"),
            max_deliver: 5,
            backoff: vec![Duration::from_secs(2), Duration::from_secs(4)],
            ..Default::default()
        },
    )
    .await;
    let log = Log::default();
    let sink = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || sink.clone())
            .finish(),
    );
    let warnings = || {
        let logged = String::from_utf8(log.0.lock().expect("log lock").clone()).expect("utf-8");
        logged
            .lines()
            .filter(|line| line.contains("WARN"))
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let mut requests = writes_to(&fx).await;
    let start = |seconds| {
        fx.connected.subscribe_with(
            fx.consumer("backoff")
                .durable("it-backoff")
                .ack_wait(NonZeroDuration::from_secs(seconds)),
        )
    };

    drop(start(nonzero!(2)).await.expect("the start failed"));
    assert_eq!(warnings(), Vec::<String>::new(), "nothing is overridden");

    drop(start(nonzero!(30)).await.expect("the start failed"));
    assert_eq!(changes_among(&mut requests), 0, "the ack wait was written");
    let logged = warnings();
    assert_eq!(logged.len(), 1, "{logged:?}");
    for part in ["it-backoff", "backoff", "30s", "2s"] {
        assert!(logged[0].contains(part), "no {part} in {}", logged[0]);
    }
    let config = consumer_info(&fx.connected, &fx.stream, "it-backoff")
        .await
        .config;
    assert_eq!(config.ack_wait, Duration::from_secs(2));
    fx.teardown().await;
}

// A consumer can have a name and not be durable, and the server then discards it soon after its
// last reader leaves. The service names a durable, so the position has to outlive the subscription.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_named_consumer_that_is_not_durable_becomes_durable() {
    let Some(fx) = JetStreamFixture::open("consumer", "ephemeral").await else {
        return;
    };
    operators_consumer(
        &fx,
        pull::Config {
            name: Some("it-ephemeral".to_owned()),
            filter_subject: fx.subject("ephemeral"),
            max_deliver: 5,
            inactive_threshold: Duration::from_secs(1),
            ..Default::default()
        },
    )
    .await;

    let start = || {
        fx.connected
            .subscribe_with(fx.consumer("ephemeral").durable("it-ephemeral"))
    };
    drop(start().await.expect("the start failed"));

    let config = consumer_info(&fx.connected, &fx.stream, "it-ephemeral")
        .await
        .config;
    assert_eq!(config.durable_name.as_deref(), Some("it-ephemeral"));
    assert_eq!(config.max_deliver, 5, "a setting nobody named was changed");

    // Nothing announces that a consumer was not discarded, so the time is waited out: its own
    // threshold, and the 5 to 6 s the server gives a consumer that is not durable and has none.
    tokio::time::sleep(Duration::from_secs(8)).await;
    let kept = consumer_info(&fx.connected, &fx.stream, "it-ephemeral")
        .await
        .config;
    assert_eq!(kept.inactive_threshold, Duration::ZERO);

    let mut writes = writes_to(&fx).await;
    drop(start().await.expect("the second start failed"));
    assert_eq!(changes_among(&mut writes), 0, "it was written again");
    fx.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_named_delivery_limit_reaches_the_consumer_and_an_unnamed_one_is_left() {
    let Some(fx) = JetStreamFixture::open("consumer", "maxdeliver").await else {
        return;
    };
    let limit = |name: &'static str| {
        let fx = &fx;
        async move {
            consumer_info(&fx.connected, &fx.stream, name)
                .await
                .config
                .max_deliver
        }
    };
    let start = |name: &str, max_deliver: Option<NonZeroU32>| {
        let subject = fx.consumer("maxdeliver").durable(name);
        let subject = match max_deliver {
            Some(max) => subject.max_deliver(max),
            None => subject,
        };
        fx.connected.subscribe_with(subject)
    };

    drop(
        start("it-named", Some(nonzero!(3u32)))
            .await
            .expect("start"),
    );
    assert_eq!(limit("it-named").await, 3);
    drop(start("it-unnamed", None).await.expect("start"));
    assert_eq!(limit("it-unnamed").await, -1);

    // A consumer that exists keeps its limit until the service names another one.
    let mut writes = writes_to(&fx).await;
    drop(start("it-named", None).await.expect("start"));
    drop(
        start("it-named", Some(nonzero!(3u32)))
            .await
            .expect("start"),
    );
    assert_eq!(changes_among(&mut writes), 0, "nothing differs");
    assert_eq!(limit("it-named").await, 3);
    drop(
        start("it-named", Some(nonzero!(4u32)))
            .await
            .expect("start"),
    );
    assert_eq!(limit("it-named").await, 4);

    // Somebody else's consumer differs from what the crate would create, so it is read and
    // compared. The limit it already has is not written again.
    operators_consumer(
        &fx,
        pull::Config {
            durable_name: Some("it-ops".to_owned()),
            description: Some("made by ops".to_owned()),
            filter_subject: fx.subject("maxdeliver"),
            max_deliver: 5,
            ..Default::default()
        },
    )
    .await;
    let mut writes = writes_to(&fx).await;
    drop(start("it-ops", Some(nonzero!(5u32))).await.expect("start"));
    drop(start("it-ops", None).await.expect("start"));
    assert_eq!(changes_among(&mut writes), 0, "nothing differs");
    drop(start("it-ops", Some(nonzero!(6u32))).await.expect("start"));
    assert_eq!(changes_among(&mut writes), 1, "the named limit is written");
    assert_eq!(limit("it-ops").await, 6);
    fx.teardown().await;
}
