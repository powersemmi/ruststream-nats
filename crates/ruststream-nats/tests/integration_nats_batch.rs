//! `JetStream` batch semantics of [`ruststream::BatchSubscriber`] against a real NATS server.
//!
//! The server-side half of the batches the in-process transport reproduces
//! (`a_jetstream_batch_hands_over_what_the_consumer_has` in `in_process_nats.rs`): these drive
//! `batches()` directly, so the fetch loop is held to the server's own pull semantics.
//!
//! Skipped unless `NATS_TEST_URL` is set (see `integration_nats.rs` for how to run).

use std::future::pending;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::time::Duration;

use async_nats::jetstream::consumer::{PriorityPolicy, pull};
use async_nats::jetstream::stream::Config as StreamConfig;
use futures::{FutureExt, Stream, StreamExt};
use ruststream::runtime::{PublishExt, RustStreamError, SubscriptionEnd};
use ruststream::{BatchSubscriber, ConnectedBroker, IncomingMessage, Settle, Subscriber};
use ruststream_nats::prelude::*;
use ruststream_nats::{NatsError, NatsMessage, NatsPublish, NatsSubscriber, NonZeroDuration};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, timeout, timeout_at};

use crate::fixtures::{JetStreamFixture, connect_or_skip, consumer_info, next_delivery};
use crate::lent::Lent;
use crate::raw::raw;

const WAIT: Duration = Duration::from_secs(2);
/// The leaf every batch test publishes to and reads.
const LEAF: &str = "orders";

fn consumer_options(fx: &JetStreamFixture, expires: NonZeroDuration) -> JetStreamSubject {
    fx.consumer(LEAF)
        .filter_subject(fx.subject(LEAF))
        .pull_expires(expires)
}

// The registration's batch size reaches the wire: it is the pull request's batch size, so a run
// longer than one batch comes back as several capped batches rather than one long one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_batch_size_caps_the_pull_batch() {
    let Some(fx) = JetStreamFixture::open("batch", "cap").await else {
        return;
    };

    let total = 7u8;
    for i in 0..total {
        fx.publish(LEAF, &[i]).await;
    }

    let mut consumer = fx
        .connected
        .subscribe_with(consumer_options(
            &fx,
            NonZeroDuration::from_millis(nonzero!(300)),
        ))
        .await
        .expect("consumer create failed");

    let mut received = Vec::new();
    let mut sizes = Vec::new();
    {
        let batches = pin!(consumer.batches(nonzero!(3)));
        let mut batches = Lent::new(batches);
        while received.len() < usize::from(total) {
            let batch = timeout(WAIT, batches.next())
                .await
                .expect("timed out waiting for batch")
                .expect("stream ended")
                .expect("batch error");
            sizes.push(batch.len());
            assert!(
                batch.len() <= 3,
                "batch of {} exceeds the size of 3 it was opened with",
                batch.len()
            );
            for msg in batch {
                received.push(msg.payload().to_vec());
                msg.ack().await.expect("ack failed");
            }
        }
    }

    // All seven are stored before the consumer exists, so the first pull is served in full.
    assert_eq!(sizes[0], 3, "batch sizes {sizes:?}");
    let expected: Vec<Vec<u8>> = (0..total).map(|i| vec![i]).collect();
    assert_eq!(received, expected, "messages must arrive in publish order");

    drop(consumer);
    fx.teardown().await;
}

// The JetStream batch loop retries empty fetches instead of yielding empty batches; a message
// published only after at least one `pull_expires` window has elapsed must still come through.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batches_skip_empty_fetches() {
    let Some(fx) = JetStreamFixture::open("batch", "empty").await else {
        return;
    };

    let mut consumer = fx
        .connected
        .subscribe_with(consumer_options(
            &fx,
            NonZeroDuration::from_millis(nonzero!(150)),
        ))
        .await
        .expect("consumer create failed");

    let publisher = fx.connected.publisher(NatsPublish);
    let subject = fx.subject(LEAF);
    let publish_task = tokio::spawn(async move {
        // Longer than pull_expires, so the first fetch comes back empty and is retried.
        tokio::time::sleep(Duration::from_millis(400)).await;
        publisher
            .message(&raw(b"late"))
            .to(&subject)
            .publish()
            .await
            .expect("publish failed");
    });

    {
        let batches = pin!(consumer.batches(nonzero!(10)));
        let mut batches = Lent::new(batches);
        let batch = timeout(WAIT, batches.next())
            .await
            .expect("timed out waiting for batch")
            .expect("stream ended")
            .expect("batch error");
        publish_task.await.expect("publish task failed");

        assert_eq!(batch.len(), 1, "only the late message must be delivered");
        for msg in batch {
            assert_eq!(msg.payload(), b"late");
            msg.ack().await.expect("ack failed");
        }
    }

    drop(consumer);
    fx.teardown().await;
}

// Same re-entry contract as `stream()`: dropping the batch stream and calling `batches()` again
// must keep working.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batches_can_be_reentered() {
    let Some(fx) = JetStreamFixture::open("batch", "reenter").await else {
        return;
    };

    let publisher = fx.connected.publisher(NatsPublish);
    publisher
        .message(&raw(b"one"))
        .to(fx.subject(LEAF))
        .publish()
        .await
        .expect("publish failed");

    let mut consumer = fx
        .connected
        .subscribe_with(consumer_options(
            &fx,
            NonZeroDuration::from_millis(nonzero!(300)),
        ))
        .await
        .expect("consumer create failed");

    {
        let batches = pin!(consumer.batches(nonzero!(10)));
        let mut batches = Lent::new(batches);
        let batch = timeout(WAIT, batches.next())
            .await
            .expect("timed out")
            .expect("stream ended")
            .expect("batch error");
        assert_eq!(batch.len(), 1);
        for msg in batch {
            assert_eq!(msg.payload(), b"one");
            msg.ack().await.expect("ack failed");
        }
    }

    publisher
        .message(&raw(b"two"))
        .to(fx.subject(LEAF))
        .publish()
        .await
        .expect("publish failed");
    {
        let batches = pin!(consumer.batches(nonzero!(10)));
        let mut batches = Lent::new(batches);
        let batch = timeout(WAIT, batches.next())
            .await
            .expect("timed out")
            .expect("stream ended")
            .expect("batch error");
        assert_eq!(batch.len(), 1);
        for msg in batch {
            assert_eq!(msg.payload(), b"two");
            msg.ack().await.expect("ack failed");
        }
    }

    drop(consumer);
    fx.teardown().await;
}

/// Puts a consumer with an operator's limits on the fixture's stream, for the descriptor of
/// [`limited`] to read.
pub(crate) async fn operators_limits(fx: &JetStreamFixture, limits: pull::Config) {
    fx.connected
        .jetstream()
        .get_stream(&fx.stream)
        .await
        .expect("get_stream failed")
        .create_consumer(pull::Config {
            durable_name: Some("it-limits".to_owned()),
            filter_subject: fx.subject(LEAF),
            ..limits
        })
        .await
        .expect("the operator's consumer was refused");
}

pub(crate) fn limited(fx: &JetStreamFixture) -> JetStreamSubject {
    fx.consumer(LEAF).durable("it-limits")
}

/// The size of the first batch of at most `size` that a subscription to `descriptor` reads.
async fn first_batch(
    fx: &JetStreamFixture,
    descriptor: JetStreamSubject,
    size: NonZeroUsize,
) -> usize {
    let mut consumer = fx
        .connected
        .subscribe_with(descriptor)
        .await
        .expect("the start failed");
    next_len(&mut consumer, size).await
}

/// The size of the next batch of at most `size` that `consumer` reads, its messages acknowledged.
async fn next_len(consumer: &mut NatsSubscriber, size: NonZeroUsize) -> usize {
    let batches = pin!(consumer.batches(size));
    let mut batches = Lent::new(batches);
    let batch = timeout(WAIT, batches.next())
        .await
        .expect("timed out waiting for batch")
        .expect("stream ended")
        .expect("batch error");
    let len = batch.len();
    for delivery in batch {
        delivery.ack().await.expect("ack failed");
    }
    len
}

// The server refuses a pull for more than the consumer's `max_batch`, so a larger batch is
// gathered from several pulls, and one that the stream cannot fill is handed over short.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_above_the_consumers_max_batch_is_gathered_from_several_pulls() {
    for (area, published, expected) in [
        ("maxfull", 30, 25),
        ("maxshort", 15, 15),
        ("maxexact", 20, 20),
    ] {
        let Some(fx) = JetStreamFixture::open("batch", area).await else {
            return;
        };
        operators_limits(
            &fx,
            pull::Config {
                max_batch: 10,
                ..Default::default()
            },
        )
        .await;
        for i in 0..published {
            fx.publish(LEAF, &[i]).await;
        }

        let len = first_batch(&fx, limited(&fx), nonzero!(25)).await;

        assert_eq!(len, expected, "{published} published");
        fx.teardown().await;
    }
}

// Nothing more can arrive while the batch holds all the consumer may have unacknowledged, so the
// batch is handed over without another pull.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_holding_max_ack_pending_asks_for_no_more() {
    let Some(fx) = JetStreamFixture::open("batch", "maxheld").await else {
        return;
    };
    operators_limits(
        &fx,
        pull::Config {
            max_batch: 10,
            max_ack_pending: 10,
            ..Default::default()
        },
    )
    .await;
    // Stored after the start: the first pull then waits for `pull_expires`, where one for a queue
    // with messages in it waits 10 ms and a second request takes what the server has not sent.
    let mut consumer = fx
        .connected
        .subscribe_with(limited(&fx))
        .await
        .expect("the start failed");
    for i in 0..30 {
        fx.publish(LEAF, &[i]).await;
    }
    // On the subscription's own connection, so a request is seen before any answer to it.
    let mut pulls = fx
        .connected
        .jetstream()
        .client()
        .subscribe(format!("$JS.API.CONSUMER.MSG.NEXT.{}.it-limits", fx.stream))
        .await
        .expect("subscribing to the pulls failed");

    assert_eq!(next_len(&mut consumer, nonzero!(25)).await, 10);

    // The batch can be handed over before the server has echoed a request sent for nothing. An
    // answer to a later request of this connection comes after the echo.
    consumer_info(&fx.connected, &fx.stream, "it-limits").await;
    let mut requests = 0;
    while pulls.next().now_or_never().flatten().is_some() {
        requests += 1;
    }
    assert_eq!(requests, 1);
    fx.teardown().await;
}

// The server keeps a pull it cannot serve in full until the pull expires, so a batch above
// `max_ack_pending` asks for no more than the consumer may hand out. The default expiry is longer
// than the wait for the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_above_max_ack_pending_does_not_wait_for_the_pull_to_expire() {
    let Some(fx) = JetStreamFixture::open("batch", "maxpending").await else {
        return;
    };
    operators_limits(
        &fx,
        pull::Config {
            max_ack_pending: 10,
            ..Default::default()
        },
    )
    .await;
    for i in 0..30 {
        fx.publish(LEAF, &[i]).await;
    }

    assert_eq!(first_batch(&fx, limited(&fx), nonzero!(25)).await, 10);
    fx.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_default_pull_expiry_is_cut_to_the_consumers_max_expires() {
    let Some(fx) = JetStreamFixture::open("batch", "expires").await else {
        return;
    };
    operators_limits(
        &fx,
        pull::Config {
            max_expires: Duration::from_secs(2),
            ..Default::default()
        },
    )
    .await;
    fx.publish(LEAF, b"one").await;

    assert_eq!(first_batch(&fx, limited(&fx), nonzero!(5)).await, 1);
    fx.teardown().await;
}

/// A `pull_expires` above the `max_expires` of 2 s that [`short_pulls`] puts on a consumer.
fn named_too_long(descriptor: JetStreamSubject) -> JetStreamSubject {
    descriptor.pull_expires(NonZeroDuration::from_secs(nonzero!(10)))
}

fn short_pulls() -> pull::Config {
    pull::Config {
        max_expires: Duration::from_secs(2),
        ..Default::default()
    }
}

// The number goes into the request of a batch only, so a single subscription reads on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_subscription_ignores_a_pull_expiry_above_max_expires() {
    let Some(fx) = JetStreamFixture::open("batch", "single").await else {
        return;
    };
    operators_limits(&fx, short_pulls()).await;
    fx.publish(LEAF, b"one").await;

    let mut consumer = fx
        .connected
        .subscribe_with(named_too_long(limited(&fx)))
        .await
        .expect("the start failed");
    {
        let mut messages = pin!(consumer.stream());
        let delivery = next_delivery(&mut messages, WAIT).await;
        assert_eq!(delivery.payload(), b"one");
        delivery.ack().await.expect("ack failed");
    }
    fx.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batches_with_a_pull_expiry_above_max_expires_fail_once_and_end() {
    let Some(fx) = JetStreamFixture::open("batch", "tooslow").await else {
        return;
    };
    operators_limits(&fx, short_pulls()).await;
    fx.publish(LEAF, b"one").await;

    let mut consumer = fx
        .connected
        .subscribe_with(named_too_long(limited(&fx)))
        .await
        .expect("the start failed");
    {
        let batches = pin!(consumer.batches(nonzero!(5)));
        let mut batches = Lent::new(batches);
        let Some(Err(refused)) = timeout(WAIT, batches.next()).await.expect("no answer") else {
            panic!("a pull the server refuses was accepted");
        };
        let message = refused.to_string();
        for part in ["it-limits", "max_expires", "2s", "10s"] {
            assert!(message.contains(part), "no {part} in {message}");
        }
        let ended = timeout(WAIT, batches.next()).await.expect("no end");
        assert!(ended.is_none(), "the stream goes on after the refusal");
    }
    // The limit itself is within the limit.
    let named = limited(&fx).pull_expires(NonZeroDuration::from_secs(nonzero!(2)));
    assert_eq!(first_batch(&fx, named, nonzero!(5)).await, 1);
    fx.teardown().await;
}

/// The errors the batches yield within `window`; anything else they yield fails the test.
async fn refusals_within<S>(batches: &mut S, window: Duration) -> usize
where
    S: Stream<Item = Result<Vec<NatsMessage>, NatsError>> + Unpin,
{
    let until = Instant::now() + window;
    let mut refusals = 0;
    // The deadline is checked by hand too: a stream that is always ready never lets a timeout fire.
    while Instant::now() < until {
        let Ok(item) = timeout_at(until, batches.next()).await else {
            break;
        };
        assert!(matches!(item, Some(Err(_))), "a pull was not refused");
        refusals += 1;
    }
    refusals
}

// The server answers a pull it refuses at once, as it does one for a pinned consumer that names no
// priority group, so a failed pull has to wait before the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_pull_is_asked_again_after_a_growing_pause() {
    let Some(fx) = JetStreamFixture::open("batch", "pinned").await else {
        return;
    };
    operators_limits(
        &fx,
        pull::Config {
            priority_policy: PriorityPolicy::PinnedClient,
            priority_groups: vec!["g".to_owned()],
            priority_timeout: Duration::from_secs(30),
            ..Default::default()
        },
    )
    .await;

    let mut consumer = fx
        .connected
        .subscribe_with(limited(&fx))
        .await
        .expect("the start failed");
    {
        let batches = pin!(consumer.batches(nonzero!(5)));
        let mut batches = Lent::new(batches);
        // Refusals at 0, 0.1, 0.3 and 0.7 s; the next one is at 1.5 s.
        let refusals = refusals_within(&mut batches, Duration::from_millis(1200)).await;
        assert!((3..=5).contains(&refusals), "{refusals} refusals");
    }
    fx.teardown().await;
}

/// A pull request of another reader, left waiting on the consumer of [`limited`].
async fn waiting_pull(fx: &JetStreamFixture) -> async_nats::Subscriber {
    let client = fx.connected.jetstream().client().clone();
    let inbox = client.new_inbox();
    let answers = client
        .subscribe(inbox.clone())
        .await
        .expect("subscribing to the inbox failed");
    client
        .publish_with_reply(
            format!("$JS.API.CONSUMER.MSG.NEXT.{}.it-limits", fx.stream),
            inbox,
            r#"{"batch":1,"expires":60000000000}"#.into(),
        )
        .await
        .expect("the other reader's pull failed");
    answers
}

// The pause falls back once a message arrives: a refusal after that is asked again as soon as the
// first one was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pause_starts_over_after_a_delivery() {
    let Some(fx) = JetStreamFixture::open("batch", "waiting").await else {
        return;
    };
    operators_limits(
        &fx,
        pull::Config {
            max_waiting: 1,
            ..Default::default()
        },
    )
    .await;
    let mut consumer = fx
        .connected
        .subscribe_with(limited(&fx))
        .await
        .expect("the start failed");
    {
        let batches = pin!(consumer.batches(nonzero!(1)));
        let mut batches = Lent::new(batches);

        let mut other = waiting_pull(&fx).await;
        let refusals = refusals_within(&mut batches, Duration::from_millis(1800)).await;
        assert!((3..=6).contains(&refusals), "{refusals} refusals");

        // The first goes to the other reader's pull, the second is left for the subscription.
        fx.publish(LEAF, b"theirs").await;
        fx.publish(LEAF, b"ours").await;
        timeout(WAIT, other.next()).await.expect("no delivery");
        let batch = timeout(Duration::from_secs(6), batches.next())
            .await
            .expect("timed out waiting for batch")
            .expect("stream ended")
            .expect("batch error");
        for delivery in batch {
            assert_eq!(delivery.payload(), b"ours");
            delivery.ack().await.expect("ack failed");
        }

        let _other = waiting_pull(&fx).await;
        // Refusals at 0, 0.1 and 0.3 s of a pause that started over.
        let refusals = refusals_within(&mut batches, Duration::from_millis(600)).await;
        assert!(refusals >= 3, "{refusals} refusals");
    }
    fx.teardown().await;
}

// One batch is gathered from as many pulls as `max_batch` asks for, and a backlog keeps every one
// of them served, so the first pull's `pull_expires` bounds the gathering.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_gathered_from_several_pulls_closes_at_pull_expires() {
    let Some(fx) = JetStreamFixture::open("batch", "backlog").await else {
        return;
    };
    operators_limits(
        &fx,
        pull::Config {
            max_batch: 1,
            max_ack_pending: 100_000,
            ..Default::default()
        },
    )
    .await;
    // Far more than one pull at a time can read within `pull_expires`.
    let backlog = 20_000u16;
    let client = fx.connected.jetstream().client().clone();
    for i in 0..backlog {
        client
            .publish(fx.subject(LEAF), i.to_be_bytes().to_vec().into())
            .await
            .expect("publish failed");
    }
    client.flush().await.expect("flush failed");

    let descriptor = limited(&fx).pull_expires(NonZeroDuration::from_millis(nonzero!(500)));
    let len = first_batch(&fx, descriptor, nonzero!(50_000)).await;

    assert!(
        len < usize::from(backlog),
        "the batch read the whole backlog"
    );
    assert!(len > 1, "one pull closed the batch");
    fx.teardown().await;
}

const REFUSED_STREAM: &str = "IT_BATCH_REFUSED";
const REFUSED_SUBJECT: &str = "it.batch.refused";

#[derive(Debug, Outgoing, Serialize, Deserialize)]
struct Order {
    id: u64,
}

#[subscriber(
    JetStreamSubject::new(REFUSED_SUBJECT, REFUSED_STREAM)
        .durable("it-limits")
        .pull_expires(NonZeroDuration::from_secs(nonzero!(10)))
)]
async fn reconcile(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.iter().map(|order| order.id).sum::<u64>();
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_under_fail_fast_stops_on_the_refused_batches() {
    let Some((url, admin)) = connect_or_skip().await else {
        return;
    };
    let jetstream = admin.jetstream();
    let _ = jetstream.delete_stream(REFUSED_STREAM).await;
    let stream = jetstream
        .create_stream(StreamConfig {
            name: REFUSED_STREAM.to_owned(),
            subjects: vec![REFUSED_SUBJECT.to_owned()],
            ..Default::default()
        })
        .await
        .expect("create_stream failed");
    stream
        .create_consumer(pull::Config {
            durable_name: Some("it-limits".to_owned()),
            ..short_pulls()
        })
        .await
        .expect("the operator's consumer was refused");

    let service = RustStream::new(AppInfo::new("reconciliation", "0.1.0"))
        .on_subscription_end(SubscriptionEnd::FailFast)
        .with_broker(NatsBroker::new(url), |b| {
            b.include(reconcile.batch(nonzero!(5)))
        });
    let stopped = timeout(WAIT, service.run_until(pending::<()>()))
        .await
        .expect("the service runs on");

    jetstream
        .delete_stream(REFUSED_STREAM)
        .await
        .expect("delete_stream failed");
    admin.shutdown().await.expect("shutdown failed");
    assert!(
        matches!(&stopped, Err(RustStreamError::Dispatch(reason)) if reason.contains(REFUSED_SUBJECT)),
        "{stopped:?}"
    );
}

// The server answers a pull at once, and empty, when the pulls already waiting would take all that
// is pending. That is no refusal, so nothing but a pause keeps the next pull from going out at
// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pull_answered_empty_before_it_expires_waits_before_the_next_one() {
    let Some(fx) = JetStreamFixture::open("batch", "contended").await else {
        return;
    };
    operators_limits(
        &fx,
        pull::Config {
            max_ack_pending: 1,
            ..Default::default()
        },
    )
    .await;
    fx.publish(LEAF, b"held").await;
    fx.publish(LEAF, b"next").await;

    let mut holder = fx
        .connected
        .subscribe_with(limited(&fx))
        .await
        .expect("the start failed");
    let mut replica = fx
        .connected
        .subscribe_with(limited(&fx))
        .await
        .expect("the start failed");
    {
        let holding = pin!(holder.batches(nonzero!(1)));
        let mut holding = Lent::new(holding);
        // The consumer hands out nothing more until this one is settled.
        let held = timeout(WAIT, holding.next())
            .await
            .expect("timed out waiting for batch")
            .expect("stream ended")
            .expect("batch error");
        // Two pulls of other readers wait for the one message that is pending.
        let _first = waiting_pull(&fx).await;
        let _second = waiting_pull(&fx).await;
        let mut pulls = fx
            .connected
            .jetstream()
            .client()
            .subscribe(format!("$JS.API.CONSUMER.MSG.NEXT.{}.it-limits", fx.stream))
            .await
            .expect("subscribing to the pulls failed");

        let contending = pin!(replica.batches(nonzero!(5)));
        let mut contending = Lent::new(contending);
        let idle = timeout(Duration::from_secs(1), contending.next()).await;
        assert!(idle.is_err(), "a full consumer handed a batch out");

        let mut requests = 0;
        while pulls.next().now_or_never().flatten().is_some() {
            requests += 1;
        }
        assert!((2..=15).contains(&requests), "{requests} pulls in a second");
        for delivery in held {
            delivery.ack().await.expect("ack failed");
        }
    }
    fx.teardown().await;
}

// A Core batch is assembled in this client, so `batch_wait` alone decides whether two messages a
// producer spaced well past the default 10 ms come in one batch. The size of two closes it as soon
// as the second arrives, so the test does not sit out the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_longer_batch_wait_gathers_spaced_core_messages() {
    let Some(fx) = JetStreamFixture::open("batch", "wait").await else {
        return;
    };
    let mut subscriber = fx
        .connected
        .subscribe_with(CoreSubject::new(fx.subject(LEAF)).batch_wait(Duration::from_secs(5)))
        .await
        .expect("subscribe failed");

    {
        let batches = pin!(subscriber.batches(nonzero!(2)));
        let mut batches = Lent::new(batches);
        let (batch, ()) = tokio::join!(timeout(WAIT, batches.next()), async {
            fx.publish(LEAF, b"first").await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            fx.publish(LEAF, b"second").await;
        });
        let batch = batch
            .expect("timed out waiting for batch")
            .expect("stream ended")
            .expect("batch error");
        let payloads: Vec<_> = batch.iter().map(IncomingMessage::payload).collect();
        assert_eq!(payloads, [b"first".as_slice(), b"second".as_slice()]);
    }

    drop(subscriber);
    fx.teardown().await;
}
