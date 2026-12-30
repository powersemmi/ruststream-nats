//! How long a `JetStream` batch waits for the server, against a real NATS server: at the
//! consumer's `max_ack_pending`, on an idle queue and on a redelivery, and whom the server gives a
//! burst to.
//!
//! Skipped unless `NATS_TEST_URL` is set (see `integration_nats.rs` for how to run). The bounds
//! are fractions of `pull_expires`, so a distant server does not decide a test.

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_nats::Subscriber;
use async_nats::jetstream::AckKind;
use async_nats::jetstream::consumer::{PullConsumer, pull};
use futures::{FutureExt, Stream, StreamExt};
use ruststream::{BatchSubscriber, IncomingMessage, Settle};
use ruststream_nats::prelude::*;
use ruststream_nats::{NatsError, NatsMessage, NonZeroDuration};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout, timeout_at};

use crate::fixtures::JetStreamFixture;
use crate::integration_nats_batch::{limited, operators_limits};
use crate::lent::Lent;

const LEAF: &str = "orders";
/// Well below the default `pull_expires` of 5 s.
const SOON: Duration = Duration::from_secs(2);

/// Takes `count` messages of the consumer of [`limited`] with a client of another reader, and
/// keeps them unacknowledged.
async fn held_by_another(
    fx: &JetStreamFixture,
    count: usize,
) -> Vec<async_nats::jetstream::Message> {
    let consumer: PullConsumer = fx
        .connected
        .jetstream()
        .get_stream(&fx.stream)
        .await
        .expect("get_stream failed")
        .get_consumer("it-limits")
        .await
        .expect("get_consumer failed");
    let mut held = Vec::new();
    let mut messages = consumer
        .batch()
        .max_messages(count)
        .messages()
        .await
        .expect("the other reader's pull failed");
    while let Some(message) = messages.next().await {
        held.push(message.expect("the other reader's delivery failed"));
    }
    assert_eq!(held.len(), count);
    held
}

/// A consumer of `max_ack_pending` 10 with 30 messages stored.
async fn stored_under_a_limit(fx: &JetStreamFixture, ack_wait: Duration) {
    operators_limits(
        fx,
        pull::Config {
            max_ack_pending: 10,
            ack_wait,
            ..Default::default()
        },
    )
    .await;
    for i in 0..30 {
        fx.publish(LEAF, &[i]).await;
    }
}

/// Every pull request sent to the consumer of [`limited`] from now on.
async fn pull_requests(fx: &JetStreamFixture) -> Subscriber {
    let client = fx.connected.jetstream().client().clone();
    let pulls = client
        .subscribe(format!("$JS.API.CONSUMER.MSG.NEXT.{}.it-limits", fx.stream))
        .await
        .expect("subscribing to the pulls failed");
    client.flush().await.expect("flush failed");
    pulls
}

fn count(pulls: &mut Subscriber) -> usize {
    let mut requests = 0;
    while pulls.next().now_or_never().flatten().is_some() {
        requests += 1;
    }
    requests
}

async fn next_batch<S>(batches: &mut S, within: Duration) -> Vec<NatsMessage>
where
    S: Stream<Item = Result<Vec<NatsMessage>, NatsError>> + Unpin,
{
    timeout(within, batches.next())
        .await
        .expect("timed out waiting for batch")
        .expect("stream ended")
        .expect("batch error")
}

async fn ack_all(batch: Vec<NatsMessage>) {
    for delivery in batch {
        delivery.ack().await.expect("ack failed");
    }
}

// The server keeps a pull open while `max_ack_pending` stops it, so a batch that took what fits
// under the limit is handed over without waiting for the pull to expire, and so is the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_at_max_ack_pending_is_handed_over_at_once() {
    let Some(fx) = JetStreamFixture::open("batch", "seven").await else {
        return;
    };
    stored_under_a_limit(&fx, Duration::from_secs(30)).await;
    let _held = held_by_another(&fx, 7).await;
    let mut consumer = fx
        .connected
        .subscribe_with(limited(&fx))
        .await
        .expect("the start failed");
    {
        let batches = pin!(consumer.batches(nonzero!(25)));
        let mut batches = Lent::new(batches);
        let first = next_batch(&mut batches, SOON).await;
        assert_eq!(first.len(), 3);
        ack_all(first).await;

        let until = Instant::now() + SOON;
        let mut more = 0;
        while more < 3 {
            let batch = timeout_at(until, batches.next())
                .await
                .expect("the next batch waited for the pull to expire")
                .expect("stream ended")
                .expect("batch error");
            more += batch.len();
            ack_all(batch).await;
        }
    }
    fx.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_freed_under_the_limit_is_handed_over_at_once() {
    let Some(fx) = JetStreamFixture::open("batch", "freed").await else {
        return;
    };
    stored_under_a_limit(&fx, Duration::from_secs(30)).await;
    let held = held_by_another(&fx, 10).await;
    let mut consumer = fx
        .connected
        .subscribe_with(limited(&fx))
        .await
        .expect("the start failed");
    {
        let batches = pin!(consumer.batches(nonzero!(25)));
        let mut batches = Lent::new(batches);
        let free = async {
            sleep(Duration::from_millis(500)).await;
            held[0].ack().await.expect("ack failed");
            Instant::now()
        };
        let read = async { (next_batch(&mut batches, SOON * 3).await, Instant::now()) };
        let (freed, (batch, arrived)) = tokio::join!(free, read);
        assert_eq!(batch.len(), 1);
        let waited = arrived.saturating_duration_since(freed);
        assert!(waited < SOON, "handed over {waited:?} after it was freed");
        ack_all(batch).await;
    }
    fx.teardown().await;
}

// A batch that waits under the limit outlives `ack_wait`, and the server then delivers its
// messages again into the same pull.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_under_the_limit_holds_no_message_twice() {
    let Some(fx) = JetStreamFixture::open("batch", "twice").await else {
        return;
    };
    stored_under_a_limit(&fx, Duration::from_secs(1)).await;
    let held = held_by_another(&fx, 7).await;
    let kept = tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(300)).await;
            for message in &held {
                let _ = message.ack_with(AckKind::Progress).await;
            }
        }
    });
    let mut consumer = fx
        .connected
        .subscribe_with(limited(&fx))
        .await
        .expect("the start failed");
    {
        let batches = pin!(consumer.batches(nonzero!(25)));
        let mut batches = Lent::new(batches);
        let batch = next_batch(&mut batches, SOON * 4).await;
        let seen: Vec<_> = batch.iter().map(|message| message.payload()[0]).collect();
        let distinct: BTreeSet<_> = seen.iter().collect();
        assert_eq!(distinct.len(), seen.len(), "one batch holds {seen:?}");
        ack_all(batch).await;
    }
    kept.abort();
    fx.teardown().await;
}

/// Reads all of one subscription's batches into `share` until `goal` messages are in.
async fn take<S>(
    batches: &mut S,
    share: &AtomicUsize,
    total: &AtomicUsize,
    goal: &AtomicUsize,
    all: &Notify,
) where
    S: Stream<Item = Result<Vec<NatsMessage>, NatsError>> + Unpin,
{
    loop {
        let batch = next_batch(batches, SOON * 3).await;
        share.fetch_add(batch.len(), Ordering::SeqCst);
        let read = total.fetch_add(batch.len(), Ordering::SeqCst) + batch.len();
        ack_all(batch).await;
        if read == goal.load(Ordering::SeqCst) {
            all.notify_one();
        }
    }
}

/// Publishes 12 messages back to back, without waiting for the stream to store any.
///
/// The server delivers them as it stores them, and the waiting pulls take turns. A pause of the
/// consumer would not do: messages that are all stored when the server serves the waiting pulls
/// can all go to one of them.
async fn burst_in_one_go(fx: &JetStreamFixture) {
    let client = fx.connected.jetstream().client().clone();
    for i in 0..12u8 {
        client
            .publish(fx.subject(LEAF), vec![i].into())
            .await
            .expect("publish failed");
    }
}

/// Publishes 12 messages one after another, each once the stream has stored the one before.
async fn burst_one_by_one(fx: &JetStreamFixture) {
    for i in 0..12u8 {
        fx.publish(LEAF, &[i]).await;
    }
}

// The server deals a burst to the pulls that wait for it, so every subscription that waits gets a
// part of it, of the next one as of the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_burst_on_an_empty_queue_is_shared_by_the_subscriptions_that_wait() {
    let Some(fx) = JetStreamFixture::open("batch", "burst").await else {
        return;
    };
    operators_limits(&fx, pull::Config::default()).await;
    let mut consumers = Vec::new();
    for _ in 0..3 {
        let consumer = fx
            .connected
            .subscribe_with(limited(&fx))
            .await
            .expect("the start failed");
        consumers.push(consumer);
    }
    let [one, two, three] = consumers.as_mut_slice() else {
        unreachable!("three subscriptions were opened");
    };
    {
        let one = pin!(one.batches(nonzero!(25)));
        let two = pin!(two.batches(nonzero!(25)));
        let three = pin!(three.batches(nonzero!(25)));
        let (mut one, mut two, mut three) = (Lent::new(one), Lent::new(two), Lent::new(three));
        let shares: [AtomicUsize; 3] = Default::default();
        let total = AtomicUsize::new(0);
        let goal = AtomicUsize::new(12);
        let all = Notify::new();
        let bursts = async {
            for burst in ["first", "second", "one-by-one"] {
                // All three wait by now.
                sleep(Duration::from_millis(500)).await;
                if burst == "one-by-one" {
                    burst_one_by_one(&fx).await;
                } else {
                    burst_in_one_go(&fx).await;
                }
                all.notified().await;
                let got: Vec<_> = shares.iter().map(|n| n.swap(0, Ordering::SeqCst)).collect();
                total.store(0, Ordering::SeqCst);
                assert!(
                    got.iter().all(|&n| (2..=6).contains(&n)),
                    "the {burst} burst was shared as {got:?}"
                );
            }
        };
        tokio::select! {
            () = bursts => {}
            () = take(&mut one, &shares[0], &total, &goal, &all) => {}
            () = take(&mut two, &shares[1], &total, &goal, &all) => {}
            () = take(&mut three, &shares[2], &total, &goal, &all) => {}
        }
    }
    fx.teardown().await;
}

// An idle queue is waited on with one request at a time, and a message that leaves nothing
// behind it ends the batch without a further one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_queue_and_a_sparse_flow_ask_once_a_wait() {
    let Some(fx) = JetStreamFixture::open("batch", "sparse").await else {
        return;
    };
    operators_limits(&fx, pull::Config::default()).await;
    let mut pulls = pull_requests(&fx).await;
    let descriptor = limited(&fx).pull_expires(NonZeroDuration::from_secs(nonzero!(1)));
    let mut consumer = fx
        .connected
        .subscribe_with(descriptor)
        .await
        .expect("the start failed");
    {
        let batches = pin!(consumer.batches(nonzero!(25)));
        let mut batches = Lent::new(batches);
        let idle = timeout(Duration::from_millis(3500), batches.next()).await;
        assert!(idle.is_err(), "an empty queue handed a batch out");
        let requests = count(&mut pulls);
        assert!(
            (3..=6).contains(&requests),
            "{requests} pulls in 3.5 idle waits"
        );

        let publish = async {
            for i in 0..6u8 {
                sleep(Duration::from_millis(100)).await;
                fx.publish(LEAF, &[i]).await;
            }
        };
        let read = async {
            let mut got = 0;
            while got < 6 {
                let batch = next_batch(&mut batches, SOON).await;
                got += batch.len();
                ack_all(batch).await;
            }
        };
        tokio::join!(publish, read);
        let requests = count(&mut pulls);
        assert!(requests <= 8, "{requests} pulls for 6 sparse messages");
    }
    fx.teardown().await;
}

// The `pending` of a redelivery counts only what was never delivered, so its zero says nothing
// about the others that wait to be redelivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redeliveries_that_wait_come_in_one_batch() {
    let Some(fx) = JetStreamFixture::open("batch", "nacked").await else {
        return;
    };
    operators_limits(
        &fx,
        pull::Config {
            max_batch: 5,
            ..Default::default()
        },
    )
    .await;
    for i in 0..20 {
        fx.publish(LEAF, &[i]).await;
    }
    let mut consumer = fx
        .connected
        .subscribe_with(limited(&fx))
        .await
        .expect("the start failed");
    {
        let batches = pin!(consumer.batches(nonzero!(25)));
        let mut batches = Lent::new(batches);
        let first = next_batch(&mut batches, SOON).await;
        assert_eq!(first.len(), 20);
        for delivery in first {
            delivery.nack(true).await.expect("nack failed");
        }
        fx.connected
            .jetstream()
            .client()
            .flush()
            .await
            .expect("flush failed");
        sleep(Duration::from_millis(300)).await;

        let again = next_batch(&mut batches, SOON).await;
        assert_eq!(again.len(), 20);
        ack_all(again).await;
    }
    fx.teardown().await;
}

// After a drain two of three subscriptions found nothing to take and wait for one message, though
// the queue is empty. They ask the server, so the next burst is dealt to all three again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_burst_after_a_drained_backlog_is_shared() {
    let Some(fx) = JetStreamFixture::open("batch", "drained").await else {
        return;
    };
    operators_limits(&fx, pull::Config::default()).await;
    // Stored before the subscriptions open, as for a service that starts on a backlog.
    for i in 0..1000u32 {
        fx.publish(LEAF, &i.to_le_bytes()).await;
    }
    let mut consumers = Vec::new();
    for _ in 0..3 {
        let consumer = fx
            .connected
            .subscribe_with(limited(&fx))
            .await
            .expect("the start failed");
        consumers.push(consumer);
    }
    let [one, two, three] = consumers.as_mut_slice() else {
        unreachable!("three subscriptions were opened");
    };
    {
        let one = pin!(one.batches(nonzero!(25)));
        let two = pin!(two.batches(nonzero!(25)));
        let three = pin!(three.batches(nonzero!(25)));
        let (mut one, mut two, mut three) = (Lent::new(one), Lent::new(two), Lent::new(three));
        let shares: [AtomicUsize; 3] = Default::default();
        let total = AtomicUsize::new(0);
        let goal = AtomicUsize::new(1000);
        let all = Notify::new();
        let bursts = async {
            all.notified().await;
            for burst in ["first", "second"] {
                sleep(SOON).await;
                for share in &shares {
                    share.store(0, Ordering::SeqCst);
                }
                total.store(0, Ordering::SeqCst);
                goal.store(12, Ordering::SeqCst);
                burst_in_one_go(&fx).await;
                all.notified().await;
                let got: Vec<_> = shares.iter().map(|n| n.load(Ordering::SeqCst)).collect();
                assert!(
                    got.iter().all(|&n| n >= 2),
                    "the {burst} burst was shared as {got:?}"
                );
            }
        };
        tokio::select! {
            () = bursts => {}
            () = take(&mut one, &shares[0], &total, &goal, &all) => {}
            () = take(&mut two, &shares[1], &total, &goal, &all) => {}
            () = take(&mut three, &shares[2], &total, &goal, &all) => {}
        }
    }
    fx.teardown().await;
}

// At a limit others hold, a subscription asks about its consumer at most once in `pull_expires`,
// and a message that is freed still comes at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_at_the_limit_asks_about_the_consumer_once_in_pull_expires() {
    let Some(fx) = JetStreamFixture::open("batch", "asking").await else {
        return;
    };
    stored_under_a_limit(&fx, Duration::from_secs(30)).await;
    let held = held_by_another(&fx, 10).await;
    let descriptor = limited(&fx).pull_expires(NonZeroDuration::from_secs(nonzero!(2)));
    let mut consumer = fx
        .connected
        .subscribe_with(descriptor)
        .await
        .expect("the start failed");
    let client = fx.connected.jetstream().client().clone();
    let mut questions = client
        .subscribe(format!("$JS.API.CONSUMER.INFO.{}.it-limits", fx.stream))
        .await
        .expect("subscribing to the questions failed");
    client.flush().await.expect("flush failed");
    {
        let batches = pin!(consumer.batches(nonzero!(25)));
        let mut batches = Lent::new(batches);
        let held_up = timeout(Duration::from_secs(7), batches.next()).await;
        assert!(held_up.is_err(), "a batch beyond the limit");
        let asked = count(&mut questions);
        assert!(
            (2..=4).contains(&asked),
            "{asked} questions in 3.5 idle waits"
        );

        held[0].ack().await.expect("ack failed");
        let batch = next_batch(&mut batches, SOON).await;
        assert_eq!(batch.len(), 1);
        ack_all(batch).await;
    }
    fx.teardown().await;
}
