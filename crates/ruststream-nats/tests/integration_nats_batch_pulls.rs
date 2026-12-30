//! How long a `JetStream` batch waits for the server, against a real NATS server: at the
//! consumer's `max_ack_pending`, on an idle queue and on a redelivery, and what each subscription
//! asks for once the queue is empty.
//!
//! Skipped unless `NATS_TEST_URL` is set (see `integration_nats.rs` for how to run). The bounds
//! are fractions of `pull_expires`, so a distant server does not decide a test.

use std::collections::BTreeSet;
use std::pin::pin;
use std::time::Duration;

use async_nats::jetstream::AckKind;
use async_nats::jetstream::consumer::{PullConsumer, pull};
use async_nats::{ConnectOptions, Subscriber};
use futures::{FutureExt, Stream, StreamExt};
use ruststream::{BatchSubscriber, IncomingMessage, Settle};
use ruststream_nats::prelude::*;
use ruststream_nats::{ConnectedNatsBroker, NatsError, NatsMessage, NonZeroDuration};
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::time::{Instant, sleep, timeout, timeout_at};

use crate::fixtures::{JetStreamFixture, connect_or_skip};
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

/// Reads one subscription's batches for as long as it is polled, and reports each payload.
async fn take<S>(batches: &mut S, read: &UnboundedSender<Vec<u8>>)
where
    S: Stream<Item = Result<Vec<NatsMessage>, NatsError>> + Unpin,
{
    loop {
        let batch = batches
            .next()
            .await
            .expect("stream ended")
            .expect("batch error");
        for message in &batch {
            read.send(message.payload().to_vec())
                .expect("the test stopped reading");
        }
        ack_all(batch).await;
    }
}

/// Publishes 12 messages back to back, without waiting for the stream to store any.
async fn burst_in_one_go(fx: &JetStreamFixture) {
    let client = fx.connected.jetstream().client().clone();
    for i in 0..12u8 {
        client
            .publish(fx.subject(LEAF), vec![i].into())
            .await
            .expect("publish failed");
    }
}

/// The inbox of each replica's connection: it names the replica in its pull requests.
const INBOXES: [&str; 3] = ["_INBOX.replica-a", "_INBOX.replica-b", "_INBOX.replica-c"];

/// A connection of its own, as each replica of a service has.
async fn replica(url: &str, inbox: &str) -> ConnectedNatsBroker {
    NatsBroker::new(url)
        .with_options(ConnectOptions::new().custom_inbox_prefix(inbox))
        .connect()
        .await
        .expect("a replica could not connect")
}

/// Waits until the last pull request of every replica asks for a whole batch for a whole
/// `pull_expires`, and the server counts all of them as waiting. The bound only ends a broken run.
async fn every_replica_waits_in_full(
    consumer: &PullConsumer,
    pulls: &mut Subscriber,
    whole: &mut [bool; 3],
    when: &str,
) {
    let note = |pull: async_nats::Message, whole: &mut [bool; 3]| {
        let reply = pull.reply.expect("a pull request names its inbox");
        let replica = INBOXES
            .iter()
            .position(|inbox| reply.starts_with(inbox))
            .expect("a pull request of no replica");
        let asked: Value = serde_json::from_slice(&pull.payload).expect("not a pull request");
        // The protocol states `expires` in nanoseconds.
        whole[replica] = asked["batch"] == 25
            && asked["expires"].as_u64().map(Duration::from_nanos) == Some(WHOLE_EXPIRES);
    };
    // Read from the server only once every replica waits in full.
    let mut waiting = None;
    let state = async {
        loop {
            while let Some(Some(pull)) = pulls.next().now_or_never() {
                note(pull, whole);
            }
            if whole.iter().all(|&whole| whole) {
                let info = consumer.get_info().await.expect("consumer info failed");
                waiting = Some(info.num_waiting);
                if info.num_waiting == 3 {
                    break;
                }
            }
            // The server counts a request a moment after it is sent.
            if let Ok(pull) = timeout(Duration::from_millis(50), pulls.next()).await {
                note(pull.expect("the pull requests ended"), whole);
            }
        }
    };
    let reached = timeout(BROKEN, state).await.is_ok();
    assert!(
        reached,
        "{when}: the replicas waiting for a whole batch are {whole:?}, num_waiting {waiting:?}"
    );
}

/// The `pull_expires` of a whole wait.
const WHOLE_EXPIRES: Duration = Duration::from_secs(5);
/// Longer than anything a working subscription takes.
const BROKEN: Duration = Duration::from_secs(30);

// Which replica the server gives a message to is its own choice. What the crate answers for is
// that each of them asks for a whole batch once the queue is empty, after a backlog as after a
// burst.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_subscription_waits_for_a_whole_batch_once_the_queue_is_empty() {
    let Some(fx) = JetStreamFixture::open("batch", "drained").await else {
        return;
    };
    operators_limits(&fx, pull::Config::default()).await;
    // Stored before the subscriptions open, as for a service that starts on a backlog.
    for i in 0..1000u32 {
        fx.publish(LEAF, &i.to_le_bytes()).await;
    }
    let consumer: PullConsumer = fx
        .connected
        .jetstream()
        .get_stream(&fx.stream)
        .await
        .expect("get_stream failed")
        .get_consumer("it-limits")
        .await
        .expect("get_consumer failed");
    let mut pulls = pull_requests(&fx).await;
    let url = connect_or_skip().await.expect("no server").0;
    let replicas = [
        replica(&url, INBOXES[0]).await,
        replica(&url, INBOXES[1]).await,
        replica(&url, INBOXES[2]).await,
    ];
    let mut consumers = Vec::new();
    for replica in &replicas {
        let descriptor = limited(&fx).pull_expires(NonZeroDuration::from_secs(nonzero!(5)));
        let subscriber = replica
            .subscribe_with(descriptor)
            .await
            .expect("the start failed");
        consumers.push(subscriber);
    }
    let [one, two, three] = consumers.as_mut_slice() else {
        unreachable!("three subscriptions were opened");
    };
    {
        let one = pin!(one.batches(nonzero!(25)));
        let two = pin!(two.batches(nonzero!(25)));
        let three = pin!(three.batches(nonzero!(25)));
        let (mut one, mut two, mut three) = (Lent::new(one), Lent::new(two), Lent::new(three));
        let (read, mut payloads) = unbounded_channel();
        let checks = async {
            let mut whole = [false; 3];
            for _ in 0..1000 {
                timeout(BROKEN, payloads.recv())
                    .await
                    .expect("the backlog was not read");
            }
            every_replica_waits_in_full(&consumer, &mut pulls, &mut whole, "after the backlog")
                .await;

            burst_in_one_go(&fx).await;
            let mut burst = Vec::new();
            while burst.len() < 12 {
                let payload = timeout(BROKEN, payloads.recv())
                    .await
                    .expect("the burst was not read");
                burst.extend(payload);
            }
            every_replica_waits_in_full(&consumer, &mut pulls, &mut whole, "after the burst").await;
            while let Ok(payload) = payloads.try_recv() {
                burst.push(payload);
            }
            burst.sort_unstable();
            let published: Vec<_> = (0..12u8).map(|i| vec![i]).collect();
            assert_eq!(burst, published, "the burst did not arrive once each");
        };
        tokio::select! {
            () = checks => {}
            () = take(&mut one, &read) => {}
            () = take(&mut two, &read) => {}
            () = take(&mut three, &read) => {}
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
