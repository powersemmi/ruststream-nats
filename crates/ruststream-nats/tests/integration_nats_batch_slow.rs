//! `JetStream` batches over a link that is slow, silent or refusing, against a real NATS server.
//!
//! The subscription connects through [`Proxy`]; what the test stores and reads back goes to the
//! server directly. Skipped unless `NATS_TEST_URL` is set.

use std::pin::pin;
use std::time::Duration;

use async_nats::jetstream::consumer::pull;
use futures::{FutureExt, StreamExt};
use ruststream::{BatchSubscriber, Broker, ConnectedBroker, IncomingMessage, Settle};
use ruststream_nats::prelude::*;
use ruststream_nats::{ConnectedNatsBroker, NonZeroDuration};
use tokio::time::{Instant, timeout, timeout_at};

use crate::fixtures::JetStreamFixture;
use crate::lent::Lent;
use crate::live::{self, proxy::Link, proxy::Proxy};

const LEAF: &str = "orders";
const MESSAGES: u8 = 12;
const PAYLOAD: usize = 64 * 1024;
/// Twelve payloads of 64 KiB at this rate take eight seconds, 0.66 s each: more than the
/// `pull_expires` of one second and the five seconds after it, with no gap near that.
const SLOW: Link = Link::Slow(100_000);

/// A fixture, and a connection to the same server over `link`.
async fn over(area: &str, link: Link) -> Option<(JetStreamFixture, ConnectedNatsBroker, Proxy)> {
    let fx = JetStreamFixture::open("batch", area).await?;
    let server = live::url("NATS_TEST_URL")?;
    let proxy = Proxy::open(&server, link).await;
    let linked = NatsBroker::new(proxy.url())
        .connect()
        .await
        .expect("connecting through the proxy failed");
    Some((fx, linked, proxy))
}

fn descriptor(fx: &JetStreamFixture, expires: NonZeroDuration) -> JetStreamSubject {
    fx.consumer(LEAF)
        .filter_subject(fx.subject(LEAF))
        .pull_expires(expires)
}

/// Stores `count` payloads of `len` bytes, each starting with its number.
async fn store(fx: &JetStreamFixture, count: u8, len: usize) {
    for number in 0..count {
        let mut payload = vec![0; len];
        payload[0] = number;
        fx.publish(LEAF, &payload).await;
    }
}

// Each test but the one of a stored message stores after it subscribed: the first pull then finds the queue empty by the start
// and waits for `pull_expires`. A pull for a queue with messages in it waits 10 ms, and the server
// closes it with what it has sent by then.

/// A batch that takes longer to arrive than `pull_expires` and five seconds goes on while its
/// messages arrive: every one comes, in order and on its first delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_goes_on_while_its_messages_arrive() {
    let Some((fx, linked, _proxy)) = over("slow", SLOW).await else {
        return;
    };
    let mut consumer = linked
        .subscribe_with(descriptor(&fx, NonZeroDuration::from_secs(nonzero!(1))))
        .await
        .expect("the start failed");
    store(&fx, MESSAGES, PAYLOAD).await;
    {
        let batches = pin!(consumer.batches(nonzero!(12)));
        let mut batches = Lent::new(batches);
        let until = Instant::now() + Duration::from_secs(20);
        let mut seen = Vec::new();
        let (mut since, mut longest) = (Instant::now(), Duration::ZERO);
        while seen.len() < usize::from(MESSAGES) {
            let Ok(batch) = timeout_at(until, batches.next()).await else {
                break;
            };
            longest = longest.max(since.elapsed());
            since = Instant::now();
            for message in batch.expect("stream ended").expect("batch error") {
                seen.push((message.payload()[0], message.redelivery_count()));
                message.ack().await.expect("ack failed");
            }
        }
        let expected: Vec<_> = (0..MESSAGES).map(|number| (number, Some(1))).collect();
        assert_eq!(seen, expected);
        assert!(
            longest > Duration::from_secs(6),
            "no batch took long enough to try the link: {longest:?}"
        );
    }
    drop(consumer);
    linked.shutdown().await.expect("shutdown failed");
    fx.teardown().await;
}

/// A consumer that delivers once loses nothing to a batch that takes long to arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_batch_loses_nothing_of_a_consumer_that_delivers_once() {
    let Some((fx, linked, _proxy)) = over("once", SLOW).await else {
        return;
    };
    fx.connected
        .jetstream()
        .get_stream(&fx.stream)
        .await
        .expect("get_stream failed")
        .create_consumer(pull::Config {
            durable_name: Some("it-once".to_owned()),
            filter_subject: fx.subject(LEAF),
            max_deliver: 1,
            ..Default::default()
        })
        .await
        .expect("the operator's consumer was refused");
    let mut consumer = linked
        .subscribe_with(
            fx.consumer(LEAF)
                .durable("it-once")
                .pull_expires(NonZeroDuration::from_secs(nonzero!(1))),
        )
        .await
        .expect("the start failed");
    store(&fx, MESSAGES, PAYLOAD).await;
    let mut seen = Vec::new();
    {
        let batches = pin!(consumer.batches(nonzero!(12)));
        let mut batches = Lent::new(batches);
        let until = Instant::now() + Duration::from_secs(20);
        while seen.len() < usize::from(MESSAGES) {
            let Ok(batch) = timeout_at(until, batches.next()).await else {
                break;
            };
            for message in batch.expect("stream ended").expect("batch error") {
                seen.push(message.payload()[0]);
                message.ack().await.expect("ack failed");
            }
        }
    }
    assert_eq!(seen, (0..MESSAGES).collect::<Vec<_>>());
    drop(consumer);
    linked.shutdown().await.expect("shutdown failed");
    fx.teardown().await;
}

/// A message that was there before the subscription is waited for as long as one that comes later:
/// the pull that takes it waits 10 ms for the server, and the link needs six and a half seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_message_longer_on_the_way_than_a_short_pull_is_not_lost() {
    let Some((fx, linked, _proxy)) = over("stored", SLOW).await else {
        return;
    };
    fx.connected
        .jetstream()
        .get_stream(&fx.stream)
        .await
        .expect("get_stream failed")
        .create_consumer(pull::Config {
            durable_name: Some("it-stored".to_owned()),
            filter_subject: fx.subject(LEAF),
            max_deliver: 1,
            ..Default::default()
        })
        .await
        .expect("the operator's consumer was refused");
    store(&fx, 1, 10 * PAYLOAD).await;
    let mut consumer = linked
        .subscribe_with(
            fx.consumer(LEAF)
                .durable("it-stored")
                .pull_expires(NonZeroDuration::from_secs(nonzero!(5))),
        )
        .await
        .expect("the start failed");
    {
        let batches = pin!(consumer.batches(nonzero!(12)));
        let mut batches = Lent::new(batches);
        let started = Instant::now();
        let batch = timeout(Duration::from_secs(20), batches.next())
            .await
            .expect("the message was lost")
            .expect("stream ended")
            .expect("batch error");
        assert!(
            started.elapsed() > Duration::from_secs(6),
            "the link was not slow enough to try the pull"
        );
        assert_eq!(batch.len(), 1);
        for message in batch {
            message.ack().await.expect("ack failed");
        }
    }
    drop(consumer);
    linked.shutdown().await.expect("shutdown failed");
    fx.teardown().await;
}

/// A server that stops answering still ends the batch, and the subscription asks again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pull_the_server_stops_answering_hands_over_the_batch() {
    let Some((fx, linked, _proxy)) = over("silent", Link::SilentFromTheFirstStatus).await else {
        return;
    };
    let mut pulls = fx
        .connected
        .jetstream()
        .client()
        .subscribe(format!("$JS.API.CONSUMER.MSG.NEXT.{}.>", fx.stream))
        .await
        .expect("subscribing to the pulls failed");
    let mut consumer = linked
        .subscribe_with(descriptor(&fx, NonZeroDuration::from_secs(nonzero!(1))))
        .await
        .expect("the start failed");
    store(&fx, 2, 8).await;
    {
        let batches = pin!(consumer.batches(nonzero!(5)));
        let mut batches = Lent::new(batches);
        let started = Instant::now();
        let batch = timeout(Duration::from_secs(10), batches.next())
            .await
            .expect("the batch never ended")
            .expect("stream ended")
            .expect("batch error");
        assert!(
            started.elapsed() > Duration::from_secs(4),
            "the server answered: the silence was not tried"
        );
        assert_eq!(batch.len(), 2);
        for message in batch {
            message.ack().await.expect("ack failed");
        }
        while pulls.next().now_or_never().flatten().is_some() {}
        assert!(
            timeout(Duration::from_millis(100), batches.next())
                .await
                .is_err(),
            "a silent server handed a batch out"
        );
        timeout(Duration::from_secs(2), pulls.next())
            .await
            .expect("the subscription asked for nothing more");
    }
    drop(consumer);
    linked.shutdown().await.expect("shutdown failed");
    fx.teardown().await;
}

/// A status that refuses a pull hands over what the batch holds, and is the error of an empty one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_after_messages_hands_the_batch_over() {
    let Some((fx, linked, _proxy)) = over("refused", Link::Refusing).await else {
        return;
    };
    let mut consumer = linked
        .subscribe_with(descriptor(&fx, NonZeroDuration::from_millis(nonzero!(300))))
        .await
        .expect("the start failed");
    store(&fx, 2, 8).await;
    {
        let batches = pin!(consumer.batches(nonzero!(5)));
        let mut batches = Lent::new(batches);
        let batch = timeout(Duration::from_secs(3), batches.next())
            .await
            .expect("timed out waiting for batch")
            .expect("stream ended")
            .expect("batch error");
        assert_eq!(batch.len(), 2);
        for message in batch {
            message.ack().await.expect("ack failed");
        }
        let err = timeout(Duration::from_secs(3), batches.next())
            .await
            .expect("timed out waiting for the refusal")
            .expect("stream ended")
            .expect_err("the pull was not refused")
            .to_string();
        assert!(err.contains("409"), "{err}");
    }
    drop(consumer);
    linked.shutdown().await.expect("shutdown failed");
    fx.teardown().await;
}
