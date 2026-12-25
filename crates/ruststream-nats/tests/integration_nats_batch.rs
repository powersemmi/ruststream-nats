//! `JetStream` batch semantics of [`ruststream::BatchSubscriber`] against a real NATS server.
//!
//! The server-side half of the batches the in-process transport reproduces
//! (`a_jetstream_batch_hands_over_what_the_consumer_has` in `in_process_nats.rs`): these drive
//! `batches()` directly, so the fetch loop is held to the server's own pull semantics.
//!
//! Skipped unless `NATS_TEST_URL` is set (see `integration_nats.rs` for how to run).

use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;
use ruststream::runtime::PublishExt;
use ruststream::{BatchSubscriber, IncomingMessage, Settle, nonzero};
use ruststream_nats::{JetStreamSubject, NatsPublish, NonZeroDuration};
use tokio::time::timeout;

use crate::fixtures::JetStreamFixture;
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

    let publisher = fx.connected.publisher(NatsPublish);
    let total = 7u8;
    for i in 0..total {
        publisher
            .message(&raw([i]))
            .to(fx.subject(LEAF))
            .publish()
            .await
            .expect("publish failed");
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
