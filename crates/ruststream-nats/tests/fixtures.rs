//! What the live suites stand on: a connection that skips without a server, a stream of a test's
//! own, and the server's view of the consumers on it.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_nats::jetstream::consumer::Info as ConsumerInfo;
use async_nats::jetstream::stream::Config as StreamConfig;
use futures::{Stream, StreamExt};
use ruststream::runtime::PublishExt;
use ruststream::{Broker, ConnectedBroker};
use ruststream_nats::{
    ConnectedNatsBroker, JetStreamPublish, JetStreamSubject, NatsBroker, NatsError, NatsMessage,
};
use tokio::time::timeout;

use crate::live;
use crate::raw::raw;

/// The pause between two reads of the server's own state while waiting for it to settle.
const POLL: Duration = Duration::from_millis(20);

/// The server's URL and a live connection to it, or `None` to skip the test. Under
/// `RUSTSTREAM_REQUIRE_LIVE` a skip is a failure instead.
pub(crate) async fn connect_or_skip() -> Option<(String, ConnectedNatsBroker)> {
    let url = live::url("NATS_TEST_URL")?;
    match NatsBroker::new(url.as_str()).connect().await {
        Ok(connected) => Some((url, connected)),
        Err(err) => {
            live::unreachable(&url, &err);
            None
        }
    }
}

/// The next delivery on `stream`, or a failure naming what was waited for.
pub(crate) async fn next_delivery<S>(stream: &mut S, within: Duration) -> NatsMessage
where
    S: Stream<Item = Result<NatsMessage, NatsError>> + Unpin,
{
    timeout(within, stream.next())
        .await
        .expect("timed out waiting for a delivery")
        .expect("the subscription stream ended")
        .expect("the subscription reported an error")
}

/// What the server says about the consumer named `durable` on `stream`.
pub(crate) async fn consumer_info(
    connected: &ConnectedNatsBroker,
    stream: &str,
    durable: &str,
) -> ConsumerInfo {
    connected
        .jetstream()
        .get_stream(stream)
        .await
        .expect("get_stream failed")
        .consumer_info(durable)
        .await
        .expect("consumer_info failed")
}

/// The server's view of the consumer once `ready` holds, or a failure naming what was waited for.
/// The consumer's counters move when the server acts, so they are polled rather than slept on.
pub(crate) async fn until_consumer(
    connected: &ConnectedNatsBroker,
    stream: &str,
    durable: &str,
    what: &str,
    within: Duration,
    ready: impl Fn(&ConsumerInfo) -> bool + Send + Sync,
) -> ConsumerInfo {
    timeout(within, async {
        loop {
            let info = consumer_info(connected, stream, durable).await;
            if ready(&info) {
                return info;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the consumer never reported {what}"))
}

/// A live connection plus a stream of its own over `ruststream.<area>.<prefix>.<unique>.>`,
/// created here and deleted on teardown.
pub(crate) struct JetStreamFixture {
    /// The server both the fixture and a service under test connect to.
    pub(crate) url: String,
    pub(crate) connected: ConnectedNatsBroker,
    pub(crate) base: String,
    pub(crate) stream: String,
}

impl JetStreamFixture {
    /// `None` skips the test when there is no reachable server.
    pub(crate) async fn open(area: &str, prefix: &str) -> Option<Self> {
        let (url, connected) = connect_or_skip().await?;
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        let base = format!("ruststream.{area}.{prefix}.{suffix}");
        let stream = format!(
            "RS_IT_{}_{}_{suffix}",
            area.to_uppercase(),
            prefix.to_uppercase()
        );
        connected
            .jetstream()
            .create_stream(StreamConfig {
                name: stream.clone(),
                subjects: vec![format!("{base}.>")],
                ..Default::default()
            })
            .await
            .expect("create_stream failed");
        Some(Self {
            url,
            connected,
            base,
            stream,
        })
    }

    pub(crate) fn subject(&self, leaf: &str) -> String {
        format!("{}.{leaf}", self.base)
    }

    /// A descriptor reading `<base>.<leaf>` from this fixture's stream.
    pub(crate) fn consumer(&self, leaf: &str) -> JetStreamSubject {
        JetStreamSubject::new(self.subject(leaf), self.stream.clone())
    }

    /// Returns once the stream has stored the message, so what a test does next finds it there.
    pub(crate) async fn publish(&self, leaf: &str, payload: &[u8]) {
        self.connected
            .publisher(JetStreamPublish::default())
            .message(&raw(payload))
            .to(self.subject(leaf))
            .publish()
            .await
            .expect("publish failed");
    }

    pub(crate) async fn teardown(self) {
        let _ = self.connected.jetstream().delete_stream(&self.stream).await;
        self.connected.shutdown().await.expect("shutdown failed");
    }
}
