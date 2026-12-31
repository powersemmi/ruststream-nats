//! What the crate does on the delivery a `JetStream` consumer will not repeat, over a real server.
//!
//! A test that observes that nothing more happens has no event to wait for, so it waits out a
//! quiet window. Skipped unless `NATS_TEST_URL` is set.

use std::io;
use std::pin::pin;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use async_nats::jetstream::consumer::{AckPolicy, Info, pull};
use async_nats::jetstream::stream::Config as StreamConfig;
use async_nats::jetstream::{self};
use async_nats::{ConnectOptions, HeaderMap};
use futures::StreamExt;
#[cfg(not(feature = "testing"))]
use ruststream::diagnostics::TracingLogger;
use ruststream::{
    Broker, ConnectedBroker, RetryDeclaration, Settle, Subscriber, SubscriptionSource,
};
use ruststream_nats::ConnectedNatsBroker;
use ruststream_nats::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::fixtures::connect_or_skip;

/// How long "nothing more happens" is watched.
const QUIET: Duration = Duration::from_secs(2);
/// How long something that should happen is given.
const PATIENCE: Duration = Duration::from_secs(30);

#[derive(Debug, Serialize, Deserialize, ruststream::Outgoing)]
struct Order {
    id: u64,
}

macro_rules! handler {
    ($name:ident, $stream:literal, $outcome:expr) => {
        #[subscriber(JetStreamSubject::new(concat!($stream, ".in"), $stream).durable("svc"))]
        async fn $name(order: &Order) -> HandlerOutcome {
            let _ = order.id;
            $outcome
        }
    };
}

#[subscriber(JetStreamSubject::new("MDNAMED.in", "MDNAMED")
    .durable("svc")
    .max_deliver(nonzero!(3u32)))]
async fn named_limit(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(Duration::from_millis(100))
}
handler!(
    operators_limit,
    "MDOPS",
    HandlerOutcome::retry_after(Duration::from_millis(100))
);
handler!(cap_below, "MDCAP", HandlerOutcome::retry());
handler!(
    delayed_on_the_last,
    "MDLAST",
    HandlerOutcome::retry_after(Duration::from_secs(60))
);
handler!(no_dead, "MDNODEAD", HandlerOutcome::retry());
handler!(slow_confirm, "MDSLOW", HandlerOutcome::retry());
handler!(stopping, "MDSTOP", HandlerOutcome::retry());
handler!(refused, "MDREFUSED", HandlerOutcome::retry());
handler!(silent_below, "MDSILENTCAP", HandlerOutcome::retry());
handler!(silent_at_limit, "MDSILENT", HandlerOutcome::retry());
handler!(silent_many, "MDMANY", HandlerOutcome::retry());
handler!(unfinished, "MDLEFT", HandlerOutcome::retry());
handler!(no_stream, "MDNOSTREAM", HandlerOutcome::retry());
handler!(same_stream, "MDSAME", HandlerOutcome::retry());
handler!(other_stream, "MDOTHER", HandlerOutcome::retry());
handler!(silent_beside, "MDSHARE", HandlerOutcome::retry());
handler!(neighbour, "MDBESIDE", HandlerOutcome::ack());
handler!(free_at_once, "MDFREE", HandlerOutcome::retry());
handler!(
    free_later,
    "MDFREELATER",
    HandlerOutcome::retry_after(Duration::from_millis(100))
);
handler!(free_silent, "MDFREESILENT", HandlerOutcome::retry());

#[cfg(not(feature = "testing"))]
#[subscriber(JetStreamSubject::new("MDQUIET.in", "MDQUIET")
    .durable("svc")
    .max_deliver(nonzero!(2u32)))]
async fn delayed_to_the_end(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(Duration::from_millis(100))
}

#[subscriber(JetStreamSubject::new("MDBATCH.in", "MDBATCH").durable("svc"))]
async fn spent_batch(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::retry()
}

#[subscriber(JetStreamSubject::new("MDSTOPB.in", "MDSTOPB").durable("svc"))]
async fn stopped_batch(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::retry()
}

#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log lock").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A second subscriber, never the default of any thread. With one alone, `tracing` asks only the
/// thread that first reaches a log line whether anyone listens: a test running beside this one
/// answers no for the whole process, and the line is never captured.
static BESIDE: LazyLock<tracing::Dispatch> = LazyLock::new(|| {
    tracing::Dispatch::new(tracing_subscriber::fmt().with_writer(io::sink).finish())
});

impl Log {
    /// Captures what the current thread logs, which on a current-thread runtime is everything.
    pub(crate) fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        LazyLock::force(&BESIDE);
        let log = Self::default();
        let sink = log.clone();
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || sink.clone())
                .finish(),
        );
        (log, guard)
    }

    pub(crate) fn lines(&self, level: &str, needle: &str) -> Vec<String> {
        String::from_utf8(self.0.lock().expect("log lock").clone())
            .expect("utf-8")
            .lines()
            .filter(|line| line.contains(level) && line.contains(needle))
            .map(str::to_owned)
            .collect()
    }
}

/// A plain async-nats client that sets the streams up and reads what the server holds.
struct Rig {
    url: String,
    client: async_nats::Client,
    js: jetstream::Context,
    name: &'static str,
}

impl Rig {
    async fn open(name: &'static str) -> Option<Self> {
        let (url, _) = connect_or_skip().await?;
        let client = async_nats::connect(&url).await.expect("connect");
        let js = jetstream::new(client.clone());
        let _ = js.delete_stream(name).await;
        let _ = js.delete_stream(format!("{name}DEAD")).await;
        Some(Self {
            url,
            client,
            js,
            name,
        })
    }

    fn input(&self) -> String {
        format!("{}.in", self.name)
    }

    fn dead(&self) -> String {
        format!("{}.dead", self.name)
    }

    /// The stream of the input, which holds the dead subject too where `with_dead` says so.
    async fn stream(&self, with_dead: bool) {
        let mut subjects = vec![self.input()];
        if with_dead {
            subjects.push(self.dead());
        }
        self.js
            .create_stream(StreamConfig {
                name: self.name.to_owned(),
                subjects,
                ..Default::default()
            })
            .await
            .expect("create_stream");
    }

    /// A stream of the dead subject alone, under the settings of `config`.
    async fn dead_stream(&self, config: StreamConfig) {
        self.js
            .create_stream(StreamConfig {
                name: format!("{}DEAD", self.name),
                subjects: vec![self.dead()],
                ..config
            })
            .await
            .expect("create the dead stream");
    }

    async fn consumer(&self, max_deliver: i64, ack_wait: Duration) {
        self.js
            .get_stream(self.name)
            .await
            .expect("stream")
            .create_consumer(pull::Config {
                durable_name: Some("svc".to_owned()),
                ack_policy: AckPolicy::Explicit,
                max_deliver,
                ack_wait,
                max_ack_pending: 2000,
                filter_subject: self.input(),
                ..Default::default()
            })
            .await
            .expect("create_consumer");
    }

    async fn publish(&self, count: u64) {
        for id in 0..count {
            self.js
                .publish(
                    self.input(),
                    serde_json::to_vec(&Order { id }).expect("encodes").into(),
                )
                .await
                .expect("publish")
                .await
                .expect("stored");
        }
    }

    async fn info(&self) -> Info {
        self.js
            .get_stream(self.name)
            .await
            .expect("stream")
            .consumer_info("svc")
            .await
            .expect("consumer info")
    }

    /// How many messages the stream `suffix` of this rig stores on the dead subject.
    async fn stored_dead(&self, suffix: &str) -> usize {
        let stream = self
            .js
            .get_stream(format!("{}{suffix}", self.name))
            .await
            .expect("stream");
        let mut subjects = stream
            .info_with_subjects(self.dead())
            .await
            .expect("stream info");
        let mut stored = 0;
        while let Some(subject) = subjects.next().await {
            stored += subject.expect("subject count").1;
        }
        stored
    }

    async fn listen(&self, subject: String) -> async_nats::Subscriber {
        let subscriber = self.client.subscribe(subject).await.expect("subscribe");
        self.client.flush().await.expect("flush");
        subscriber
    }

    async fn close(&self) {
        let _ = self.js.delete_stream(self.name).await;
        let _ = self.js.delete_stream(format!("{}DEAD", self.name)).await;
    }
}

/// Waits until `what` answers `true`, for as long as `PATIENCE`.
async fn until<F: Future<Output = bool>>(what: &str, mut fact: impl FnMut() -> F) {
    let started = Instant::now();
    while !fact().await {
        assert!(started.elapsed() < PATIENCE, "never: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn next(subscriber: &mut async_nats::Subscriber) -> async_nats::Message {
    tokio::time::timeout(PATIENCE, subscriber.next())
        .await
        .expect("nothing arrived")
        .expect("the subscription ended")
}

async fn quiet(subscriber: &mut async_nats::Subscriber) {
    if let Ok(message) = tokio::time::timeout(QUIET, subscriber.next()).await {
        panic!("one more arrived: {message:?}");
    }
}

/// Starts the app of one mount against the rig's server.
macro_rules! start {
    ($url:expr, |$b:ident| $mount:expr) => {
        RustStream::new(AppInfo::new("max-deliver", "0.1.0"))
            .with_broker(NatsBroker::new($url), |$b| $mount)
            .start()
            .await
            .expect("the service starts")
    };
}

/// One message, a handler that only ever asks for a retry, a dead letter: what is left behind.
async fn one_dead_letter(rig: &Rig, deliveries: u64, dead: &mut async_nats::Subscriber) {
    let letter = next(dead).await;
    quiet(dead).await;
    let info = rig.info().await;
    assert_eq!(info.delivered.consumer_sequence, deliveries);
    assert_eq!(info.num_ack_pending, 0, "the original is acknowledged");
    assert_eq!(&letter.payload[..], br#"{"id":0}"#);
    assert_eq!(
        letter
            .headers
            .as_ref()
            .and_then(|headers| headers.get("x-ruststream-retry-count"))
            .map(async_nats::HeaderValue::as_str),
        Some("1")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_named_server_limit_below_max_attempts_dead_letters() {
    let Some(rig) = Rig::open("MDNAMED").await else {
        return;
    };
    rig.stream(false).await;
    let mut dead = rig.listen(rig.dead()).await;
    let running = start!(rig.url.clone(), |b| {
        b.include(named_limit)
            .max_attempts(nonzero!(5u32))
            .dead_letter("MDNAMED.dead")
    });
    rig.publish(1).await;

    one_dead_letter(&rig, 3, &mut dead).await;
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_limit_of_somebody_elses_consumer_dead_letters() {
    let Some(rig) = Rig::open("MDOPS").await else {
        return;
    };
    rig.stream(false).await;
    rig.consumer(3, Duration::from_secs(5)).await;
    let mut dead = rig.listen(rig.dead()).await;
    let running = start!(rig.url.clone(), |b| {
        b.include(operators_limit).dead_letter("MDOPS.dead")
    });
    rig.publish(1).await;

    one_dead_letter(&rig, 3, &mut dead).await;
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_attempts_below_the_server_limit_acts_first() {
    let Some(rig) = Rig::open("MDCAP").await else {
        return;
    };
    rig.stream(false).await;
    rig.consumer(10, Duration::from_secs(5)).await;
    let mut dead = rig.listen(rig.dead()).await;
    let running = start!(rig.url.clone(), |b| {
        b.include(cap_below)
            .max_attempts(nonzero!(2u32))
            .dead_letter("MDCAP.dead")
    });
    rig.publish(1).await;

    one_dead_letter(&rig, 2, &mut dead).await;
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_retry_of_the_last_delivery_is_dead_lettered_at_once() {
    let Some(rig) = Rig::open("MDLAST").await else {
        return;
    };
    rig.stream(false).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    let mut dead = rig.listen(rig.dead()).await;
    let running = start!(rig.url.clone(), |b| {
        b.include(delayed_on_the_last).dead_letter("MDLAST.dead")
    });
    rig.publish(1).await;

    one_dead_letter(&rig, 1, &mut dead).await;
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

// Without a dead letter the last retry is a plain refusal, so the server says it gave up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_a_dead_letter_the_server_ends_it_and_says_so() {
    let Some(rig) = Rig::open("MDNODEAD").await else {
        return;
    };
    rig.stream(false).await;
    rig.consumer(2, Duration::from_secs(30)).await;
    let mut advisories = rig
        .listen("$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.MDNODEAD.svc".to_owned())
        .await;
    let running = start!(rig.url.clone(), |b| b.include(no_dead));
    rig.publish(1).await;

    next(&mut advisories).await;
    assert_eq!(rig.info().await.delivered.consumer_sequence, 2);
    let mut stream = rig.js.get_stream("MDNODEAD").await.expect("stream");
    assert_eq!(stream.info().await.expect("info").state.messages, 1);
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

/// A middleman that holds every chunk for `one_way` in each direction, without slowing the stream
/// behind it.
async fn delayed(server: &str, one_way: Duration) -> String {
    recorded(server, one_way).await.0
}

/// [`delayed`], which also records what the client wrote.
async fn recorded(server: &str, one_way: Duration) -> (String, Arc<Mutex<Vec<u8>>>) {
    let written = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&written);
    let upstream = server.trim_start_matches("nats://").to_owned();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("address").port();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let server = TcpStream::connect(&upstream).await.expect("upstream");
            client.set_nodelay(true).expect("nodelay");
            server.set_nodelay(true).expect("nodelay");
            let (from_client, to_client) = client.into_split();
            let (from_server, to_server) = server.into_split();
            carry(from_client, to_server, one_way, Some(Arc::clone(&record)));
            carry(from_server, to_client, one_way, None);
        }
    });
    (format!("nats://127.0.0.1:{port}"), written)
}

fn carry(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    one_way: Duration,
    record: Option<Arc<Mutex<Vec<u8>>>>,
) {
    let (sender, mut receiver) = mpsc::unbounded_channel::<(tokio::time::Instant, Vec<u8>)>();
    tokio::spawn(async move {
        let mut chunk = vec![0; 64 * 1024];
        while let Ok(read @ 1..) = from.read(&mut chunk).await {
            let due = tokio::time::Instant::now() + one_way;
            if let Some(record) = &record {
                record.lock().expect("record").extend(&chunk[..read]);
            }
            if sender.send((due, chunk[..read].to_vec())).is_err() {
                return;
            }
        }
    });
    tokio::spawn(async move {
        while let Some((due, bytes)) = receiver.recv().await {
            tokio::time::sleep_until(due).await;
            if to.write_all(&bytes).await.is_err() {
                return;
            }
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spent_batch_of_a_thousand_leaves_one_letter_each() {
    let Some(rig) = Rig::open("MDBATCH").await else {
        return;
    };
    rig.stream(false).await;
    rig.dead_stream(StreamConfig::default()).await;
    rig.consumer(-1, Duration::from_secs(2)).await;
    rig.publish(1000).await;
    let url = delayed(&rig.url, Duration::from_millis(50)).await;
    let started = Instant::now();
    let mut replicas = Vec::new();
    for _ in 0..2 {
        replicas.push(start!(url.clone(), |b| {
            b.include(spent_batch.batch(nonzero!(1000)))
                .max_attempts(nonzero!(1u32))
                .dead_letter("MDBATCH.dead")
        }));
    }
    until("every original is settled", || async {
        let info = rig.info().await;
        info.ack_floor.stream_sequence == 1000 && info.num_ack_pending == 0
    })
    .await;
    eprintln!("1000 dead letters in {:?}", started.elapsed());
    // A duplicate would still be on its way, or a redelivery due.
    tokio::time::sleep(QUIET * 2).await;
    assert_eq!(rig.stored_dead("DEAD").await, 1000);
    for running in replicas {
        running.shutdown().await.expect("the service stops");
    }
    rig.close().await;
}

// The confirm and the acknowledgement take longer than the consumer's ack wait, so a delivery
// whose deadline was not extended is reported as given up although it is handled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_confirm_slower_than_the_ack_wait_raises_no_advisory() {
    let Some(rig) = Rig::open("MDSLOW").await else {
        return;
    };
    rig.stream(false).await;
    rig.dead_stream(StreamConfig::default()).await;
    rig.consumer(1, Duration::from_secs(2)).await;
    let mut advisories = rig
        .listen("$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.MDSLOW.svc".to_owned())
        .await;
    let url = delayed(&rig.url, Duration::from_millis(700)).await;
    let running = start!(url, |b| b.include(slow_confirm).dead_letter("MDSLOW.dead"));
    rig.publish(1).await;

    until("the letter is stored", || async {
        rig.stored_dead("DEAD").await == 1
    })
    .await;
    quiet(&mut advisories).await;
    assert_eq!(rig.info().await.ack_floor.stream_sequence, 1);
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_waits_for_the_letters_in_flight() {
    let Some(rig) = Rig::open("MDSTOPB").await else {
        return;
    };
    rig.stream(false).await;
    rig.dead_stream(StreamConfig::default()).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    // More than are published at once, so most are still waiting for their turn at the stop.
    rig.publish(600).await;
    let url = delayed(&rig.url, Duration::from_millis(300)).await;
    let running = start!(url, |b| {
        b.include(stopped_batch.batch(nonzero!(600)))
            .dead_letter("MDSTOPB.dead")
    });
    until("the first letter is stored", || async {
        rig.stored_dead("DEAD").await > 0
    })
    .await;
    running.shutdown().await.expect("the service stops");

    assert_eq!(rig.stored_dead("DEAD").await, 600);
    let info = rig.info().await;
    assert_eq!(
        (info.ack_floor.stream_sequence, info.num_ack_pending),
        (600, 0)
    );
    rig.close().await;
}

#[tokio::test]
async fn a_refused_letter_keeps_the_original_and_names_it() {
    let Some(rig) = Rig::open("MDREFUSED").await else {
        return;
    };
    let (log, _guard) = Log::capture();
    rig.stream(false).await;
    rig.dead_stream(StreamConfig {
        max_message_size: 1,
        ..Default::default()
    })
    .await;
    rig.consumer(1, Duration::from_secs(30)).await;
    let running = start!(rig.url.clone(), |b| {
        b.include(refused).dead_letter("MDREFUSED.dead")
    });
    rig.publish(1).await;

    until("the refusal is reported", || async {
        !log.lines("ERROR", "MDREFUSED").is_empty()
    })
    .await;
    let logged = &log.lines("ERROR", "MDREFUSED")[0];
    for part in ["stream=\"MDREFUSED\"", "sequence=1", "MDREFUSED.dead"] {
        assert!(logged.contains(part), "no {part} in {logged}");
    }
    let info = rig.info().await;
    assert_eq!(info.ack_floor.stream_sequence, 0, "the original stays");
    assert_eq!(rig.stored_dead("DEAD").await, 0);
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

/// A client that gives up on a reply after `patience`.
fn impatient(url: &str, patience: Duration) -> NatsBroker {
    NatsBroker::new(url).with_options(ConnectOptions::new().request_timeout(Some(patience)))
}

/// A stream that stores and never confirms.
fn silent() -> StreamConfig {
    StreamConfig {
        no_ack: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_confirm_that_never_comes_under_the_cap_is_tried_again() {
    let Some(rig) = Rig::open("MDSILENTCAP").await else {
        return;
    };
    let (log, _guard) = Log::capture();
    rig.stream(false).await;
    rig.dead_stream(silent()).await;
    rig.consumer(4, Duration::from_secs(2)).await;
    let running = RustStream::new(AppInfo::new("max-deliver", "0.1.0"))
        .with_broker(impatient(&rig.url, Duration::from_secs(1)), |b| {
            b.include(silent_below)
                .max_attempts(nonzero!(2u32))
                .dead_letter("MDSILENTCAP.dead")
        })
        .start()
        .await
        .expect("the service starts");
    rig.publish(1).await;

    // Deliveries 2 and 3 leave a warning; delivery 4 is the server's last and an error.
    until("the last delivery is reported", || async {
        !log.lines("ERROR", "MDSILENTCAP").is_empty()
    })
    .await;
    assert_eq!(rig.stored_dead("DEAD").await, 3);
    assert_eq!(log.lines("WARN", "it comes back").len(), 2);
    let logged = &log.lines("ERROR", "MDSILENTCAP")[0];
    assert!(logged.contains("sequence=1"), "{logged}");
    assert_eq!(rig.info().await.ack_floor.stream_sequence, 0);
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test]
async fn a_confirm_that_never_comes_at_the_server_limit_is_an_error() {
    let Some(rig) = Rig::open("MDSILENT").await else {
        return;
    };
    let (log, _guard) = Log::capture();
    rig.stream(false).await;
    rig.dead_stream(silent()).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    let running = RustStream::new(AppInfo::new("max-deliver", "0.1.0"))
        .with_broker(impatient(&rig.url, Duration::from_secs(1)), |b| {
            b.include(silent_at_limit).dead_letter("MDSILENT.dead")
        })
        .start()
        .await
        .expect("the service starts");
    rig.publish(1).await;

    until("the wait ends by itself", || async {
        !log.lines("ERROR", "MDSILENT").is_empty()
    })
    .await;
    let logged = &log.lines("ERROR", "MDSILENT")[0];
    for part in ["stream=\"MDSILENT\"", "sequence=1"] {
        assert!(logged.contains(part), "no {part} in {logged}");
    }
    assert_eq!(rig.info().await.ack_floor.stream_sequence, 0);
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

// 256 letters wait for a confirm that never comes; the rest get their turn when those give up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_letter_that_gave_up_frees_its_place() {
    let Some(rig) = Rig::open("MDMANY").await else {
        return;
    };
    rig.stream(false).await;
    rig.dead_stream(silent()).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    rig.publish(300).await;
    let running = RustStream::new(AppInfo::new("max-deliver", "0.1.0"))
        .with_broker(impatient(&rig.url, Duration::from_secs(3)), |b| {
            b.include(silent_many).dead_letter("MDMANY.dead")
        })
        .start()
        .await
        .expect("the service starts");

    until("the first 256 are published", || async {
        rig.stored_dead("DEAD").await >= 256
    })
    .await;
    assert_eq!(
        rig.stored_dead("DEAD").await,
        256,
        "no more than 256 at once"
    );
    until("the rest follow", || async {
        rig.stored_dead("DEAD").await == 300
    })
    .await;
    // The last 44 took their places when the first gave up, and still wait when the stop's half
    // for the letters is over.
    let stopped = running.shutdown().await.expect_err("letters were left");
    let text = format!("{stopped:?}");
    assert!(text.contains("44 dead letter"), "{text}");
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_that_leaves_letters_behind_says_how_many() {
    let Some(rig) = Rig::open("MDLEFT").await else {
        return;
    };
    rig.stream(false).await;
    rig.dead_stream(silent()).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    rig.publish(300).await;
    let running = RustStream::new(AppInfo::new("max-deliver", "0.1.0"))
        .with_broker(impatient(&rig.url, Duration::from_secs(4)), |b| {
            b.include(unfinished).dead_letter("MDLEFT.dead")
        })
        .start()
        .await
        .expect("the service starts");
    until("256 are in flight", || async {
        rig.stored_dead("DEAD").await >= 256
    })
    .await;

    // The stop gives the letters half of its time, which ends before the first 256 give up, so
    // none is done with: those and the 44 waiting for a place are all left.
    let stopped = running.shutdown().await.expect_err("letters were left");
    let text = format!("{stopped:?}");
    assert!(text.contains("300 dead letter"), "{text}");
    rig.close().await;
}

// Letters that never end must not use up the time the stop has for what every other subscription
// wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_that_leaves_letters_behind_still_confirms_the_rest() {
    let Some(rig) = Rig::open("MDSHARE").await else {
        return;
    };
    let Some(beside) = Rig::open("MDBESIDE").await else {
        return;
    };
    rig.stream(false).await;
    rig.dead_stream(silent()).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    rig.publish(300).await;
    beside.stream(false).await;
    beside.consumer(1, Duration::from_secs(30)).await;
    let (url, written) = recorded(&rig.url, Duration::from_millis(300)).await;
    let running = RustStream::new(AppInfo::new("max-deliver", "0.1.0"))
        .with_broker(impatient(&url, Duration::from_secs(4)), |b| {
            // Opened first, so that no letter waits while another subscription still opens.
            b.include(neighbour)
                .include(silent_beside)
                .dead_letter("MDSHARE.dead")
        })
        .start()
        .await
        .expect("the service starts");
    until("256 are in flight", || async {
        rig.stored_dead("DEAD").await >= 256
    })
    .await;
    // The server answers this request to whoever asks; the stop asks it to learn that the
    // server has what was written.
    let mut confirmations = rig.listen("$JS.API.INFO".to_owned()).await;
    beside.publish(1).await;
    until("the neighbour has acknowledged", || async {
        let written = written.lock().expect("record");
        String::from_utf8_lossy(&written).contains("PUB $JS.ACK.MDBESIDE.")
    })
    .await;

    let stopped = running.shutdown().await.expect_err("letters were left");

    assert_eq!(beside.info().await.ack_floor.stream_sequence, 1);
    tokio::time::timeout(QUIET, confirmations.next())
        .await
        .expect("the stop asked the server to confirm nothing");
    let text = format!("{stopped:?}");
    assert!(text.contains("300 dead letter"), "{text}");
    rig.close().await;
    beside.close().await;
}

#[cfg(not(feature = "testing"))]
#[tokio::test]
async fn a_spent_retry_after_is_reported_once() {
    let Some(rig) = Rig::open("MDQUIET").await else {
        return;
    };
    let (log, _guard) = Log::capture();
    rig.stream(false).await;
    // The runtime's own warnings reach `tracing` only where the app selects the logger.
    let running = RustStream::new(AppInfo::new("max-deliver", "0.1.0"))
        .logger(TracingLogger)
        .with_broker(NatsBroker::new(rig.url.clone()), |b| {
            b.include(delayed_to_the_end)
        })
        .start()
        .await
        .expect("the service starts");
    rig.publish(1).await;

    until("the delivery is spent", || async {
        !log.lines("WARN", "retry attempts exhausted").is_empty()
    })
    .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(log.lines("WARN", "retry attempts exhausted").len(), 1);
    let dropped = log.lines("WARN", "requeuing immediately");
    assert!(dropped.is_empty(), "{dropped:?}");
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test]
async fn a_dead_subject_no_stream_stores_is_published_plainly() {
    let Some(rig) = Rig::open("MDNOSTREAM").await else {
        return;
    };
    let (log, _guard) = Log::capture();
    rig.stream(false).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    let mut dead = rig.listen(rig.dead()).await;
    let running = start!(rig.url.clone(), |b| {
        b.include(no_stream).dead_letter("MDNOSTREAM.dead")
    });
    assert_eq!(log.lines("WARN", "no stream stores").len(), 1);
    rig.publish(1).await;

    one_dead_letter(&rig, 1, &mut dead).await;
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test]
async fn a_dead_letter_nothing_bounds_takes_the_first_retry() {
    let Some(rig) = Rig::open("MDFREE").await else {
        return;
    };
    let (log, _guard) = Log::capture();
    rig.stream(true).await;
    let mut dead = rig.listen(rig.dead()).await;
    let mut terminated = rig
        .listen("$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.MDFREE.svc".to_owned())
        .await;
    let running = start!(rig.url.clone(), |b| {
        b.include(free_at_once).dead_letter("MDFREE.dead")
    });
    assert_eq!(log.lines("WARN", "nothing bounds the deliveries").len(), 1);
    rig.publish(1).await;

    one_dead_letter(&rig, 1, &mut dead).await;
    quiet(&mut terminated).await;
    assert_eq!(log.lines("WARN", "exhausted"), Vec::<String>::new());
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test]
async fn a_dead_letter_nothing_bounds_leaves_a_delayed_retry_alone() {
    let Some(rig) = Rig::open("MDFREELATER").await else {
        return;
    };
    rig.stream(true).await;
    let mut dead = rig.listen(rig.dead()).await;
    let running = start!(rig.url.clone(), |b| {
        b.include(free_later).dead_letter("MDFREELATER.dead")
    });
    rig.publish(1).await;

    until("the delayed retry keeps coming back", || async {
        rig.info().await.delivered.consumer_sequence >= 3
    })
    .await;
    quiet(&mut dead).await;
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test]
async fn an_unconfirmed_letter_nothing_bounds_is_sent_again() {
    let Some(rig) = Rig::open("MDFREESILENT").await else {
        return;
    };
    let (log, _guard) = Log::capture();
    rig.stream(false).await;
    rig.dead_stream(silent()).await;
    rig.consumer(-1, Duration::from_secs(2)).await;
    let running = RustStream::new(AppInfo::new("max-deliver", "0.1.0"))
        .with_broker(impatient(&rig.url, Duration::from_secs(1)), |b| {
            b.include(free_silent).dead_letter("MDFREESILENT.dead")
        })
        .start()
        .await
        .expect("the service starts");
    rig.publish(1).await;

    until("the letter is sent again", || async {
        rig.stored_dead("DEAD").await >= 2
    })
    .await;
    assert_ne!(log.lines("WARN", "it comes back"), Vec::<String>::new());
    assert_eq!(log.lines("ERROR", "MDFREESILENT"), Vec::<String>::new());
    assert_eq!(rig.info().await.ack_floor.stream_sequence, 0);
    // The letters go on for as long as the message does, so the stop may find one under way.
    drop(running.shutdown().await);
    rig.close().await;
}

/// The headers an original carries when its publisher stated an id and the stream it expects, as
/// the client writes them.
fn stated(stream: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("Nats-Msg-Id", "m-1");
    headers.insert("Nats-Expected-Stream", stream);
    headers
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_letter_of_a_message_with_an_id_is_stored_in_its_own_stream() {
    let Some(rig) = Rig::open("MDSAME").await else {
        return;
    };
    rig.stream(true).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    let running = start!(rig.url.clone(), |b| {
        b.include(same_stream).dead_letter("MDSAME.dead")
    });
    publish_stated(&rig).await;

    until("the original is settled", || async {
        rig.info().await.ack_floor.stream_sequence >= 1
    })
    .await;
    assert_eq!(rig.stored_dead("").await, 1);
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_letter_of_a_message_with_an_id_is_stored_in_another_stream() {
    let Some(rig) = Rig::open("MDOTHER").await else {
        return;
    };
    rig.stream(false).await;
    rig.dead_stream(StreamConfig::default()).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    let running = start!(rig.url.clone(), |b| {
        b.include(other_stream).dead_letter("MDOTHER.dead")
    });
    publish_stated(&rig).await;

    until("the original is settled", || async {
        rig.info().await.ack_floor.stream_sequence >= 1
    })
    .await;
    assert_eq!(rig.stored_dead("DEAD").await, 1);
    running.shutdown().await.expect("the service stops");
    rig.close().await;
}

async fn publish_stated(rig: &Rig) {
    rig.js
        .publish_with_headers(
            rig.input(),
            stated(rig.name),
            serde_json::to_vec(&Order { id: 0 })
                .expect("encodes")
                .into(),
        )
        .await
        .expect("publish")
        .await
        .expect("stored");
}

// A delivery held past the stop has nothing to send its letter through, so the settlement says so
// and the original stays for the next service.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spent_delivery_settled_after_the_stop_is_an_error() {
    let Some(rig) = Rig::open("MDCLOSED").await else {
        return;
    };
    rig.stream(false).await;
    rig.consumer(1, Duration::from_secs(30)).await;
    let connected = NatsBroker::new(rig.url.clone())
        .connect()
        .await
        .expect("connect");
    let subject = SubscriptionSource::<ConnectedNatsBroker>::declare_retry(
        JetStreamSubject::new(rig.input(), rig.name).durable("svc"),
        &RetryDeclaration::new().with_dead_letter(rig.dead()),
    );
    let mut subscriber = connected.subscribe_with(subject).await.expect("subscribe");
    rig.publish(1).await;
    let delivery = tokio::time::timeout(PATIENCE, pin!(subscriber.stream()).next())
        .await
        .expect("a delivery")
        .expect("the stream is open")
        .expect("a delivery");
    connected.shutdown().await.expect("shutdown");

    let refused = delivery.nack(true).await;
    assert!(refused.is_err(), "nothing was sent and it said it was");
    assert_eq!(rig.info().await.ack_floor.stream_sequence, 0);
    rig.close().await;
}
