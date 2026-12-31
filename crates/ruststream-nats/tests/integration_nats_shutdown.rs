//! What a graceful stop owes the messages sent just before it, over a link the test controls.
//!
//! The client queues a publish, an acknowledgement and a drain for its connection task, so only
//! the server can say that a stopping service's last messages arrived, and a stop that returned
//! owes an error to whatever is sent afterwards. Skipped unless `NATS_TEST_URL` is set.

use std::hint;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use async_nats::{ConnectOptions, Event};
use futures::{FutureExt, StreamExt};
use ruststream::runtime::PublishExt;
use ruststream::{
    Broker, ConnectedBroker, RetryDeclaration, Settle, Subscriber, SubscriptionSource, nonzero,
};
use ruststream_nats::{
    ConnectedNatsBroker, JetStreamPublish, NatsBroker, NatsError, NatsMessage, NatsPublish,
    NatsRequest,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::fixtures::{JetStreamFixture, consumer_info, next_delivery};
use crate::live;
use crate::raw::{raw, request};

const WAIT: Duration = Duration::from_secs(10);
/// The client's request timeout in the tests of a stop that ends by its bound.
const BOUND: Duration = Duration::from_millis(500);
/// Far under the client's default request timeout of ten seconds.
const PROMPT: Duration = Duration::from_secs(5);
/// How many stops, and how many unsettled deliveries each holds, in the test of late
/// acknowledgements.
const STOPS: usize = 50;
const HELD: usize = 100;
/// The same of the test of dead letters that race the stop, where few stops hit the moment.
const RACED_STOPS: usize = 600;
const RACED: usize = 3;
/// The subject a stop asks the server to confirm on.
const CONFIRMATION: &[u8] = b"$JS.API.INFO";

/// What the tap does with the bytes the client writes.
#[derive(Clone, Copy, PartialEq)]
enum Upstream {
    Passes,
    Held,
    /// Dropped until the stop's confirmation shows up, which breaks the connection.
    LostUntilTheStopBreaksTheLink,
    /// As above, and the client is not let back.
    LostUntilTheStopBreaksTheLinkForGood,
    /// The connection is closed, and the client is let back once the mode changes.
    Down,
}

/// A relay to the server that can hold back or lose what the client writes.
struct Tap {
    upstream: watch::Sender<Upstream>,
    relay: JoinHandle<()>,
}

impl Tap {
    /// Connects a broker to the server at `url` through a new tap.
    async fn connect(url: &str, options: ConnectOptions) -> (ConnectedNatsBroker, Self) {
        let server = url.trim_start_matches("nats://").to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = format!("nats://{}", listener.local_addr().expect("an address"));
        let (upstream, mut mode) = watch::channel(Upstream::Passes);
        let relay = tokio::spawn(async move {
            let (client, _) = listener.accept().await.expect("accept");
            first_connection(client, &server, mode.clone()).await;
            if *mode.borrow() == Upstream::LostUntilTheStopBreaksTheLinkForGood {
                return;
            }
            let _ = mode.wait_for(|mode| *mode != Upstream::Down).await;
            // A client that comes back after its connection broke is relayed as it is.
            loop {
                let (mut client, _) = listener.accept().await.expect("accept again");
                let mut server = TcpStream::connect(&server).await.expect("reach the server");
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            }
        });
        let connected = NatsBroker::new(address)
            .with_options(options)
            .connect()
            .await
            .expect("connect through the tap");
        (connected, Self { upstream, relay })
    }

    fn set(&self, mode: Upstream) {
        self.upstream.send_replace(mode);
    }

    /// Closes the connection, as a server that was killed does.
    async fn cut(self) {
        self.relay.abort();
        let _ = self.relay.await;
    }
}

/// Relays one connection, doing with the client's bytes what `mode` says at the time.
async fn first_connection(client: TcpStream, server: &str, mut mode: watch::Receiver<Upstream>) {
    let mut down = mode.clone();
    let server = TcpStream::connect(server).await.expect("reach the server");
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let upstream = async move {
        let mut buffer = [0; 4096];
        let mut lost = Vec::new();
        loop {
            let read = from_client.read(&mut buffer).await.unwrap_or(0);
            if read == 0 || mode.wait_for(|mode| *mode != Upstream::Held).await.is_err() {
                break;
            }
            if matches!(
                *mode.borrow(),
                Upstream::LostUntilTheStopBreaksTheLink
                    | Upstream::LostUntilTheStopBreaksTheLinkForGood
            ) {
                lost.extend_from_slice(&buffer[..read]);
                if lost
                    .windows(CONFIRMATION.len())
                    .any(|at| at == CONFIRMATION)
                {
                    break;
                }
            } else if to_server.write_all(&buffer[..read]).await.is_err() {
                break;
            }
        }
    };
    tokio::select! {
        () = upstream => {}
        _ = down.wait_for(|mode| *mode == Upstream::Down) => {}
        _ = tokio::io::copy(&mut from_server, &mut to_client) => {}
    }
}

/// Options that report when the client notices that it lost the server.
fn watching_disconnects(options: ConnectOptions) -> (ConnectOptions, Arc<Notify>) {
    let lost = Arc::new(Notify::new());
    let notify = Arc::clone(&lost);
    let options = options.event_callback(move |event| {
        let notify = Arc::clone(&notify);
        async move {
            if matches!(event, Event::Disconnected) {
                notify.notify_one();
            }
        }
    });
    (options, lost)
}

async fn publish_last(connected: &ConnectedNatsBroker, subject: &str) {
    connected
        .publisher(NatsPublish)
        .message(&raw(b"last"))
        .to(subject)
        .publish()
        .await
        .expect("queued");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_waits_for_the_server_to_have_what_was_sent() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let observer = async_nats::connect(url.as_str()).await.expect("connect");
    let subject = observer.new_inbox();
    let mut heard = observer
        .subscribe(subject.clone())
        .await
        .expect("subscribe");
    observer.flush().await.expect("flush");
    let (connected, tap) = Tap::connect(&url, ConnectOptions::new()).await;

    tap.set(Upstream::Held);
    publish_last(&connected, &subject).await;
    let mut stop = std::pin::pin!(connected.shutdown());
    assert!(
        timeout(BOUND, &mut stop).await.is_err(),
        "the stop returned while the message was still on the way to the server"
    );
    tap.set(Upstream::Passes);

    let closed = timeout(WAIT, stop)
        .await
        .expect("the stop ends once the server answers")
        .expect("a clean stop");
    assert_eq!(
        (closed.messages_sent(), closed.messages_received()),
        (1, 0),
        "the stop's own request and its answer are not the service's messages"
    );
    let message = timeout(WAIT, heard.next()).await.expect("delivered");
    assert_eq!(message.expect("open").payload, "last");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_after_the_server_is_gone_ends_with_an_error() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let options = ConnectOptions::new().request_timeout(Some(BOUND));
    let (connected, tap) = Tap::connect(&url, options).await;

    tap.cut().await;
    publish_last(&connected, "shutdown.gone").await;
    let outcome = timeout(WAIT, connected.shutdown())
        .await
        .expect("a server that is gone does not hold the stop");

    assert!(
        matches!(outcome, Err(NatsError::Shutdown(_))),
        "what was sent last never left the process: {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_whose_link_breaks_and_comes_back_ends_with_an_error() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let (connected, tap) = Tap::connect(&url, ConnectOptions::new()).await;

    tap.set(Upstream::LostUntilTheStopBreaksTheLink);
    publish_last(&connected, "shutdown.broken").await;
    let outcome = timeout(WAIT, connected.shutdown())
        .await
        .expect("the stop ends");

    assert!(
        matches!(outcome, Err(NatsError::Shutdown(_))),
        "what was sent last was lost with the broken connection: {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_whose_link_breaks_and_stays_down_ends_with_an_error() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let options = ConnectOptions::new().request_timeout(Some(BOUND));
    let (connected, tap) = Tap::connect(&url, options).await;

    tap.set(Upstream::LostUntilTheStopBreaksTheLinkForGood);
    publish_last(&connected, "shutdown.down").await;
    let outcome = timeout(WAIT, connected.shutdown())
        .await
        .expect("the stop ends");

    assert!(
        matches!(outcome, Err(NatsError::Shutdown(_))),
        "nothing confirmed what was sent last, and the link is down: {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_on_a_link_already_down_fails_after_the_request_timeout() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let options = ConnectOptions::new().request_timeout(Some(BOUND));
    let (options, lost) = watching_disconnects(options);
    let (connected, tap) = Tap::connect(&url, options).await;

    tap.set(Upstream::Down);
    timeout(WAIT, lost.notified())
        .await
        .expect("the client notices");
    let began = Instant::now();
    let outcome = timeout(WAIT, connected.shutdown())
        .await
        .expect("the stop ends");
    let took = began.elapsed();

    assert!(
        matches!(outcome, Err(NatsError::Shutdown(_))),
        "a client with no server cannot say what it sent arrived: {outcome:?}"
    );
    assert!(
        (BOUND..BOUND * 3).contains(&took),
        "the request timeout bounds the stop: {took:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_on_a_link_already_down_reports_the_reconnect_that_ends_it() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let (options, lost) = watching_disconnects(ConnectOptions::new());
    let (connected, tap) = Tap::connect(&url, options).await;

    tap.set(Upstream::Down);
    timeout(WAIT, lost.notified())
        .await
        .expect("the client notices");
    let mut stop = std::pin::pin!(connected.shutdown());
    assert!(stop.as_mut().now_or_never().is_none(), "the stop waits");
    tap.set(Upstream::Passes);
    let outcome = timeout(PROMPT, stop)
        .await
        .expect("the reconnect ends the stop");

    assert!(
        matches!(outcome, Err(NatsError::Shutdown(_))),
        "the connection the stop began on is gone: {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_over_a_silent_link_ends_within_its_bound() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let options = ConnectOptions::new().request_timeout(Some(BOUND));
    let (connected, tap) = Tap::connect(&url, options).await;

    tap.set(Upstream::Held);
    publish_last(&connected, "shutdown.silent").await;
    let client = connected.client();
    let began = Instant::now();
    let mut stop = std::pin::pin!(connected.shutdown());
    assert!(stop.as_mut().now_or_never().is_none(), "the stop waits");

    // The bytes are written and nothing answers: the stop reports it in the log and ends.
    timeout(WAIT, stop)
        .await
        .expect("the bound ends the stop")
        .expect("written to the connection");
    let late = client.publish("shutdown.silent", "late".into()).await;
    assert!(
        late.is_err(),
        "a publish after the stop was taken for sending"
    );
    // A request timeout shorter than the wait for the answer bounds the whole stop.
    let took = began.elapsed();
    assert!(
        took < BOUND * 3,
        "the stop outlived the request timeout: {took:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_under_a_publish_allow_list_does_not_wait_out_the_request_timeout() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let observer = async_nats::connect(url.as_str()).await.expect("connect");
    // Under the one prefix the stand lets its `limited` user publish to, and not the subject the
    // stop asks the server for its confirmation on.
    let subject = format!("shutdown.{}", observer.new_inbox());
    let mut heard = observer
        .subscribe(subject.clone())
        .await
        .expect("subscribe");
    observer.flush().await.expect("flush");
    let options = ConnectOptions::with_user_and_password("limited".into(), "limited".into());
    let connected = NatsBroker::new(url)
        .with_options(options)
        .connect()
        .await
        .expect("connect as the limited user");

    publish_last(&connected, &subject).await;
    let began = Instant::now();
    timeout(WAIT + WAIT, connected.shutdown())
        .await
        .expect("the stop ends")
        .expect("a clean stop");
    let took = began.elapsed();
    assert!(
        took < PROMPT,
        "an unanswered confirmation held the stop: {took:?}"
    );

    let message = timeout(WAIT, heard.next()).await.expect("delivered");
    assert_eq!(message.expect("open").payload, "last");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_during_the_first_connect_delivers_and_succeeds() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let observer = async_nats::connect(url.as_str()).await.expect("connect");
    let subject = observer.new_inbox();
    let mut heard = observer
        .subscribe(subject.clone())
        .await
        .expect("subscribe");
    observer.flush().await.expect("flush");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = format!("nats://{}", listener.local_addr().expect("an address"));
    let connected = NatsBroker::new(address)
        .with_options(ConnectOptions::new().retry_on_initial_connect())
        .connect()
        .await
        .expect("the client connects in the background");

    publish_last(&connected, &subject).await;
    let mut stop = std::pin::pin!(connected.shutdown());
    assert!(stop.as_mut().now_or_never().is_none(), "the stop waits");
    // The server is reached only now, for the first time.
    let server = url.trim_start_matches("nats://").to_owned();
    let relay = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.expect("accept");
        let mut server = TcpStream::connect(server).await.expect("reach the server");
        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
    });

    let closed = timeout(WAIT, stop)
        .await
        .expect("the stop ends")
        .expect("there was no earlier connection to lose a message with");
    assert_eq!(closed.connects(), 1);
    let message = timeout(WAIT, heard.next()).await.expect("delivered");
    assert_eq!(message.expect("open").payload, "last");
    relay.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_with_an_endless_request_timeout_succeeds() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let options = ConnectOptions::new().request_timeout(Some(Duration::MAX));
    let connected = NatsBroker::new(url)
        .with_options(options)
        .connect()
        .await
        .expect("connect");

    timeout(WAIT, connected.shutdown())
        .await
        .expect("the stop ends")
        .expect("a clean stop");
}

/// Subscribes a durable consumer of its own on `leaf` and takes `count` deliveries, unsettled.
async fn held(
    connected: &ConnectedNatsBroker,
    fixture: &JetStreamFixture,
    leaf: &str,
    count: usize,
) -> Vec<NatsMessage> {
    for _ in 0..count {
        fixture.publish(leaf, b"held").await;
    }
    let mut subscriber = connected
        .subscribe_with(fixture.consumer(leaf).durable(leaf))
        .await
        .expect("consumer create failed");
    let mut stream = std::pin::pin!(subscriber.stream());
    let mut deliveries = Vec::with_capacity(count);
    for _ in 0..count {
        deliveries.push(next_delivery(&mut stream, WAIT).await);
    }
    deliveries
}

async fn connect(url: &str) -> ConnectedNatsBroker {
    NatsBroker::new(url).connect().await.expect("connect")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delivery_kept_past_the_stop_cannot_be_acknowledged() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let Some(fixture) = JetStreamFixture::open("shutdown", "late_ack").await else {
        return;
    };

    let mut accepted_per_stop = Vec::with_capacity(STOPS);
    for stop in 0..STOPS {
        let connected = connect(&url).await;
        let deliveries = held(&connected, &fixture, &format!("stop-{stop}"), HELD).await;
        let publisher = connected.publisher(NatsPublish);
        let stored = connected.publisher(JetStreamPublish::default());

        connected.shutdown().await.expect("a clean stop");
        let mut accepted = 0;
        for delivery in deliveries {
            accepted += usize::from(delivery.ack().await.is_ok());
        }
        accepted_per_stop.push(accepted);

        for late in [
            publisher
                .message(&raw(b"late"))
                .to(fixture.subject("late"))
                .publish()
                .await,
            stored
                .message(&raw(b"late"))
                .to(fixture.subject("late"))
                .publish()
                .await,
        ] {
            assert!(late.is_err(), "a publisher of a stopped broker accepted");
        }
    }

    // An accepted acknowledgement the server never applies leaves its delivery pending.
    let accepted: usize = accepted_per_stop.iter().sum();
    let patience = Instant::now() + Duration::from_secs(1);
    let lost = loop {
        let mut lost = 0;
        for (stop, accepted) in accepted_per_stop.iter().enumerate() {
            let durable = format!("stop-{stop}");
            let info = consumer_info(&fixture.connected, &fixture.stream, &durable).await;
            lost += accepted.saturating_sub(HELD - info.num_ack_pending);
        }
        if lost == 0 || Instant::now() > patience {
            break lost;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    fixture.teardown().await;
    assert_eq!(
        accepted, 0,
        "over {STOPS} stops, {accepted} late acknowledgements were accepted and {lost} of them \
         never reached the server"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_handle_of_a_stopped_broker_answers_an_error() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let Some(fixture) = JetStreamFixture::open("shutdown", "handles").await else {
        return;
    };
    let connected = connect(&url).await;
    let mut deliveries = held(&connected, &fixture, "kept", 4).await.into_iter();
    let publisher = connected.publisher(NatsPublish);
    let stored = connected.publisher(JetStreamPublish::default());
    let requester = connected.publisher(NatsRequest);
    let client = connected.client();
    let context = connected.jetstream();
    let subject = fixture.subject("late");

    connected.shutdown().await.expect("a clean stop");

    let mut next = || deliveries.next().expect("held");
    let answers = [
        ("ack", next().ack().await.is_err()),
        ("nack(true)", next().nack(true).await.is_err()),
        ("nack(false)", next().nack(false).await.is_err()),
        ("nack_after", next().nack_after(BOUND).await.is_err()),
        (
            "NatsPublish",
            publisher
                .message(&raw(b"late"))
                .to(subject.clone())
                .publish()
                .await
                .is_err(),
        ),
        (
            "JetStreamPublish",
            stored
                .message(&raw(b"late"))
                .to(subject.clone())
                .publish()
                .await
                .is_err(),
        ),
        (
            "NatsRequest",
            requester
                .message(&request(b"late"))
                .to(subject.clone())
                .request()
                .await
                .is_err(),
        ),
        (
            "client()",
            client
                .publish(subject.clone(), "late".into())
                .await
                .is_err(),
        ),
        (
            "jetstream()",
            context
                .publish(subject.clone(), "late".into())
                .await
                .is_err(),
        ),
    ];
    fixture.teardown().await;

    let accepted: Vec<&str> = answers
        .iter()
        .filter(|(_, refused)| !refused)
        .map(|(handle, _)| *handle)
        .collect();
    assert!(accepted.is_empty(), "accepted after the stop: {accepted:?}");
}

/// Settles `delivery` with a retry, `after` this many microseconds from `start`. The answer to a
/// spent delivery does not wait for the server.
fn retried(delivery: NatsMessage, start: Arc<Barrier>, after: u64) -> thread::JoinHandle<bool> {
    thread::spawn(move || {
        start.wait();
        let due = Instant::now() + Duration::from_micros(after);
        while Instant::now() < due {
            hint::spin_loop();
        }
        let answer = delivery.nack(true).now_or_never();
        answer.expect("answered at once").is_ok()
    })
}

// A settlement that races the stop is refused, or the stop waits for its letter. A clean stop
// therefore leaves no accepted one undone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_letter_accepted_during_the_stop_is_waited_for() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let Some(fixture) = JetStreamFixture::open("shutdown", "raced_letter").await else {
        return;
    };
    let declared = RetryDeclaration::new()
        .with_max_attempts(nonzero!(1u32))
        .with_dead_letter(fixture.subject("dead"));

    let mut undone = Vec::new();
    for stop in 0..RACED_STOPS {
        let leaf = format!("stop-{stop}");
        for _ in 0..RACED {
            fixture.publish(&leaf, b"held").await;
        }
        let connected = connect(&url).await;
        let source = SubscriptionSource::<ConnectedNatsBroker>::declare_retry(
            fixture.consumer(&leaf).durable(&leaf),
            &declared,
        );
        let mut subscriber = connected.subscribe_with(source).await.expect("subscribe");
        let start = Arc::new(Barrier::new(RACED + 1));
        let mut settling = Vec::with_capacity(RACED);
        {
            let mut stream = std::pin::pin!(subscriber.stream());
            for place in 0..RACED {
                let delivery = next_delivery(&mut stream, WAIT).await;
                // Spread over the first microseconds of the stop.
                let after = (stop + place * 7) % 40;
                settling.push(retried(delivery, Arc::clone(&start), after as u64));
            }
        }
        start.wait();
        connected.shutdown().await.expect("a clean stop");

        let accepted = settling
            .into_iter()
            .map(|settled| settled.join().expect("settled"))
            .filter(|accepted| *accepted)
            .count();
        let info = consumer_info(&fixture.connected, &fixture.stream, &leaf).await;
        let settled = RACED - info.num_ack_pending;
        if settled != accepted {
            undone.push((stop, accepted, settled));
        }
    }
    fixture.teardown().await;
    assert!(
        undone.is_empty(),
        "(stop, accepted, settled on the server): {undone:?}"
    );
}
