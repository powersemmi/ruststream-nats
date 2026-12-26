//! What a graceful stop owes the messages sent just before it, over a link the test controls.
//!
//! The client queues a publish, an acknowledgement and a drain for its connection task, so only
//! the server can say that a stopping service's last messages arrived. Skipped unless
//! `NATS_TEST_URL` is set.

use std::sync::atomic::Ordering;
use std::time::Duration;

use async_nats::ConnectOptions;
use async_nats::connection::State;
use futures::{FutureExt, StreamExt};
use ruststream::runtime::PublishExt;
use ruststream::{Broker, ConnectedBroker, IncomingMessage, Subscribe, Subscriber};
use ruststream_nats::{ConnectedNatsBroker, NatsBroker, NatsError, NatsPublish};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::live;
use crate::raw::raw;

const WAIT: Duration = Duration::from_secs(10);
/// The client's request timeout in the tests of a stop that ends by its bound.
const BOUND: Duration = Duration::from_millis(500);
/// Far under the client's default request timeout of ten seconds.
const PROMPT: Duration = Duration::from_secs(5);

/// A relay to the server that can hold back what the client writes.
struct Tap {
    address: String,
    server: String,
    held: watch::Sender<bool>,
    relay: JoinHandle<()>,
}

impl Tap {
    /// Connects a broker to the server at `url` through a new tap.
    async fn connect(url: &str, options: ConnectOptions) -> (ConnectedNatsBroker, Self) {
        let server = url.trim_start_matches("nats://").to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("an address").to_string();
        let tap = Self::relay(listener, address, server);
        let connected = NatsBroker::new(format!("nats://{}", tap.address))
            .with_options(options)
            .connect()
            .await
            .expect("connect through the tap");
        (connected, tap)
    }

    /// Relays one connection: a client that comes back after the tap is cut finds nobody.
    fn relay(listener: TcpListener, address: String, server: String) -> Self {
        let (held, mut holding) = watch::channel(false);
        let upstream_address = server.clone();
        let relay = tokio::spawn(async move {
            let (client, _) = listener.accept().await.expect("accept");
            drop(listener);
            let server = TcpStream::connect(upstream_address)
                .await
                .expect("reach the server");
            let (mut from_client, mut to_client) = client.into_split();
            let (mut from_server, mut to_server) = server.into_split();
            let upstream = async move {
                let mut buffer = [0; 4096];
                loop {
                    let read = from_client.read(&mut buffer).await.unwrap_or(0);
                    if read == 0 || holding.wait_for(|held| !held).await.is_err() {
                        break;
                    }
                    if to_server.write_all(&buffer[..read]).await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                () = upstream => {}
                _ = tokio::io::copy(&mut from_server, &mut to_client) => {}
            }
        });
        Self {
            address,
            server,
            held,
            relay,
        }
    }

    fn hold(&self) {
        self.held.send_replace(true);
    }

    fn release(&self) {
        self.held.send_replace(false);
    }

    /// Closes the connection, as a server that was killed does.
    async fn cut(self) {
        self.relay.abort();
        let _ = self.relay.await;
    }

    /// Closes the connection and takes the next one, as a server that restarts does.
    async fn restart(self) -> Self {
        let (address, server) = (self.address.clone(), self.server.clone());
        self.cut().await;
        let listener = TcpListener::bind(&address).await.expect("bind again");
        Self::relay(listener, address, server)
    }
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

    tap.hold();
    publish_last(&connected, &subject).await;
    let mut stop = std::pin::pin!(connected.shutdown());
    assert!(
        timeout(BOUND, &mut stop).await.is_err(),
        "the stop returned while the message was still on the way to the server"
    );
    tap.release();

    timeout(WAIT, stop)
        .await
        .expect("the stop ends once the server answers")
        .expect("a clean stop");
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
async fn a_stop_that_loses_the_connection_before_the_answer_ends_with_an_error() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let (connected, tap) = Tap::connect(&url, ConnectOptions::new()).await;

    // Written to the socket, and lost with the connection before the server reads it.
    tap.hold();
    publish_last(&connected, "shutdown.lost").await;
    let mut stop = std::pin::pin!(connected.shutdown());
    assert!(
        timeout(Duration::from_millis(200), &mut stop)
            .await
            .is_err(),
        "the stop waits for the answer"
    );
    tap.cut().await;

    let outcome = timeout(WAIT, stop).await.expect("the stop ends");
    assert!(
        matches!(outcome, Err(NatsError::Shutdown(_))),
        "the last message never reached the server: {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_that_reconnects_while_it_writes_ends_with_an_error() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let (connected, tap) = Tap::connect(&url, ConnectOptions::new()).await;
    let client = connected.client();

    // The message goes down with the first connection, and everything the stop asks is answered
    // over the second.
    tap.hold();
    publish_last(&connected, "shutdown.restarted").await;
    let mut stop = std::pin::pin!(connected.shutdown());
    assert!(stop.as_mut().now_or_never().is_none(), "the stop waits");
    let _tap = tap.restart().await;
    timeout(WAIT, async {
        while client.statistics().connects.load(Ordering::Relaxed) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the client comes back");

    let outcome = timeout(WAIT, stop).await.expect("the stop ends");
    assert!(
        matches!(outcome, Err(NatsError::Shutdown(_))),
        "the last message never reached the server: {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_during_a_disconnect_delivers_what_waited_for_the_server() {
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
    let client = connected.client();

    let (address, server) = (tap.address.clone(), tap.server.clone());
    tap.cut().await;
    timeout(WAIT, async {
        while client.connection_state() == State::Connected {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the client notices");
    publish_last(&connected, &subject).await;
    let mut stop = std::pin::pin!(connected.shutdown());
    assert!(stop.as_mut().now_or_never().is_none(), "the stop waits");
    let listener = TcpListener::bind(&address).await.expect("bind again");
    let _tap = Tap::relay(listener, address, server);

    timeout(WAIT, stop)
        .await
        .expect("the stop ends")
        .expect("nothing was lost");
    let message = timeout(WAIT, heard.next()).await.expect("delivered");
    assert_eq!(message.expect("open").payload, "last");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_over_a_silent_link_ends_within_its_bound() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let options = ConnectOptions::new().request_timeout(Some(BOUND));
    let (connected, tap) = Tap::connect(&url, options).await;

    tap.hold();
    publish_last(&connected, "shutdown.silent").await;
    let mut stop = std::pin::pin!(connected.shutdown());
    assert!(stop.as_mut().now_or_never().is_none(), "the stop waits");

    // The bytes are written and nothing answers: the stop reports it in the log and ends.
    timeout(WAIT, stop)
        .await
        .expect("the bound ends the stop")
        .expect("written to the connection");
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
    let began = std::time::Instant::now();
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
async fn a_subscription_is_at_the_server_once_it_is_opened() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let observer = async_nats::connect(url.as_str()).await.expect("connect");
    let subject = observer.new_inbox();
    let (connected, tap) = Tap::connect(&url, ConnectOptions::new()).await;

    tap.hold();
    let mut opening = std::pin::pin!(connected.subscribe(&subject));
    assert!(
        timeout(BOUND, &mut opening).await.is_err(),
        "the subscription was reported open while the server had not heard of it"
    );
    tap.release();
    let mut subscriber = timeout(WAIT, opening)
        .await
        .expect("opened once the server answers")
        .expect("subscribed");

    observer
        .publish(subject.clone(), "first".into())
        .await
        .expect("publish");
    observer.flush().await.expect("flush");
    let mut stream = std::pin::pin!(subscriber.stream());
    let message = timeout(WAIT, stream.next()).await.expect("delivered");
    assert_eq!(
        message.expect("open").expect("a message").payload(),
        b"first"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscriptions_under_a_publish_allow_list_wait_for_one_confirmation_between_them() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let options = ConnectOptions::with_user_and_password("limited".into(), "limited".into());
    let connected = NatsBroker::new(url)
        .with_options(options)
        .connect()
        .await
        .expect("connect as the limited user");

    let began = std::time::Instant::now();
    let mut subscribers = Vec::new();
    for index in 0..5 {
        let subject = format!("shutdown.opened.{index}");
        let opened = timeout(WAIT, connected.subscribe(&subject)).await;
        subscribers.push(opened.expect("opened in time").expect("subscribed"));
    }
    let took = began.elapsed();

    drop(subscribers);

    // Each unanswered confirmation costs a second.
    assert!(
        took < Duration::from_secs(3),
        "every subscription waited for an answer of its own: {took:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_counters_leave_the_confirmations_out() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let connected = NatsBroker::new(url).connect().await.expect("connect");
    let subject = connected.client().new_inbox();
    let mut subscriber = connected.subscribe(&subject).await.expect("subscribe");
    publish_last(&connected, &subject).await;
    {
        let mut stream = std::pin::pin!(subscriber.stream());
        let message = timeout(WAIT, stream.next()).await.expect("delivered");
        assert_eq!(
            message.expect("open").expect("a message").payload(),
            b"last"
        );
    }

    let closed = connected.shutdown().await.expect("a clean stop");
    assert_eq!((closed.messages_sent(), closed.messages_received()), (1, 1));
}
