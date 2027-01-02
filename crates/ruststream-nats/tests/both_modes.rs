//! One test body, run in process and against a running NATS server.
//!
//! `TestApp::start` runs the production app in process, `TestApp::start_live` connects the same
//! app to the server at `NATS_TEST_URL`; nothing else differs. The live leg is skipped when the
//! variable is unset, and fails instead under `RUSTSTREAM_REQUIRE_LIVE`, which `just test-brokers`
//! sets.

#![cfg(feature = "testing")]

use std::error::Error;
use std::io;
use std::time::Duration;

use async_nats::jetstream::stream::Config as StreamConfig;
use ruststream::testing::{InProcess, TestApp};
use ruststream::{Broker, ConnectedBroker, HeaderMap};
use ruststream_nats::context::keys::Delivered;
use ruststream_nats::prelude::*;
use ruststream_nats::{ConnectedNatsBroker, JetStreamOptions, NatsRequester};
use serde::{Deserialize, Serialize};

use crate::live;
use crate::raw::{store, store_with};

/// The stream the consumer reads. The live leg creates it before the app starts and deletes it
/// afterwards; in process a subscription finds the stream it names.
const STREAM: &str = "RS_BOTH_MODES";

/// The subject the stream stores and the consumer reads.
const SUBJECT: &str = "both-modes.orders";

/// How long the consumer holds a message the handler is not ready for.
const DELAY: Duration = Duration::from_secs(2);

#[derive(Debug, PartialEq, Outgoing, Serialize, Deserialize)]
struct Order {
    id: u64,
}

/// Not ready on the first delivery: the consumer holds the message and delivers it again.
#[subscriber(JetStreamSubject::new(SUBJECT, STREAM).durable("both-modes"))]
async fn settle_on_redelivery(order: &Order, Ctx(delivered): Ctx<Delivered>) -> HandlerOutcome {
    let _ = order.id;
    if delivered == Some(1) {
        HandlerOutcome::retry_after(DELAY)
    } else {
        HandlerOutcome::ack()
    }
}

/// The service's app, built as `main` builds it, on the address its configuration names.
fn app(url: &str) -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(NatsBroker::new(url), |b| b.include(settle_on_redelivery))
}

/// The test body both modes run: the consumer holds the message for the delay, and the handler
/// settles it on the redelivery.
// The body is awaited on the test's own task; the harness's app carries no Send.
#[allow(clippy::future_not_send)]
async fn a_held_message_comes_back_after_the_delay(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    tb.broker::<NatsBroker>()
        .message(&Order { id: 1 })
        .to(SUBJECT)
        .publish()
        .await?;
    tb.broker::<NatsBroker>()
        .subscriber(SUBJECT)
        .assert_called_once()
        .with(&Order { id: 1 })
        .settled(HandlerOutcome::retry_after(DELAY));

    tb.advance(DELAY).await?;
    tb.broker::<NatsBroker>()
        .subscriber(SUBJECT)
        .assert_called(2)
        .settled(HandlerOutcome::ack());

    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(app("nats://localhost:4222")).await?;
    a_held_message_comes_back_after_the_delay(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return Ok(());
    };
    // The stream is the server's state, which the app expects to find; a leftover from an
    // interrupted run is replaced.
    let admin = NatsBroker::new(url.as_str()).connect().await?;
    let jetstream = admin.jetstream();
    let _ = jetstream.delete_stream(STREAM).await;
    jetstream
        .create_stream(StreamConfig {
            name: STREAM.to_owned(),
            subjects: vec![SUBJECT.to_owned()],
            ..StreamConfig::default()
        })
        .await?;

    let outcome = async {
        let tb = TestApp::start_live(app(&url)).await?;
        a_held_message_comes_back_after_the_delay(tb).await
    }
    .await;

    jetstream.delete_stream(STREAM).await?;
    admin.shutdown().await?;
    outcome
}

/// The subject the startup hook's request goes to.
const QUOTES: &str = "both-modes.quote";

#[derive(Debug, Outgoing, Serialize, Deserialize)]
#[outgoing(name = "both-modes.quote", response = Quote)]
struct QuoteRequest {
    id: u64,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Quote {
    cents: u64,
}

#[derive(OutSlot)]
#[publishes(Quote)]
struct Quotes;

#[subscriber("both-modes.quote")]
async fn quote(
    request: &QuoteRequest,
    ctx: &mut Context<'_>,
    Out(quotes): Out<impl Publisher, Quotes>,
) -> HandlerOutcome {
    let Some(inbox) = ctx.headers().reply_to().map(str::to_owned) else {
        return HandlerOutcome::drop();
    };
    let quote = Quote {
        cents: request.id * 100,
    };
    match quotes.message(&quote).to(inbox).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

/// Fails the start when the response is not the one the responder sends.
async fn ask_at_startup(pricing: NatsRequester) -> io::Result<()> {
    let quote = pricing
        .message(&QuoteRequest { id: 7 })
        .request()
        .response()
        .await
        .map_err(io::Error::other)?;
    if quote == (Quote { cents: 700 }) {
        Ok(())
    } else {
        Err(io::Error::other(format!("unexpected response: {quote:?}")))
    }
}

fn asking_app(url: &str) -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(url), |b| {
        b.after_startup(Request, ask_at_startup)
            .include(quote)
            .out(Quotes, Publish)
    })
}

// The body is awaited on the test's own task; the harness's app carries no Send.
#[allow(clippy::future_not_send)]
async fn a_startup_hook_got_its_response(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    tb.settle().await?;
    tb.broker::<NatsBroker>()
        .subscriber(QUOTES)
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_startup_hook_sends_a_request_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(asking_app("nats://localhost:4222")).await?;
    a_startup_hook_got_its_response(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_startup_hook_sends_a_request_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return Ok(());
    };
    let tb = TestApp::start_live(asking_app(&url)).await?;
    a_startup_hook_got_its_response(tb).await
}

/// The stream of the directive scenario, and the subjects it stores.
const DIRECTIVES: &str = "RS_BOTH_DIRECTIVES";
const DIRECTIVES_SUBJECTS: &str = "both-directives.>";
const INTAKE: &str = "both-intake";
const WORK: &str = "both-directives.work";
const DEAD: &str = "both-directives.dead";
const COPIED: &str = "both-directives.copied";

#[derive(OutSlot)]
#[publishes(Order)]
struct Store;

/// Publishes into the stream with ids stated by the typed step, which a dead letter and a retry
/// copy then carry on as headers.
#[subscriber(CoreSubject::new(INTAKE))]
async fn intake(
    order: &Order,
    Out(store): Out<impl Publisher<Options = JetStreamOptions>, Store>,
) -> HandlerOutcome {
    for (subject, id) in [(WORK, "work-1"), (COPIED, "copied-1")] {
        let sent = store
            .message(order)
            .to(subject)
            .message_id(id)
            .publish()
            .await;
        if sent.is_err() {
            return HandlerOutcome::drop();
        }
    }
    HandlerOutcome::ack()
}

#[subscriber(JetStreamSubject::new(WORK, DIRECTIVES).durable("both-work"))]
async fn never_ready_work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(JetStreamSubject::new(DEAD, DIRECTIVES).durable("both-dead"))]
async fn read_dead(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

/// A Core subscription, so every attempt is a copy this process publishes back to the subject.
#[subscriber(CoreSubject::new(COPIED))]
async fn never_ready_core(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(DELAY)
}

/// Reads what the stream stored on the subject of the Core subscription.
#[subscriber(JetStreamSubject::new(COPIED, DIRECTIVES).durable("both-copied"))]
async fn read_copied(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn directing_app(url: &str) -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(url), |b| {
        b.include(intake)
            .out(Store, JetStreamPublish::default())
            .include(never_ready_work)
            .max_attempts(nonzero!(1u32))
            .dead_letter(DEAD)
            .include(read_dead)
            .include(never_ready_core)
            .max_attempts(nonzero!(2u32))
            .include(read_copied)
    })
}

// The body is awaited on the test's own task; the harness's app carries no Send.
#[allow(clippy::future_not_send)]
async fn a_copy_of_a_message_with_an_id_is_stored(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    tb.broker::<NatsBroker>()
        .message(&Order { id: 1 })
        .to(INTAKE)
        .publish()
        .await?;
    tb.advance(DELAY).await?;

    let broker = tb.broker::<NatsBroker>();
    broker
        .subscriber(INTAKE)
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    broker.subscriber(DEAD).assert_called_once();
    // The Core subscription and the stream's consumer each get the message and its copy.
    broker.subscriber(COPIED).assert_called(4);

    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_copy_of_a_message_with_an_id_is_stored_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(directing_app("nats://localhost:4222")).await?;
    a_copy_of_a_message_with_an_id_is_stored(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_a_message_with_an_id_is_stored_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return Ok(());
    };
    let admin = NatsBroker::new(url.as_str()).connect().await?;
    let jetstream = admin.jetstream();
    let _ = jetstream.delete_stream(DIRECTIVES).await;
    jetstream
        .create_stream(StreamConfig {
            name: DIRECTIVES.to_owned(),
            subjects: vec![DIRECTIVES_SUBJECTS.to_owned()],
            ..StreamConfig::default()
        })
        .await?;

    let outcome = async {
        let tb = TestApp::start_live(directing_app(&url)).await?;
        a_copy_of_a_message_with_an_id_is_stored(tb).await
    }
    .await;

    jetstream.delete_stream(DIRECTIVES).await?;
    admin.shutdown().await?;
    outcome
}

/// The stream of the publish scenario, and its one subject.
const STATED: &str = "RS_BOTH_STATED";
const STATED_SUBJECT: &str = "both-stated.orders";

/// The test body both modes run: what a `JetStream` publisher of `broker` is answered when a
/// directive is written as a header, and when the typed settings state it.
async fn the_typed_settings_direct_the_server(
    broker: &ConnectedNatsBroker,
) -> Result<(), Box<dyn Error>> {
    // The stream the subjects belong to, as far as the in-process server is concerned.
    let _reader = broker
        .subscribe_with(JetStreamSubject::new(STATED_SUBJECT, STATED))
        .await?;
    let publisher = broker.publisher(JetStreamPublish::default());

    // Headers that only look like directives: nothing deduplicates and nothing refuses.
    for (name, value) in [
        ("Nats-Msg-Id", "same"),
        ("Nats-Msg-Id", "same"),
        ("Nats-Expected-Stream", "NOPE"),
        ("Nats-Expected-Last-Sequence", "999"),
        ("Nats-Expected-Last-Subject-Sequence", "999"),
        ("Nats-Expected-Last-Msg-Id", "absent"),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(name, value);
        let ack = store_with(
            &publisher,
            STATED_SUBJECT,
            b"{}",
            headers,
            JetStreamOptions::default(),
        )
        .await?;
        assert!(!ack.duplicate, "{name} set by name deduplicated");
    }

    // A line break in an id travels as a space, so the second publish repeats the first; an
    // empty id is no id.
    for (id, duplicate) in [
        ("typed\n1", false),
        ("typed 1", true),
        ("", false),
        ("", false),
    ] {
        let stated = JetStreamOptions {
            message_id: Some(id.into()),
            ..JetStreamOptions::default()
        };
        let ack = store(&publisher, STATED_SUBJECT, b"{}", stated).await?;
        assert_eq!(ack.duplicate, duplicate, "the id {id:?}");
    }

    for stated in [
        JetStreamOptions {
            expect_last_sequence: Some(999),
            ..JetStreamOptions::default()
        },
        JetStreamOptions {
            expect_last_subject_sequence: Some(999),
            ..JetStreamOptions::default()
        },
        JetStreamOptions {
            expect_last_message_id: Some("absent".into()),
            ..JetStreamOptions::default()
        },
    ] {
        store(&publisher, STATED_SUBJECT, b"{}", stated.clone())
            .await
            .expect_err("the expectation does not hold");
    }

    // An empty expectation is none.
    let stated = JetStreamOptions {
        expect_last_message_id: Some(String::new()),
        ..JetStreamOptions::default()
    };
    store(&publisher, STATED_SUBJECT, b"{}", stated).await?;
    let anywhere = broker.publisher(JetStreamPublish::default().expect_stream(""));
    store(
        &anywhere,
        STATED_SUBJECT,
        b"{}",
        JetStreamOptions::default(),
    )
    .await?;

    let elsewhere = broker.publisher(JetStreamPublish::default().expect_stream("NOPE"));
    store(
        &elsewhere,
        STATED_SUBJECT,
        b"{}",
        JetStreamOptions::default(),
    )
    .await
    .expect_err("another stream stores this subject");
    Ok(())
}

#[tokio::test]
async fn the_typed_settings_direct_the_in_process_server() -> Result<(), Box<dyn Error>> {
    let broker = NatsBroker::new("nats://localhost:4222")
        .connect_in_process()
        .await?;
    the_typed_settings_direct_the_server(&broker).await?;
    broker.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_typed_settings_direct_the_live_server() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return Ok(());
    };
    let broker = NatsBroker::new(url.as_str()).connect().await?;
    let jetstream = broker.jetstream();
    let _ = jetstream.delete_stream(STATED).await;
    jetstream
        .create_stream(StreamConfig {
            name: STATED.to_owned(),
            subjects: vec![STATED_SUBJECT.to_owned()],
            ..StreamConfig::default()
        })
        .await?;

    let outcome = the_typed_settings_direct_the_server(&broker).await;

    jetstream.delete_stream(STATED).await?;
    broker.shutdown().await?;
    outcome
}

/// The stream of the forwarding scenario, its one subject, the subject the first handler reads and
/// the one the second handler reports to.
const FORWARDED: &str = "RS_BOTH_FORWARDED";
const FORWARDED_SUBJECT: &str = "both-forwarded.orders";
const FORWARD_INTAKE: &str = "both-forward-intake";
const SEEN: &str = "both-forward-seen";

/// Enough deliveries in one run for an order that varies between them to show itself.
const FORWARDS: u64 = 64;

/// The message id the second handler read from the headers of its delivery.
#[derive(Debug, Outgoing, Serialize, Deserialize)]
struct Seen {
    order: u64,
    message_id: Option<String>,
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Forward;

#[derive(OutSlot)]
#[publishes(Seen)]
struct Report;

/// Publishes the order on with the headers it arrived with, under an id of its own.
#[subscriber(CoreSubject::new(FORWARD_INTAKE))]
async fn forward(
    order: &Order,
    ctx: &mut Context<'_>,
    Out(out): Out<impl Publisher<Options = JetStreamOptions>, Forward>,
) -> HandlerOutcome {
    let sent = out
        .message(order)
        .to(FORWARDED_SUBJECT)
        .with_headers(ctx.headers().clone())
        .message_id(format!("new-{}", order.id))
        .publish()
        .await;
    match sent {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[subscriber(JetStreamSubject::new(FORWARDED_SUBJECT, FORWARDED).durable("both-forwarded"))]
async fn read_forwarded(
    order: &Order,
    ctx: &mut Context<'_>,
    Out(report): Out<impl Publisher, Report>,
) -> HandlerOutcome {
    let seen = Seen {
        order: order.id,
        message_id: ctx.headers().get_str("nats-msg-id").map(str::to_owned),
    };
    match report.message(&seen).to(SEEN).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

fn forwarding_app(url: &str) -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(url), |b| {
        b.include(forward)
            .out(Forward, JetStreamPublish::default())
            .include(read_forwarded)
            .out(Report, Publish)
    })
}

// The body is awaited on the test's own task; the harness's app carries no Send.
#[allow(clippy::future_not_send)]
async fn the_next_handler_reads_the_stated_id(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    for id in 0..FORWARDS {
        let mut headers = HeaderMap::new();
        headers.insert("Nats-Msg-Id", format!("old-{id}"));
        tb.broker::<NatsBroker>()
            .message(&Order { id })
            .to(FORWARD_INTAKE)
            .with_headers(headers)
            .publish()
            .await?;
    }
    tb.settle().await?;

    let seen = tb.broker::<NatsBroker>().published::<Seen>(SEEN).decoded();
    let old = seen
        .iter()
        .filter(|seen| seen.message_id == Some(format!("old-{}", seen.order)))
        .count();
    let new = seen
        .iter()
        .filter(|seen| seen.message_id == Some(format!("new-{}", seen.order)))
        .count();
    assert_eq!(
        (new, old, seen.len() as u64),
        (usize::try_from(FORWARDS)?, 0, FORWARDS),
        "of {} deliveries the next handler read the stated id in {new} and the old one in {old}",
        seen.len(),
    );

    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_next_handler_reads_the_stated_id_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(forwarding_app("nats://localhost:4222")).await?;
    the_next_handler_reads_the_stated_id(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_handler_reads_the_stated_id_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return Ok(());
    };
    let admin = NatsBroker::new(url.as_str()).connect().await?;
    let jetstream = admin.jetstream();
    let _ = jetstream.delete_stream(FORWARDED).await;
    jetstream
        .create_stream(StreamConfig {
            name: FORWARDED.to_owned(),
            subjects: vec![FORWARDED_SUBJECT.to_owned()],
            ..StreamConfig::default()
        })
        .await?;

    let outcome = async {
        let tb = TestApp::start_live(forwarding_app(&url)).await?;
        the_next_handler_reads_the_stated_id(tb).await
    }
    .await;

    jetstream.delete_stream(FORWARDED).await?;
    admin.shutdown().await?;
    outcome
}

/// The subjects of the one-attempt scenario, and where each sends its spent delivery.
const LONE_RETRY: &str = "both-once.lone.retry";
const LONE_DELAYED: &str = "both-once.lone.delayed";
const CAPPED_RETRY: &str = "both-once.capped.retry";
const CAPPED_DELAYED: &str = "both-once.capped.delayed";
const ONCE: [(&str, &str); 4] = [
    (LONE_RETRY, "both-once.dead.lone-retry"),
    (LONE_DELAYED, "both-once.dead.lone-delayed"),
    (CAPPED_RETRY, "both-once.dead.capped-retry"),
    (CAPPED_DELAYED, "both-once.dead.capped-delayed"),
];

macro_rules! never_ready_once {
    ($handler:ident, $subject:ident, $outcome:expr) => {
        #[subscriber(CoreSubject::new($subject))]
        async fn $handler(order: &Order) -> HandlerOutcome {
            let _ = order.id;
            $outcome
        }
    };
}

never_ready_once!(lone_retry, LONE_RETRY, HandlerOutcome::retry());
never_ready_once!(
    lone_delayed,
    LONE_DELAYED,
    HandlerOutcome::retry_after(DELAY)
);
never_ready_once!(capped_retry, CAPPED_RETRY, HandlerOutcome::retry());
never_ready_once!(
    capped_delayed,
    CAPPED_DELAYED,
    HandlerOutcome::retry_after(DELAY)
);

fn one_attempt_app(url: &str) -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(url), |b| {
        b.include(lone_retry)
            .dead_letter(ONCE[0].1)
            .include(lone_delayed)
            .dead_letter(ONCE[1].1)
            .include(capped_retry)
            .max_attempts(nonzero!(1u32))
            .dead_letter(ONCE[2].1)
            .include(capped_delayed)
            .max_attempts(nonzero!(1u32))
            .dead_letter(ONCE[3].1)
    })
}

/// One attempt: the handler is called once, the delivery ends at the dead letter, and the subject
/// gets no copy of it.
// The body is awaited on the test's own task; the harness's app carries no Send.
#[allow(clippy::future_not_send)]
async fn one_attempt_ends_at_the_dead_letter(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    for (subject, _) in ONCE {
        tb.broker::<NatsBroker>()
            .message(&Order { id: 1 })
            .to(subject)
            .publish()
            .await?;
    }
    tb.advance(DELAY).await?;

    let broker = tb.broker::<NatsBroker>();
    for (subject, dead) in ONCE {
        broker.subscriber(subject).assert_called_once();
        broker
            .published::<Order>(dead)
            .assert_called_once()
            .with(&Order { id: 1 });
        broker.published::<Order>(subject).assert_called_once();
    }

    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn one_attempt_on_a_core_subject_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(one_attempt_app("nats://localhost:4222")).await?;
    one_attempt_ends_at_the_dead_letter(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_attempt_on_a_core_subject_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return Ok(());
    };
    let tb = TestApp::start_live(one_attempt_app(&url)).await?;
    one_attempt_ends_at_the_dead_letter(tb).await
}
