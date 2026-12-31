//! A setting a publish states replaces the header of the same name the message carries, so one
//! header leaves. One body per scenario, run in process and against a running server, where the
//! stored messages are also read raw.

#![cfg(feature = "testing")]

use std::error::Error;
use std::time::Duration;

use async_nats::jetstream::stream::Config as StreamConfig;
use ruststream::runtime::{Outgoing, PublishContext, RETRY_COUNT_HEADER};
use ruststream::testing::TestApp;
use ruststream::{Broker, ConnectedBroker, HeaderMap};
use ruststream_nats::prelude::*;
use ruststream_nats::{ConnectedNatsBroker, JetStreamOptions};
use serde::{Deserialize, Serialize};

use crate::live;

/// The protocol names a setting states, as the client writes them.
const NAMES: [&str; 5] = [
    "Nats-Msg-Id",
    "Nats-Expected-Stream",
    "Nats-Expected-Last-Sequence",
    "Nats-Expected-Last-Subject-Sequence",
    "Nats-Expected-Last-Msg-Id",
];

/// Headers no setting states, one of them under the protocol's own prefix.
const KEPT: [(&str, &str); 2] = [("x-tenant", "acme"), ("nats-custom", "kept")];

/// The stream of the settings scenario, its stored subject, and what its handlers read and report.
const SETTINGS: &str = "RS_STATED_SETTINGS";
const STORED: &str = "stated-settings.orders";
const INTAKE: &str = "stated-settings-intake";
const READ: &str = "stated-settings-read";

/// One case states one of the five settings, and the last states none.
const CASES: u64 = 6;

/// Enough deliveries for two headers of one name, read in either order, to show themselves.
const ORDERS: u64 = CASES * 16;

/// The stream of the retry scenario, and the subjects it stores.
const COPIES: &str = "RS_STATED_COPIES";
const WORK: &str = "stated-copies.work";
const DEAD: &str = "stated-copies.dead";
const COPIED: &str = "stated-copies.core";
const COPY_READ: &str = "stated-copies-read";

/// Originals of each kind the retry scenario publishes.
const ORIGINALS: u64 = 16;

const DELAY: Duration = Duration::from_secs(1);

#[derive(Debug, Outgoing, Serialize, Deserialize)]
struct Order {
    id: u64,
}

/// What one delivery read: the values of the names its scenario looks at.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Outgoing, Serialize, Deserialize)]
struct Read {
    order: u64,
    values: Vec<Option<String>>,
}

fn read<'a>(headers: &HeaderMap, names: impl IntoIterator<Item = &'a str>) -> Vec<Option<String>> {
    names
        .into_iter()
        .map(|name| headers.get_str(name).map(str::to_owned))
        .collect()
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Plain;

#[derive(OutSlot)]
#[publishes(Order)]
struct Expecting;

#[derive(OutSlot)]
#[publishes(Read)]
struct Report;

/// Publishes the order on with the headers it arrived with, stating one setting or none.
#[subscriber(CoreSubject::new(INTAKE))]
async fn forward(
    order: &Order,
    ctx: &mut Context<'_>,
    Out(plain): Out<impl Publisher<Options = JetStreamOptions>, Plain>,
    Out(expecting): Out<impl Publisher<Options = JetStreamOptions>, Expecting>,
) -> HandlerOutcome {
    let headers = ctx.headers().clone();
    let at = order.id;
    let publish = plain
        .message(order)
        .to(STORED)
        .with_headers(headers.clone());
    let sent = match at % CASES {
        0 => publish
            .message_id(format!("new-{at}"))
            .publish()
            .await
            .is_ok(),
        // The message before this one is the case above, whose id the stream holds.
        1 => publish
            .expect_last_message_id(format!("new-{}", at - 1))
            .publish()
            .await
            .is_ok(),
        2 => publish.expect_last_sequence(at).publish().await.is_ok(),
        3 => publish
            .expect_last_subject_sequence(at)
            .publish()
            .await
            .is_ok(),
        4 => expecting
            .message(order)
            .to(STORED)
            .with_headers(headers)
            .publish()
            .await
            .is_ok(),
        _ => publish.publish().await.is_ok(),
    };
    if sent {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

#[subscriber(JetStreamSubject::new(STORED, SETTINGS).durable("stated-settings"))]
async fn read_stored(
    order: &Order,
    ctx: &mut Context<'_>,
    Out(report): Out<impl Publisher, Report>,
) -> HandlerOutcome {
    let names = NAMES.into_iter().chain(KEPT.map(|(name, _)| name));
    let seen = Read {
        order: order.id,
        values: read(ctx.headers(), names),
    };
    match report.message(&seen).to(READ).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

/// The value the case of order `at` states, and which of [`NAMES`] it states it for.
fn stated(at: u64) -> Option<(usize, String)> {
    match at % CASES {
        0 => Some((0, format!("new-{at}"))),
        1 => Some((4, format!("new-{}", at - 1))),
        2 => Some((2, at.to_string())),
        3 => Some((3, at.to_string())),
        4 => Some((1, SETTINGS.to_owned())),
        _ => None,
    }
}

/// The headers order `at` must leave with: each name once, under the client's spelling when a
/// setting states it and as the message carried it otherwise.
fn leaving(at: u64) -> Vec<(String, String)> {
    let mut headers: Vec<_> = NAMES
        .iter()
        .enumerate()
        .map(|(index, name)| match stated(at) {
            Some((stating, value)) if stating == index => ((*name).to_owned(), value),
            _ => (name.to_ascii_lowercase(), "old".to_owned()),
        })
        .chain(KEPT.map(|(name, value)| (name.to_owned(), value.to_owned())))
        .collect();
    headers.sort();
    headers
}

fn settings_app(url: &str) -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(NatsBroker::new(url), |b| {
        b.include(forward)
            .out(Plain, JetStreamPublish::default())
            .out(
                Expecting,
                JetStreamPublish::default().expect_stream(SETTINGS),
            )
            .include(read_stored)
            .out(Report, Publish)
    })
}

// The body is awaited on the test's own task; the harness's app carries no Send.
#[allow(clippy::future_not_send)]
async fn each_setting_is_read_once(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
    for id in 0..ORDERS {
        let mut headers = HeaderMap::new();
        for name in NAMES {
            headers.insert(name, "old");
        }
        for (name, value) in KEPT {
            headers.insert(name, value);
        }
        tb.broker::<NatsBroker>()
            .message(&Order { id })
            .to(INTAKE)
            .with_headers(headers)
            .publish()
            .await?;
    }
    tb.settle().await?;

    let mut seen = tb.broker::<NatsBroker>().published::<Read>(READ).decoded();
    seen.sort();
    let expected: Vec<Read> = (0..ORDERS)
        .map(|at| Read {
            order: at,
            values: NAMES
                .iter()
                .enumerate()
                .map(|(index, _)| match stated(at) {
                    Some((stating, value)) if stating == index => Some(value),
                    _ => Some("old".to_owned()),
                })
                .chain(KEPT.map(|(_, value)| Some(value.to_owned())))
                .collect(),
        })
        .collect();
    let wrong = expected.iter().filter(|read| !seen.contains(read)).count();
    assert_eq!(
        (seen.len(), wrong),
        (expected.len(), 0),
        "the next handler read {wrong} of {ORDERS} deliveries wrongly, first {:?}",
        seen.iter().find(|read| !expected.contains(read)),
    );

    tb.shutdown().await?;
    Ok(())
}

async fn create(
    url: &str,
    stream: &str,
    subjects: &str,
) -> Result<ConnectedNatsBroker, Box<dyn Error>> {
    // The stream is the server's state; a leftover from an interrupted run is replaced.
    let admin = NatsBroker::new(url).connect().await?;
    let jetstream = admin.jetstream();
    let _ = jetstream.delete_stream(stream).await;
    jetstream
        .create_stream(StreamConfig {
            name: stream.to_owned(),
            subjects: vec![subjects.to_owned()],
            ..StreamConfig::default()
        })
        .await?;
    Ok(admin)
}

/// The headers of the stored message `sequence` whose names are among `names` in any case.
async fn stored_headers(
    admin: &ConnectedNatsBroker,
    stream: &str,
    sequence: u64,
    names: &[&str],
) -> Result<(Vec<u8>, bool, Vec<(String, String)>), Box<dyn Error>> {
    let message = admin
        .jetstream()
        .get_stream(stream)
        .await?
        .get_raw_message(sequence)
        .await?;
    let copy = message
        .headers
        .iter()
        .any(|(name, _)| AsRef::<str>::as_ref(name) == RETRY_COUNT_HEADER);
    let mut headers = Vec::new();
    for (name, values) in message.headers.iter() {
        let name: &str = name.as_ref();
        if names.iter().any(|wanted| wanted.eq_ignore_ascii_case(name)) {
            headers.extend(
                values
                    .iter()
                    .map(|value| (name.to_owned(), value.as_str().to_owned())),
            );
        }
    }
    headers.sort();
    Ok((message.payload.to_vec(), copy, headers))
}

#[tokio::test(start_paused = true)]
async fn each_setting_replaces_its_header_in_process() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(settings_app("nats://localhost:4222")).await?;
    each_setting_is_read_once(tb).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_setting_replaces_its_header_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return Ok(());
    };
    let admin = create(&url, SETTINGS, STORED).await?;

    let outcome = async {
        let tb = TestApp::start_live(settings_app(&url)).await?;
        each_setting_is_read_once(tb).await?;
        let names: Vec<&str> = NAMES
            .into_iter()
            .chain(KEPT.map(|(name, _)| name))
            .collect();
        for at in 0..ORDERS {
            let (_, _, headers) = stored_headers(&admin, SETTINGS, at + 1, &names).await?;
            assert_eq!(headers, leaving(at), "the headers order {at} left with");
        }
        Ok::<_, Box<dyn Error>>(())
    }
    .await;

    admin.jetstream().delete_stream(SETTINGS).await?;
    admin.shutdown().await?;
    outcome
}

/// Never ready, so each order is dead-lettered after its first attempt.
#[subscriber(JetStreamSubject::new(WORK, COPIES).durable("stated-work"))]
async fn never_ready_work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(DELAY)
}

/// A Core subscription, so the second attempt is a copy this process publishes. It reports what
/// the copy carries.
#[subscriber(CoreSubject::new(COPIED))]
async fn never_ready_core(
    order: &Order,
    ctx: &mut Context<'_>,
    Out(report): Out<impl Publisher, Report>,
) -> HandlerOutcome {
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_some() {
        let seen = Read {
            order: order.id,
            values: read(ctx.headers(), [NAMES[0], NAMES[1]]),
        };
        if report.message(&seen).to(COPY_READ).publish().await.is_err() {
            return HandlerOutcome::drop();
        }
    }
    HandlerOutcome::retry_after(DELAY)
}

/// Reads what the stream stored on the subject of the Core subscription. In process a stream
/// serves the subjects its consumers read, so without it a copy published there has no stream.
#[subscriber(JetStreamSubject::new(COPIED, COPIES).durable("stated-core-stored"))]
async fn read_copied(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(JetStreamSubject::new(DEAD, COPIES).durable("stated-dead"))]
async fn read_dead(
    order: &Order,
    ctx: &mut Context<'_>,
    Out(report): Out<impl Publisher, Report>,
) -> HandlerOutcome {
    let seen = Read {
        order: order.id,
        values: read(ctx.headers(), [NAMES[0], NAMES[1]]),
    };
    match report.message(&seen).to(DEAD_READ).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

const DEAD_READ: &str = "stated-copies-dead-read";

/// States an id on every copy, one per order.
#[derive(Clone)]
struct StampId;

impl<Cx> PublishTransform<ForReply<Cx>, JetStreamOptions> for StampId {
    type Destination = Reads;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        options: &mut Option<JetStreamOptions>,
        _cx: &PublishContext<'_, Cx>,
    ) {
        options
            .get_or_insert_with(JetStreamOptions::default)
            .message_id = Some(format!(
            "{}-{}",
            out.name(),
            String::from_utf8_lossy(out.payload())
        ));
    }
}

fn copying_app(url: &str, stamp: bool) -> RustStream {
    let broker = NatsBroker::new(url);
    let policy = || JetStreamPublish::default().expect_stream(COPIES);
    let app = RustStream::new(AppInfo::new("orders", "0.1.0"));
    if stamp {
        app.with_broker(broker, |b| {
            b.include(never_ready_work)
                .max_attempts(nonzero!(1u32))
                .dead_letter(DEAD)
                .include(never_ready_core)
                .max_attempts(nonzero!(2u32))
                .out_retry(policy())
                .transform(StampId)
                .out(Report, Publish)
                .include(read_copied)
                .include(read_dead)
                .out(Report, Publish)
        })
    } else {
        app.with_broker(broker, |b| {
            b.include(never_ready_work)
                .max_attempts(nonzero!(1u32))
                .dead_letter(DEAD)
                .include(never_ready_core)
                .max_attempts(nonzero!(2u32))
                .out_retry(policy())
                .out(Report, Publish)
                .include(read_copied)
                .include(read_dead)
                .out(Report, Publish)
        })
    }
}

/// The message id a copy published to `subject` for order `id` must carry.
fn copy_id(stamp: bool, subject: &str, id: u64) -> String {
    if stamp {
        format!("{subject}-{{\"id\":{id}}}")
    } else {
        format!("old-{id}")
    }
}

// The body is awaited on the test's own task; the harness's app carries no Send.
#[allow(clippy::future_not_send)]
async fn copies_are_read_once(tb: TestApp<()>, stamp: bool) -> Result<(), Box<dyn Error>> {
    for id in 0..ORIGINALS {
        for subject in [WORK, COPIED] {
            let mut headers = HeaderMap::new();
            headers.insert(NAMES[0], format!("old-{id}"));
            headers.insert(NAMES[1], "old");
            tb.broker::<NatsBroker>()
                .message(&Order { id })
                .to(subject)
                .with_headers(headers)
                .publish()
                .await?;
        }
    }
    tb.advance(DELAY).await?;

    for (report, subject) in [(DEAD_READ, DEAD), (COPY_READ, COPIED)] {
        let mut seen = tb
            .broker::<NatsBroker>()
            .published::<Read>(report)
            .decoded();
        seen.sort();
        let expected: Vec<Read> = (0..ORIGINALS)
            .map(|id| Read {
                order: id,
                // A consumer's dead letter carries the original's headers: nothing states a setting
                // on it, and no transform runs. The copy of a Core delivery goes through both.
                values: if subject == DEAD {
                    vec![Some(format!("old-{id}")), Some("old".to_owned())]
                } else {
                    vec![Some(copy_id(stamp, subject, id)), Some(COPIES.to_owned())]
                },
            })
            .collect();
        assert_eq!(seen, expected, "read from {subject}, stamped: {stamp}");
    }

    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn copies_and_dead_letters_leave_with_the_stated_header_in_process()
-> Result<(), Box<dyn Error>> {
    for stamp in [false, true] {
        let tb = TestApp::start(copying_app("nats://localhost:4222", stamp)).await?;
        copies_are_read_once(tb, stamp).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copies_and_dead_letters_leave_with_the_stated_header_live() -> Result<(), Box<dyn Error>> {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return Ok(());
    };
    for stamp in [false, true] {
        let admin = create(&url, COPIES, "stated-copies.>").await?;
        let outcome = async {
            let tb = TestApp::start_live(copying_app(&url, stamp)).await?;
            copies_are_read_once(tb, stamp).await?;
            let mut jetstream = admin.jetstream().get_stream(COPIES).await?;
            let last = jetstream.info().await?.state.last_sequence;
            let mut copies = 0;
            for sequence in 1..=last {
                let (payload, copy, headers) =
                    stored_headers(&admin, COPIES, sequence, &NAMES[..2]).await?;
                if !copy {
                    continue;
                }
                copies += 1;
                let order: Order = serde_json::from_slice(&payload)?;
                let subject = jetstream.get_raw_message(sequence).await?.subject;
                let id_name = if stamp {
                    NAMES[0].to_owned()
                } else {
                    NAMES[0].to_ascii_lowercase()
                };
                let mut expected = if subject.as_str() == DEAD {
                    // A consumer's dead letter keeps the original's names in lower case, which
                    // the server does not act on.
                    vec![
                        (NAMES[0].to_ascii_lowercase(), format!("old-{}", order.id)),
                        (NAMES[1].to_ascii_lowercase(), "old".to_owned()),
                    ]
                } else {
                    vec![
                        (id_name, copy_id(stamp, &subject, order.id)),
                        (NAMES[1].to_owned(), COPIES.to_owned()),
                    ]
                };
                expected.sort();
                assert_eq!(headers, expected, "the headers stored on {subject}");
            }
            assert_eq!(copies, ORIGINALS * 2, "a dead letter and a copy per order");
            Ok::<_, Box<dyn Error>>(())
        }
        .await;

        admin.jetstream().delete_stream(COPIES).await?;
        admin.shutdown().await?;
        outcome?;
    }
    Ok(())
}
