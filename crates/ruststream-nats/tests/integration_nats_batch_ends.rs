//! When a batch subscription ends, against a real NATS server: a refused pull makes it ask the
//! server about its consumer, and it ends where the consumer no longer serves it.
//!
//! Skipped unless `NATS_TEST_URL` is set (see `integration_nats.rs` for how to run). Each test has
//! a stream of its own, named in its handler.

use std::future::{Future, pending};
use std::time::Duration;

use async_nats::ConnectOptions;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::context::Context as JetStream;
use async_nats::jetstream::stream::Config as StreamConfig;
use ruststream::ConnectedBroker;
use ruststream::diagnostics::TracingLogger;
use ruststream::runtime::{RustStreamError, SubscriptionEnd};
use ruststream_nats::prelude::*;
use ruststream_nats::{ConnectedNatsBroker, NonZeroDuration};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

use crate::fixtures::{connect_or_skip, until_consumer};
use crate::integration_nats_consumer::Log;

const WAIT: Duration = Duration::from_secs(20);
const DURABLE: &str = "it-ends";

#[derive(Debug, Outgoing, Serialize, Deserialize)]
struct Order {
    id: u64,
}

/// A batch handler reading the durable consumer of a stream of its own.
// rustfmt indents an attribute inside a macro by the width of the column it starts in.
#[rustfmt::skip]
macro_rules! reader {
    ($handler:ident, $stream:literal, $subject:literal) => {
        #[subscriber(
            JetStreamSubject::new($subject, $stream)
                .durable(DURABLE)
                .pull_expires(NonZeroDuration::from_secs(nonzero!(2)))
        )]
        async fn $handler(orders: &[Order]) -> HandlerOutcome {
            let _ = orders.iter().map(|order| order.id).sum::<u64>();
            HandlerOutcome::ack()
        }
    };
}

/// The operator's side: a connection of its own and the stream of one test.
struct Operator {
    url: String,
    connected: ConnectedNatsBroker,
    stream: &'static str,
    subject: &'static str,
}

impl Operator {
    async fn open(stream: &'static str, subject: &'static str) -> Option<Self> {
        let (url, connected) = connect_or_skip().await?;
        let jetstream = connected.jetstream();
        let _ = jetstream.delete_stream(stream).await;
        jetstream
            .create_stream(StreamConfig {
                name: stream.to_owned(),
                subjects: vec![subject.to_owned()],
                ..Default::default()
            })
            .await
            .expect("create_stream failed");
        Some(Self {
            url,
            connected,
            stream,
            subject,
        })
    }

    fn jetstream(&self) -> JetStream {
        self.connected.jetstream()
    }

    /// The consumer as the service makes it, with `limits` on top.
    fn consumer(&self, limits: pull::Config) -> pull::Config {
        pull::Config {
            durable_name: Some(DURABLE.to_owned()),
            filter_subject: self.subject.to_owned(),
            ..limits
        }
    }

    async fn create(&self, limits: pull::Config) {
        self.jetstream()
            .get_stream(self.stream)
            .await
            .expect("get_stream failed")
            .create_consumer(self.consumer(limits))
            .await
            .expect("the operator's consumer was refused");
    }

    async fn update(&self, limits: pull::Config) {
        self.jetstream()
            .get_stream(self.stream)
            .await
            .expect("get_stream failed")
            .update_consumer(self.consumer(limits))
            .await
            .expect("the update was refused");
    }

    async fn delete_consumer(&self) {
        self.jetstream()
            .get_stream(self.stream)
            .await
            .expect("get_stream failed")
            .delete_consumer(DURABLE)
            .await
            .expect("delete_consumer failed");
    }

    /// Returns once the service has handled a message and settled it, so it is reading.
    async fn until_reading(&self) {
        self.jetstream()
            .publish(self.subject, r#"{"id":1}"#.into())
            .await
            .expect("publish failed")
            .await
            .expect("the server did not store it");
        // The consumer may not be there yet.
        timeout(WAIT, async {
            loop {
                let found = self.jetstream().get_stream(self.stream).await;
                if let Ok(stream) = found
                    && stream.consumer_info(DURABLE).await.is_ok()
                {
                    return;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the service never made its consumer");
        until_consumer(
            &self.connected,
            self.stream,
            DURABLE,
            "the message as handled",
            WAIT,
            |info| info.ack_floor.stream_sequence >= 1,
        )
        .await;
    }

    async fn close(self) {
        let _ = self.jetstream().delete_stream(self.stream).await;
        self.connected.shutdown().await.expect("shutdown failed");
    }
}

/// Starts logging to the returned buffer, for as long as the guard lives.
fn logged() -> (Log, tracing::subscriber::DefaultGuard) {
    let log = Log::default();
    let sink = log.clone();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || sink.clone())
            .finish(),
    );
    (log, guard)
}

fn lines(log: &Log, level: &str, containing: &str) -> Vec<String> {
    String::from_utf8(log.0.lock().expect("log lock").clone())
        .expect("utf-8")
        .lines()
        .filter(|line| line.contains(level) && line.contains(containing))
        .map(str::to_owned)
        .collect()
}

async fn until_logged(log: &Log, level: &str, containing: &str, times: usize) {
    timeout(WAIT, async {
        while lines(log, level, containing).len() < times {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("`{containing}` was not logged {times} times"));
}

/// Runs a fail-fast service beside what the operator does, which must stop it, and checks that the
/// subscription reported one closing error containing `reason`.
async fn stops<S, Act>(service: S, subject: &str, log: &Log, act: Act, reason: &str)
where
    S: Future<Output = Result<(), RustStreamError>>,
    Act: Future<Output = ()>,
{
    let (stopped, ()) = tokio::join!(timeout(WAIT, service), act);
    let stopped = stopped.expect("the service runs on");
    assert!(
        matches!(&stopped, Err(RustStreamError::Dispatch(failure)) if failure.contains(subject)),
        "{stopped:?}"
    );
    let closing = lines(log, "ERROR", "of stream `");
    assert_eq!(closing.len(), 1, "{closing:?}");
    assert!(closing[0].contains(reason), "{closing:?}");
}

macro_rules! app {
    ($broker:expr, $handler:ident) => {
        RustStream::new(AppInfo::new("reconciliation", "0.1.0"))
            .logger(TracingLogger)
            .on_subscription_end(SubscriptionEnd::FailFast)
            .with_broker($broker, |b| b.include($handler.batch(nonzero!(5))))
    };
}

reader!(deleted, "IT_ENDS_DELETED", "it.ends.deleted");

#[tokio::test]
async fn a_batch_service_stops_when_its_consumer_is_deleted() {
    let Some(operator) = Operator::open("IT_ENDS_DELETED", "it.ends.deleted").await else {
        return;
    };
    let (log, _guard) = logged();
    let running =
        Box::pin(app!(NatsBroker::new(operator.url.as_str()), deleted).run_until(pending::<()>()));
    let act = async {
        operator.until_reading().await;
        operator.delete_consumer().await;
    };
    stops(running, "it.ends.deleted", &log, act, "is gone").await;
    operator.close().await;
}

reader!(stream_deleted, "IT_ENDS_STREAM", "it.ends.stream");

#[tokio::test]
async fn a_batch_service_stops_when_its_stream_is_deleted() {
    let Some(operator) = Operator::open("IT_ENDS_STREAM", "it.ends.stream").await else {
        return;
    };
    let (log, _guard) = logged();
    let running = Box::pin(
        app!(NatsBroker::new(operator.url.as_str()), stream_deleted).run_until(pending::<()>()),
    );
    let act = async {
        operator.until_reading().await;
        operator
            .jetstream()
            .delete_stream(operator.stream)
            .await
            .expect("delete_stream failed");
    };
    stops(running, "it.ends.stream", &log, act, "is gone").await;
    operator.close().await;
}

reader!(remade, "IT_ENDS_REMADE", "it.ends.remade");

#[tokio::test]
async fn a_batch_service_stops_when_its_consumer_is_made_anew() {
    let Some(operator) = Operator::open("IT_ENDS_REMADE", "it.ends.remade").await else {
        return;
    };
    let (log, _guard) = logged();
    let running =
        Box::pin(app!(NatsBroker::new(operator.url.as_str()), remade).run_until(pending::<()>()));
    let act = async {
        operator.until_reading().await;
        operator.delete_consumer().await;
        operator.create(pull::Config::default()).await;
    };
    // The question may reach the server before the new consumer does: it is then gone. Which of
    // the two verdicts a consumer made anew gets is held by the unit test in `subscriber::fills`.
    stops(running, "it.ends.remade", &log, act, "consumer `it-ends`").await;
    operator.close().await;
}

reader!(max_batch, "IT_ENDS_MAX_BATCH", "it.ends.max.batch");

#[tokio::test]
async fn a_batch_service_stops_when_max_batch_is_lowered_under_its_batch() {
    let Some(operator) = Operator::open("IT_ENDS_MAX_BATCH", "it.ends.max.batch").await else {
        return;
    };
    let (log, _guard) = logged();
    let running = Box::pin(
        app!(NatsBroker::new(operator.url.as_str()), max_batch).run_until(pending::<()>()),
    );
    let act = async {
        operator.until_reading().await;
        operator
            .update(pull::Config {
                max_batch: 2,
                ..Default::default()
            })
            .await;
    };
    stops(running, "it.ends.max.batch", &log, act, "max_batch is 2").await;
    operator.close().await;
}

reader!(max_expires, "IT_ENDS_MAX_EXPIRES", "it.ends.max.expires");

#[tokio::test]
async fn a_batch_service_stops_when_max_expires_is_lowered_under_its_wait() {
    let Some(operator) = Operator::open("IT_ENDS_MAX_EXPIRES", "it.ends.max.expires").await else {
        return;
    };
    let (log, _guard) = logged();
    let running = Box::pin(
        app!(NatsBroker::new(operator.url.as_str()), max_expires).run_until(pending::<()>()),
    );
    let act = async {
        operator.until_reading().await;
        operator
            .update(pull::Config {
                max_expires: Duration::from_secs(1),
                ..Default::default()
            })
            .await;
    };
    stops(
        running,
        "it.ends.max.expires",
        &log,
        act,
        "max_expires is 1s",
    )
    .await;
    operator.close().await;
}

reader!(unasked, "IT_ENDS_UNASKED", "it.ends.unasked");

// The stand's account that may not read a consumer is left unanswered, so it cannot tell that the
// consumer is gone: the subscription goes on asking and says so once.
#[tokio::test]
async fn a_batch_service_without_the_right_to_read_its_consumer_goes_on() {
    let Some(operator) = Operator::open("IT_ENDS_UNASKED", "it.ends.unasked").await else {
        return;
    };
    let (log, _guard) = logged();
    let narrow = NatsBroker::new(operator.url.as_str()).with_options(
        ConnectOptions::with_user_and_password(
            "no-consumer-info".to_owned(),
            "no-consumer-info".to_owned(),
        ),
    );
    let running = Box::pin(app!(narrow, unasked).run_until(pending::<()>()));
    let act = async {
        operator.until_reading().await;
        operator.delete_consumer().await;
        // Refusals past the second question, which comes a `pull_expires` after the first.
        until_logged(&log, "ERROR", "subscriber stream error", 8).await;
    };
    tokio::select! {
        stopped = running => panic!("the service stopped: {stopped:?}"),
        () = act => {}
    }
    let warnings = lines(&log, "WARN", "cannot ask the server about the consumer");
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    operator.close().await;
}

reader!(waiting, "IT_ENDS_WAITING", "it.ends.waiting");

// The consumer takes one waiting pull and another reader has it: the refusals pass, the consumer is
// there and allows the request.
#[tokio::test]
async fn a_batch_service_goes_on_while_another_reader_holds_the_waiting_pull() {
    let Some(operator) = Operator::open("IT_ENDS_WAITING", "it.ends.waiting").await else {
        return;
    };
    let (log, _guard) = logged();
    operator
        .create(pull::Config {
            max_waiting: 1,
            ..Default::default()
        })
        .await;
    let client = operator.jetstream().client().clone();
    let inbox = client.new_inbox();
    let _answers = client
        .subscribe(inbox.clone())
        .await
        .expect("subscribing to the inbox failed");
    client
        .publish_with_reply(
            format!("$JS.API.CONSUMER.MSG.NEXT.{}.{DURABLE}", operator.stream),
            inbox,
            r#"{"batch":1,"expires":60000000000}"#.into(),
        )
        .await
        .expect("the other reader's pull failed");
    client.flush().await.expect("flush failed");

    let running =
        Box::pin(app!(NatsBroker::new(operator.url.as_str()), waiting).run_until(pending::<()>()));
    tokio::select! {
        stopped = running => panic!("the service stopped: {stopped:?}"),
        () = until_logged(&log, "ERROR", "Exceeded MaxWaiting", 5) => {}
    }
    operator.close().await;
}
