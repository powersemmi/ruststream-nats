//! What the failure policy of a subscription does with a batch whose handler panics, over a real
//! server.
//!
//! Each test reads the end state from the server's consumer info. A test that observes that nothing
//! more happens waits out a quiet window. Skipped unless `NATS_TEST_URL` is set (see
//! `integration_nats.rs` for how to run).

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_nats::jetstream::consumer::Info as ConsumerInfo;
use ruststream_nats::NonZeroDuration;
use ruststream_nats::prelude::*;
use serde::Deserialize;
use tokio::time::{sleep, timeout};

use crate::fixtures::{JetStreamFixture, consumer_info, until_consumer};

const PATIENCE: Duration = Duration::from_secs(20);
const QUIET: Duration = Duration::from_secs(2);
const POLL: Duration = Duration::from_millis(20);
/// Far above `PATIENCE`, so a message that comes back in time was given back, not timed out.
const ACK_WAIT: NonZeroDuration = NonZeroDuration::from_secs(nonzero!(30));
/// How soon a retried batch is expected back.
const AT_ONCE: Duration = Duration::from_secs(5);
const DURABLE: &str = "batch-panic";

#[derive(Debug, Deserialize)]
struct Order {
    id: u32,
}

#[derive(Debug, Clone)]
struct Call {
    ids: Vec<u32>,
    at: Instant,
    panicked: bool,
}

#[derive(Debug, Default)]
struct ProbeState {
    panics_left: u32,
    calls: Vec<Call>,
}

/// The handler's calls, and how many of the first ones panic.
#[derive(Debug, Clone)]
struct Probe(Arc<Mutex<ProbeState>>);

impl Probe {
    fn panicking(panics_left: u32) -> Self {
        Self(Arc::new(Mutex::new(ProbeState {
            panics_left,
            calls: Vec::new(),
        })))
    }

    /// Logs the call, then says whether it has to panic.
    fn record(&self, orders: &[Order]) -> bool {
        let mut state = self.0.lock().expect("probe lock");
        let panicked = state.panics_left > 0;
        state.panics_left = state.panics_left.saturating_sub(1);
        state.calls.push(Call {
            ids: orders.iter().map(|order| order.id).collect(),
            at: Instant::now(),
            panicked,
        });
        panicked
    }

    fn calls(&self) -> Vec<Call> {
        self.0.lock().expect("probe lock").calls.clone()
    }

    /// The ids of the calls that did not panic, sorted.
    fn handled(&self) -> Vec<u32> {
        let mut ids: Vec<u32> = self
            .calls()
            .into_iter()
            .filter(|call| !call.panicked)
            .flat_map(|call| call.ids)
            .collect();
        ids.sort_unstable();
        ids
    }

    /// How many deliveries the calls that panicked held.
    fn panicked_deliveries(&self) -> u64 {
        self.calls()
            .iter()
            .filter(|call| call.panicked)
            .map(|call| call.ids.len() as u64)
            .sum()
    }

    /// Waits until every one of `ids` was handled by a call that did not panic.
    async fn wait_handled(&self, ids: impl IntoIterator<Item = u32>) {
        let wanted: Vec<u32> = ids.into_iter().collect();
        let done = timeout(PATIENCE, async {
            loop {
                let handled = self.handled();
                if wanted.iter().all(|id| handled.contains(id)) {
                    return;
                }
                sleep(POLL).await;
            }
        })
        .await;
        assert!(
            done.is_ok(),
            "{wanted:?} were not all handled: {:?}",
            self.calls()
        );
    }

    async fn wait_first_call(&self) -> Call {
        timeout(PATIENCE, async {
            loop {
                if let Some(call) = self.calls().into_iter().next() {
                    return call;
                }
                sleep(POLL).await;
            }
        })
        .await
        .expect("the handler was never called")
    }

    /// Each message of the panicked call `index` came again, no sooner than `not_before` and
    /// sooner than `before` after that call.
    fn assert_back(&self, index: usize, not_before: Duration, before: Duration) {
        let calls = self.calls();
        let panicked = &calls[index];
        assert!(panicked.panicked, "call {index} did not panic: {calls:?}");
        for id in &panicked.ids {
            let again = calls[index + 1..]
                .iter()
                .find(|call| call.ids.contains(id))
                .unwrap_or_else(|| panic!("{id} never came back: {calls:?}"));
            let after = again.at.duration_since(panicked.at);
            assert!(
                after >= not_before && after < before,
                "{id} came back {after:?} after the panic"
            );
        }
    }
}

#[subscriber(JetStreamSubject::new("replaced.at.mount", "REPLACED"))]
async fn orders(orders: &[Order], ctx: &mut Context<'_, (), Probe>) -> HandlerOutcome {
    assert!(
        !ctx.state().record(orders),
        "the handler panics as the test asks"
    );
    HandlerOutcome::ack()
}

/// Starts the service: `orders` in batches of five over `source`, a panic settled by `policy`.
macro_rules! start {
    ($stand:expr, $probe:expr, $source:expr, $policy:expr $(, $step:ident($arg:expr))*) => {{
        let probe: Probe = $probe.clone();
        let source: JetStreamSubject = $source;
        RustStream::new(AppInfo::new("batch-panic", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(probe))
            .with_broker(NatsBroker::new($stand.fixture.url.as_str()), move |b| {
                b.include(
                    orders
                        .batch(nonzero!(5))
                        .map_source(move |_| source)
                        .on_failure(FailurePolicies::default().with_panic($policy)),
                )
                $(.$step($arg))*
            })
            .start()
            .await
            .expect("the service starts")
    }};
}

/// One test's stream of orders, and the consumer the service reads it with.
struct Stand {
    fixture: JetStreamFixture,
}

impl Stand {
    async fn open(case: &str) -> Option<Self> {
        JetStreamFixture::open("batch_panic", case)
            .await
            .map(|fixture| Self { fixture })
    }

    fn source(&self) -> JetStreamSubject {
        self.fixture
            .consumer("orders")
            .durable(DURABLE)
            .ack_wait(ACK_WAIT)
            // A short batch closes when the pull expires: kept below the quiet window, so the
            // window sees whatever a pull already holds.
            .pull_expires(NonZeroDuration::from_millis(nonzero!(500)))
    }

    async fn publish(&self, ids: impl IntoIterator<Item = u32>) {
        for id in ids {
            let order = format!("{{\"id\":{id}}}");
            self.fixture.publish("orders", order.as_bytes()).await;
        }
    }

    async fn info(&self) -> ConsumerInfo {
        consumer_info(&self.fixture.connected, &self.fixture.stream, DURABLE).await
    }

    /// The consumer once it holds nothing unsettled up to stream sequence `last`.
    async fn settled(&self, last: u64) -> ConsumerInfo {
        until_consumer(
            &self.fixture.connected,
            &self.fixture.stream,
            DURABLE,
            &format!("everything settled up to sequence {last}"),
            PATIENCE,
            |info| {
                info.num_ack_pending == 0
                    && info.num_pending == 0
                    && info.ack_floor.stream_sequence == last
            },
        )
        .await
    }
}

/// How many messages the fixture's stream holds.
async fn stored(fixture: &JetStreamFixture) -> u64 {
    fixture
        .connected
        .jetstream()
        .get_stream(&fixture.stream)
        .await
        .expect("get_stream failed")
        .get_info()
        .await
        .expect("stream info failed")
        .state
        .messages
}

/// The ids of the orders the fixture's stream holds, sorted.
async fn stored_ids(fixture: &JetStreamFixture) -> Vec<u32> {
    let count = stored(fixture).await;
    let stream = fixture
        .connected
        .jetstream()
        .get_stream(&fixture.stream)
        .await
        .expect("get_stream failed");
    let mut ids = Vec::new();
    for sequence in 1..=count {
        let message = stream
            .get_raw_message(sequence)
            .await
            .expect("get_raw_message failed");
        let order: Order = serde_json::from_slice(&message.payload).expect("an order");
        ids.push(order.id);
    }
    ids.sort_unstable();
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_batch_comes_back_after_a_panic() {
    let Some(stand) = Stand::open("once").await else {
        return;
    };
    stand.publish(1..=5).await;
    let probe = Probe::panicking(1);
    let running = start!(stand, probe, stand.source(), FailurePolicy::Retry);

    probe.wait_handled(1..=5).await;
    let info = stand.settled(5).await;
    running.shutdown().await.expect("shutdown");

    probe.assert_back(0, Duration::ZERO, AT_ONCE);
    assert_eq!(probe.handled(), (1..=5).collect::<Vec<_>>());
    assert_eq!(
        info.delivered.consumer_sequence as u64,
        5 + probe.panicked_deliveries()
    );
    stand.fixture.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_keeps_reading_after_four_panics_in_a_row() {
    let Some(stand) = Stand::open("row").await else {
        return;
    };
    stand.publish(1..=20).await;
    let probe = Probe::panicking(4);
    let running = start!(stand, probe, stand.source(), FailurePolicy::Retry);

    probe.wait_handled(1..=20).await;
    stand.publish(21..=23).await;
    probe.wait_handled(1..=23).await;
    let info = stand.settled(23).await;
    running.shutdown().await.expect("shutdown");

    for index in 0..4 {
        probe.assert_back(index, Duration::ZERO, AT_ONCE);
    }
    assert_eq!(probe.handled(), (1..=23).collect::<Vec<_>>());
    assert_eq!(
        info.delivered.consumer_sequence as u64,
        23 + probe.panicked_deliveries()
    );
    stand.fixture.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_capped_retry_dead_letters_each_message_after_three_attempts() {
    let Some(stand) = Stand::open("cap").await else {
        return;
    };
    let Some(dead) = JetStreamFixture::open("batch_panic", "cap_dead").await else {
        return;
    };
    stand.publish(1..=5).await;
    let probe = Probe::panicking(u32::MAX);
    let letters = dead.subject("letters");
    let running = start!(
        stand,
        probe,
        stand.source(),
        FailurePolicy::Retry,
        max_attempts(nonzero!(3u32)),
        dead_letter(letters)
    );

    let lettered = timeout(PATIENCE, async {
        while stored(&dead).await < 5 {
            sleep(POLL).await;
        }
    })
    .await;
    assert!(lettered.is_ok(), "five dead letters: {:?}", probe.calls());
    stand.settled(5).await;
    sleep(QUIET).await;
    let info = stand.info().await;
    running.shutdown().await.expect("shutdown");

    let calls = probe.calls();
    for id in 1..=5 {
        let seen = calls.iter().filter(|call| call.ids.contains(&id)).count();
        assert_eq!(seen, 3, "calls that held {id}: {calls:?}");
    }
    assert_eq!(info.delivered.consumer_sequence, 15);
    assert_eq!((info.num_ack_pending, info.num_pending), (0, 0));
    assert_eq!(stored_ids(&dead).await, [1, 2, 3, 4, 5]);
    stand.fixture.teardown().await;
    dead.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_retry_brings_nothing_back_before_its_delay() {
    const DELAY: Duration = Duration::from_secs(2);
    let Some(stand) = Stand::open("delay").await else {
        return;
    };
    stand.publish(1..=5).await;
    let probe = Probe::panicking(1);
    let running = start!(
        stand,
        probe,
        stand.source(),
        FailurePolicy::RetryAfter(DELAY)
    );

    probe.wait_handled(1..=5).await;
    let info = stand.settled(5).await;
    running.shutdown().await.expect("shutdown");

    probe.assert_back(0, DELAY, PATIENCE);
    assert_eq!(probe.handled(), (1..=5).collect::<Vec<_>>());
    assert_eq!(
        info.delivered.consumer_sequence as u64,
        5 + probe.panicked_deliveries()
    );
    assert_eq!(
        stored(&stand.fixture).await,
        5,
        "the stream got no copy to retry from"
    );
    stand.fixture.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_batch_panics_while_the_first_waits_for_its_delay() {
    const DELAY: Duration = Duration::from_secs(2);
    let Some(stand) = Stand::open("second").await else {
        return;
    };
    // Twice the batch, so messages are left for a second one whatever the first one held.
    stand.publish(1..=10).await;
    let probe = Probe::panicking(2);
    let running = start!(
        stand,
        probe,
        stand.source(),
        FailurePolicy::RetryAfter(DELAY)
    );

    probe.wait_handled(1..=10).await;
    let info = stand.settled(10).await;
    running.shutdown().await.expect("shutdown");

    let calls = probe.calls();
    assert!(
        calls[1].panicked && calls[1].at.duration_since(calls[0].at) < DELAY,
        "the second panic came while the first batch waited: {calls:?}"
    );
    assert!(
        calls[1].ids.iter().all(|id| !calls[0].ids.contains(id)),
        "the second batch held none of the first: {calls:?}"
    );
    probe.assert_back(0, DELAY, PATIENCE);
    probe.assert_back(1, DELAY, PATIENCE);
    assert_eq!(probe.handled(), (1..=10).collect::<Vec<_>>());
    assert_eq!(
        info.delivered.consumer_sequence as u64,
        10 + probe.panicked_deliveries()
    );
    assert_eq!(
        stored(&stand.fixture).await,
        10,
        "the stream got no copy to retry from"
    );
    stand.fixture.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_batch_never_comes_back() {
    let Some(stand) = Stand::open("drop").await else {
        return;
    };
    stand.publish(1..=5).await;
    let probe = Probe::panicking(1);
    let running = start!(stand, probe, stand.source(), FailurePolicy::Drop);

    let first = probe.wait_first_call().await;
    stand.settled(5).await;
    stand.publish([6]).await;
    probe.wait_handled([6]).await;
    sleep(QUIET).await;
    let info = stand.settled(6).await;
    running.shutdown().await.expect("shutdown");

    let kept: Vec<u32> = (1..=6).filter(|id| !first.ids.contains(id)).collect();
    assert_eq!(probe.handled(), kept, "{:?}", probe.calls());
    assert_eq!(info.delivered.consumer_sequence, 6);

    let restarted = Probe::panicking(0);
    let running = start!(stand, restarted, stand.source(), FailurePolicy::Drop);
    stand.publish([7]).await;
    restarted.wait_handled([7]).await;
    sleep(QUIET).await;
    let info = stand.settled(7).await;
    running.shutdown().await.expect("shutdown");

    assert_eq!(restarted.handled(), [7], "{:?}", restarted.calls());
    assert_eq!(info.delivered.consumer_sequence, 7);
    stand.fixture.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fail_fast_stops_the_service_and_leaves_the_batch_with_the_broker() {
    // The restarted service gets the batch back only once this has run out.
    const SHORT_ACK_WAIT: NonZeroDuration = NonZeroDuration::from_secs(nonzero!(3));
    let Some(stand) = Stand::open("fail").await else {
        return;
    };
    stand.publish(1..=5).await;
    let probe = Probe::panicking(1);
    let running = start!(
        stand,
        probe,
        stand.source().ack_wait(SHORT_ACK_WAIT),
        FailurePolicy::FailFast
    );

    timeout(PATIENCE, running.stopping())
        .await
        .expect("the service stops by itself");
    running
        .shutdown()
        .await
        .expect_err("the run ends with an error");
    let held = stand.info().await;
    let first = probe.wait_first_call().await;

    assert_eq!(probe.handled(), Vec::<u32>::new(), "{:?}", probe.calls());
    assert!(
        held.num_ack_pending >= first.ids.len(),
        "the panicked batch {:?} is still unacknowledged: {held:?}",
        first.ids
    );
    assert_eq!(held.num_ack_pending as u64 + held.num_pending, 5);
    assert_eq!(held.ack_floor.stream_sequence, 0);

    let restarted = Probe::panicking(0);
    let running = start!(
        stand,
        restarted,
        stand.source().ack_wait(SHORT_ACK_WAIT),
        FailurePolicy::FailFast
    );
    restarted.wait_handled(1..=5).await;
    stand.settled(5).await;
    running.shutdown().await.expect("shutdown");

    for call in restarted.calls() {
        if call.ids.iter().any(|id| first.ids.contains(id)) {
            let after = call.at.duration_since(first.at);
            // The server counts from its send, a little before the handler was called.
            assert!(
                after >= Duration::from_millis(2_900),
                "{:?} came back {after:?} after the panic",
                call.ids
            );
        }
    }
    assert_eq!(restarted.handled(), (1..=5).collect::<Vec<_>>());
    stand.fixture.teardown().await;
}
